package korm_test

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/kamalshkeir/korm"
)

const selectorTestDBName = "selector_bug_test"

type testItem struct {
	Id   int
	Name string
}

type stubDriver struct {
	mu        sync.Mutex
	handler   func(query string, args []driver.NamedValue) ([]string, [][]driver.Value)
	nextCalls atomic.Int64
	rowErr    error
	rowErrAt  int
}

func (d *stubDriver) Open(name string) (driver.Conn, error) {
	return &stubConn{drv: d}, nil
}

func (d *stubDriver) setHandler(h func(query string, args []driver.NamedValue) ([]string, [][]driver.Value)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.handler = h
}

func (d *stubDriver) getHandler() func(query string, args []driver.NamedValue) ([]string, [][]driver.Value) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.handler
}

func (d *stubDriver) setRowErr(at int, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.rowErrAt = at
	d.rowErr = err
}

func (d *stubDriver) getRowErr() (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.rowErrAt, d.rowErr
}

type stubConn struct {
	drv *stubDriver
}

func (c *stubConn) Prepare(query string) (driver.Stmt, error) {
	return &stubStmt{conn: c, query: query}, nil
}

func (c *stubConn) Close() error              { return nil }
func (c *stubConn) Begin() (driver.Tx, error) { return &stubTx{}, nil }

func (c *stubConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return &stubTx{}, nil
}

func (c *stubConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(0), nil
}

func (c *stubConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	h := c.drv.getHandler()
	if h == nil {
		return &stubRows{}, nil
	}
	cols, rows := h(query, args)
	errAt, rowErr := c.drv.getRowErr()
	return &stubRows{cols: cols, rows: rows, drv: c.drv, rowErrAt: errAt, rowErr: rowErr}, nil
}

type stubStmt struct {
	conn  *stubConn
	query string
}

func (s *stubStmt) Close() error  { return nil }
func (s *stubStmt) NumInput() int { return -1 }

func (s *stubStmt) Exec(args []driver.Value) (driver.Result, error) {
	return driver.RowsAffected(0), nil
}

func (s *stubStmt) Query(args []driver.Value) (driver.Rows, error) {
	named := make([]driver.NamedValue, len(args))
	for i, v := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.conn.QueryContext(context.Background(), s.query, named)
}

type stubTx struct{}

func (t *stubTx) Commit() error   { return nil }
func (t *stubTx) Rollback() error { return nil }

type stubRows struct {
	cols      []string
	rows      [][]driver.Value
	idx       int
	nextCalls int
	drv       *stubDriver
	rowErrAt  int
	rowErr    error
}

func (r *stubRows) Columns() []string { return r.cols }
func (r *stubRows) Close() error      { return nil }

func (r *stubRows) Next(dest []driver.Value) error {
	r.nextCalls++
	if r.drv != nil {
		r.drv.nextCalls.Add(1)
	}
	if r.rowErr != nil && r.nextCalls == r.rowErrAt {
		return r.rowErr
	}
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

var (
	selectorTestOnce sync.Once
	selectorTestDrv  = &stubDriver{}
	selectorTestErr  error
)

func setupSelectorTestDB(t *testing.T) *stubDriver {
	t.Helper()
	selectorTestOnce.Do(func() {
		selectorTestErr = korm.New(korm.SQLITE, selectorTestDBName, selectorTestDrv)
	})
	if selectorTestErr != nil {
		t.Fatalf("failed to initialize stub database: %v", selectorTestErr)
	}
	t.Cleanup(func() {
		selectorTestDrv.setHandler(nil)
		selectorTestDrv.setRowErr(0, nil)
		selectorTestDrv.nextCalls.Store(0)
	})
	return selectorTestDrv
}

func TestSelectorQuery_Baseline(t *testing.T) {
	drv := setupSelectorTestDB(t)

	t.Run("PointerStruct", func(t *testing.T) {
		drv.setHandler(func(query string, args []driver.NamedValue) ([]string, [][]driver.Value) {
			return []string{"id", "name"}, [][]driver.Value{{int64(1), "alice"}}
		})
		res, err := korm.Select[*testItem]().Database(selectorTestDBName).NoCache().Query("SELECT id, name FROM items WHERE id = ?", 1)
		if err != nil {
			t.Fatalf("Query failed: %v", err)
		}
		if len(res) != 1 || res[0] == nil || res[0].Id != 1 || res[0].Name != "alice" {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("IntScalar", func(t *testing.T) {
		drv.setHandler(func(query string, args []driver.NamedValue) ([]string, [][]driver.Value) {
			return []string{"id"}, [][]driver.Value{{int64(42)}}
		})
		res, err := korm.Select[int]().Database(selectorTestDBName).NoCache().Query("SELECT id FROM items WHERE id = ?", 42)
		if err != nil {
			t.Fatalf("Query failed: %v", err)
		}
		if len(res) != 1 || res[0] != 42 {
			t.Fatalf("unexpected result: %+v", res)
		}
	})
}

func TestSelectorNamed_PointerStruct(t *testing.T) {
	drv := setupSelectorTestDB(t)
	drv.setHandler(func(query string, args []driver.NamedValue) ([]string, [][]driver.Value) {
		return []string{"id", "name"}, [][]driver.Value{{int64(1), "alice"}}
	})

	res, err := korm.Select[*testItem]().Database(selectorTestDBName).NoCache().Named("SELECT id, name FROM items WHERE id = :id", map[string]any{"id": 1})
	if err != nil {
		t.Fatalf("Named failed: %v", err)
	}
	if len(res) != 1 || res[0] == nil || res[0].Id != 1 || res[0].Name != "alice" {
		t.Fatalf("unexpected result: %+v", res)
	}
}

func TestSelectorNamed_IntScalar(t *testing.T) {
	drv := setupSelectorTestDB(t)
	drv.setHandler(func(query string, args []driver.NamedValue) ([]string, [][]driver.Value) {
		return []string{"id"}, [][]driver.Value{{int64(42)}}
	})

	res, err := korm.Select[int]().Database(selectorTestDBName).NoCache().Named("SELECT id FROM items WHERE id = :id", map[string]any{"id": 42})
	if err != nil {
		t.Fatalf("Named failed: %v", err)
	}
	if len(res) != 1 || res[0] != 42 {
		t.Fatalf("unexpected result: %+v", res)
	}
}

func TestSelectorNamed_Channel(t *testing.T) {
	drv := setupSelectorTestDB(t)
	drv.setHandler(func(query string, args []driver.NamedValue) ([]string, [][]driver.Value) {
		return []string{"id"}, [][]driver.Value{{int64(1)}, {int64(2)}}
	})

	ch := make(chan int, 2)
	_, err := korm.Select[chan int]().Database(selectorTestDBName).NoCache().Channel(ch).Named("SELECT id FROM items WHERE id > :min", map[string]any{"min": 0})
	if err != nil {
		t.Fatalf("Named failed: %v", err)
	}
	close(ch)

	var got []int
	for v := range ch {
		got = append(got, v)
	}
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("unexpected channel values: %+v", got)
	}
}

func TestSelectorOne_StopsEarly(t *testing.T) {
	drv := setupSelectorTestDB(t)
	rows := make([][]driver.Value, 50)
	for i := range rows {
		rows[i] = []driver.Value{int64(i + 1), fmt.Sprintf("user-%d", i+1)}
	}
	drv.nextCalls.Store(0)
	drv.setHandler(func(query string, args []driver.NamedValue) ([]string, [][]driver.Value) {
		return []string{"id", "name"}, rows
	})

	item, err := korm.Select[testItem]().Database(selectorTestDBName).NoCache().One("SELECT id, name FROM items_early")
	if err != nil {
		t.Fatalf("One failed: %v", err)
	}
	if item.Id != 1 || item.Name != "user-1" {
		t.Fatalf("unexpected item: %+v", item)
	}
	if calls := drv.nextCalls.Load(); calls != 1 {
		t.Fatalf("expected Next to be called once, got %d", calls)
	}
}

func TestSelectorOne_CacheIsolation(t *testing.T) {
	drv := setupSelectorTestDB(t)
	drv.setHandler(func(query string, args []driver.NamedValue) ([]string, [][]driver.Value) {
		return []string{"id", "name"}, [][]driver.Value{
			{int64(1), "one"},
			{int64(2), "two"},
			{int64(3), "three"},
		}
	})

	const q = "SELECT id, name FROM items_cache_isolation WHERE id > ?"
	first, err := korm.Select[testItem]().Database(selectorTestDBName).One(q, 0)
	if err != nil {
		t.Fatalf("One failed: %v", err)
	}
	if first.Id != 1 || first.Name != "one" {
		t.Fatalf("unexpected One result: %+v", first)
	}

	all, err := korm.Select[testItem]().Database(selectorTestDBName).Query(q, 0)
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("expected 3 rows from Query after One, got %d: %+v", len(all), all)
	}
}

func TestSelectorArith_PointersAndNulls(t *testing.T) {
	drv := setupSelectorTestDB(t)

	t.Run("PtrInt_Query", func(t *testing.T) {
		drv.setHandler(func(query string, args []driver.NamedValue) ([]string, [][]driver.Value) {
			return []string{"id"}, [][]driver.Value{{int64(7)}, {nil}}
		})
		res, err := korm.Select[*int]().Database(selectorTestDBName).NoCache().Query("SELECT id FROM items_ptr_int")
		if err != nil {
			t.Fatalf("Query failed: %v", err)
		}
		if len(res) != 2 || res[0] == nil || *res[0] != 7 || res[1] != nil {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("PtrInt_Named", func(t *testing.T) {
		drv.setHandler(func(query string, args []driver.NamedValue) ([]string, [][]driver.Value) {
			return []string{"id"}, [][]driver.Value{{int64(9)}, {nil}}
		})
		res, err := korm.Select[*int]().Database(selectorTestDBName).NoCache().Named("SELECT id FROM items_ptr_int WHERE id = :id", map[string]any{"id": 9})
		if err != nil {
			t.Fatalf("Named failed: %v", err)
		}
		if len(res) != 2 || res[0] == nil || *res[0] != 9 || res[1] != nil {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("PtrString_Query", func(t *testing.T) {
		drv.setHandler(func(query string, args []driver.NamedValue) ([]string, [][]driver.Value) {
			return []string{"name"}, [][]driver.Value{{"hello"}, {nil}}
		})
		res, err := korm.Select[*string]().Database(selectorTestDBName).NoCache().Query("SELECT name FROM items_ptr_str")
		if err != nil {
			t.Fatalf("Query failed: %v", err)
		}
		if len(res) != 2 || res[0] == nil || *res[0] != "hello" || res[1] != nil {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("PtrString_Named", func(t *testing.T) {
		drv.setHandler(func(query string, args []driver.NamedValue) ([]string, [][]driver.Value) {
			return []string{"name"}, [][]driver.Value{{[]byte("world")}, {nil}}
		})
		res, err := korm.Select[*string]().Database(selectorTestDBName).NoCache().Named("SELECT name FROM items_ptr_str WHERE name = :name", map[string]any{"name": "world"})
		if err != nil {
			t.Fatalf("Named failed: %v", err)
		}
		if len(res) != 2 || res[0] == nil || *res[0] != "world" || res[1] != nil {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("Int_Null_Query", func(t *testing.T) {
		drv.setHandler(func(query string, args []driver.NamedValue) ([]string, [][]driver.Value) {
			return []string{"id"}, [][]driver.Value{{int64(5)}, {nil}}
		})
		res, err := korm.Select[int]().Database(selectorTestDBName).NoCache().Query("SELECT id FROM items_int_null")
		if err != nil {
			t.Fatalf("Query failed: %v", err)
		}
		if len(res) != 2 || res[0] != 5 || res[1] != 0 {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("Int_Null_Named", func(t *testing.T) {
		drv.setHandler(func(query string, args []driver.NamedValue) ([]string, [][]driver.Value) {
			return []string{"id"}, [][]driver.Value{{int64(11)}, {nil}}
		})
		res, err := korm.Select[int]().Database(selectorTestDBName).NoCache().Named("SELECT id FROM items_int_null WHERE id = :id", map[string]any{"id": 11})
		if err != nil {
			t.Fatalf("Named failed: %v", err)
		}
		if len(res) != 2 || res[0] != 11 || res[1] != 0 {
			t.Fatalf("unexpected result: %+v", res)
		}
	})
}

func TestSelectorRowsErr(t *testing.T) {
	drv := setupSelectorTestDB(t)
	sentinel := errors.New("boom during iteration")
	drv.setHandler(func(query string, args []driver.NamedValue) ([]string, [][]driver.Value) {
		return []string{"id", "name"}, [][]driver.Value{
			{int64(1), "alice"},
			{int64(2), "bob"},
		}
	})
	drv.setRowErr(2, sentinel)

	_, err := korm.Select[testItem]().Database(selectorTestDBName).NoCache().Query("SELECT id, name FROM items_err")
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected error %v, got %v", sentinel, err)
	}
}
