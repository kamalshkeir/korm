package korm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"io"
	"math"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// --- Minimal fake binary + database/sql driver for zero-dependency unit tests ---

type fakeBinCol struct {
	name   string
	oid    uint32
	format int16
}

type fakeBinCell struct {
	data   []byte
	isNull bool
}

type fakeBinRows struct {
	cols        []fakeBinCol
	rows        [][]fakeBinCell
	lazyOID     bool // if true, ColumnInfo returns oid=0, format=0 until Next() is called
	idx         int
	err         error
	closed      bool
}

func (r *fakeBinRows) ColumnCount() int { return len(r.cols) }
func (r *fakeBinRows) ColumnInfo(i int) (string, uint32, int16) {
	c := r.cols[i]
	if r.lazyOID && r.idx == 0 {
		return c.name, 0, 0
	}
	return c.name, c.oid, c.format
}
func (r *fakeBinRows) Next() bool {
	if r.idx >= len(r.rows) {
		return false
	}
	r.idx++
	return true
}
func (r *fakeBinRows) RawColumn(i int) ([]byte, bool) {
	cell := r.rows[r.idx-1][i]
	return cell.data, cell.isNull
}
func (r *fakeBinRows) Err() error   { return r.err }
func (r *fakeBinRows) Close() error { r.closed = true; return nil }

type fakeBinPool struct {
	mu            sync.Mutex
	queryCount    atomic.Int64
	execCount     atomic.Int64
	lastQuery     string
	lastArgs      []any
	queryFn       func(ctx context.Context, query string, args ...any) (any, error)
	execFn        func(ctx context.Context, query string, args ...any) (int64, error)
	closed        atomic.Bool
}

func (p *fakeBinPool) QueryDirect(ctx context.Context, query string, args ...any) (any, error) {
	p.queryCount.Add(1)
	p.mu.Lock()
	p.lastQuery = query
	p.lastArgs = append([]any(nil), args...)
	fn := p.queryFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx, query, args...)
	}
	return &fakeBinRows{}, nil
}

func (p *fakeBinPool) ExecBinary(ctx context.Context, query string, args ...any) (int64, error) {
	p.execCount.Add(1)
	p.mu.Lock()
	p.lastQuery = query
	p.lastArgs = append([]any(nil), args...)
	fn := p.execFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx, query, args...)
	}
	return 1, nil
}

func (p *fakeBinPool) Close() error {
	p.closed.Store(true)
	return nil
}

// Minimal database/sql/driver implementation paired with fakeBinPool
type fakeSQLDriver struct {
	mu          sync.Mutex
	sqlQueries  atomic.Int64
	sqlExecs    atomic.Int64
	openedPools []*fakeBinPool
	openedMax   []int
	sqlQueryFn  func(query string, args []driver.NamedValue) (driver.Rows, error)
	sqlExecFn   func(query string, args []driver.NamedValue) (driver.Result, error)
	poolFactory func(dsn string, maxConns int) (any, error)
}

func (d *fakeSQLDriver) Open(name string) (driver.Conn, error) {
	return &fakeSQLConn{drv: d}, nil
}

func (d *fakeSQLDriver) OpenDirectPool(dsn string, maxConns int) (any, error) {
	d.mu.Lock()
	d.openedMax = append(d.openedMax, maxConns)
	factory := d.poolFactory
	d.mu.Unlock()
	if factory != nil {
		p, err := factory(dsn, maxConns)
		if err == nil {
			if fp, ok := p.(*fakeBinPool); ok {
				d.mu.Lock()
				d.openedPools = append(d.openedPools, fp)
				d.mu.Unlock()
			}
		}
		return p, err
	}
	fp := &fakeBinPool{}
	d.mu.Lock()
	d.openedPools = append(d.openedPools, fp)
	d.mu.Unlock()
	return fp, nil
}

type fakeSQLConn struct {
	drv *fakeSQLDriver
}

func (c *fakeSQLConn) Prepare(query string) (driver.Stmt, error) {
	return &fakeSQLStmt{drv: c.drv, query: query}, nil
}
func (c *fakeSQLConn) Close() error { return nil }
func (c *fakeSQLConn) Begin() (driver.Tx, error) {
	return &fakeSQLTx{}, nil
}
func (c *fakeSQLConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return &fakeSQLTx{}, nil
}
func (c *fakeSQLConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.drv.sqlQueries.Add(1)
	if c.drv.sqlQueryFn != nil {
		return c.drv.sqlQueryFn(query, args)
	}
	return &fakeSQLRows{}, nil
}
func (c *fakeSQLConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.drv.sqlExecs.Add(1)
	if c.drv.sqlExecFn != nil {
		return c.drv.sqlExecFn(query, args)
	}
	return fakeSQLResult{lastID: 1, affected: 1}, nil
}

type fakeSQLStmt struct {
	drv   *fakeSQLDriver
	query string
}

func (s *fakeSQLStmt) Close() error  { return nil }
func (s *fakeSQLStmt) NumInput() int { return -1 }
func (s *fakeSQLStmt) Exec(args []driver.Value) (driver.Result, error) {
	s.drv.sqlExecs.Add(1)
	return fakeSQLResult{lastID: 1, affected: 1}, nil
}
func (s *fakeSQLStmt) Query(args []driver.Value) (driver.Rows, error) {
	s.drv.sqlQueries.Add(1)
	if s.drv.sqlQueryFn != nil {
		nv := make([]driver.NamedValue, len(args))
		for i, a := range args {
			nv[i] = driver.NamedValue{Ordinal: i + 1, Value: a}
		}
		return s.drv.sqlQueryFn(s.query, nv)
	}
	return &fakeSQLRows{}, nil
}

type fakeSQLTx struct{}

func (t *fakeSQLTx) Commit() error   { return nil }
func (t *fakeSQLTx) Rollback() error { return nil }

type fakeSQLResult struct {
	lastID   int64
	affected int64
}

func (r fakeSQLResult) LastInsertId() (int64, error) { return r.lastID, nil }
func (r fakeSQLResult) RowsAffected() (int64, error) { return r.affected, nil }

type fakeSQLRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func (r *fakeSQLRows) Columns() []string { return r.cols }
func (r *fakeSQLRows) Close() error      { return nil }
func (r *fakeSQLRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

func registerFakeDB(t *testing.T, name string, dialect Dialect, pool binaryPool, sqlDrv *fakeSQLDriver) *DatabaseEntity {
	t.Helper()
	drvName := "fake_bin_drv_" + GenerateUUID()
	sql.Register(drvName, sqlDrv)
	conn, err := sql.Open(drvName, "")
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	ent := DatabaseEntity{
		Name:      name,
		Conn:      conn,
		Dialect:   dialect,
		Tables:    []TableEntity{},
		stmtCache: newPreparedStmtCache(16),
		binPool:   pool,
	}
	databases = append(databases, ent)
	idx := len(databases) - 1
	t.Cleanup(func() {
		databases[idx].closeStmtCache()
		databases[idx].closeBinaryPool()
		_ = databases[idx].Conn.Close()
		for i := range databases {
			if databases[i].Name == name {
				databases = append(databases[:i], databases[i+1:]...)
				break
			}
		}
	})
	return &databases[idx]
}

// --- Step 2: Prove double query execution on fallback ---

type scannerItem struct {
	ID   int
	Note sql.NullString
}

type unsupportedFieldItem struct {
	ID   int
	Note *string
}

func TestDirectBinary_NoDoubleExecOnScannerFallback(t *testing.T) {
	pool := &fakeBinPool{
		queryFn: func(ctx context.Context, query string, args ...any) (any, error) {
			return &fakeBinRows{
				cols: []fakeBinCol{{name: "id", oid: pgOIDInt4, format: 0}, {name: "note", oid: pgOIDText, format: 0}},
				rows: [][]fakeBinCell{{{data: []byte("1")}, {data: []byte("hello")}}},
			}, nil
		},
	}
	sqlDrv := &fakeSQLDriver{
		sqlQueryFn: func(query string, args []driver.NamedValue) (driver.Rows, error) {
			return &fakeSQLRows{
				cols: []string{"id", "note"},
				rows: [][]driver.Value{{int64(1), "hello"}},
			}, nil
		},
	}
	dbName := "test_nodouble_scanner_" + GenerateUUID()
	registerFakeDB(t, dbName, POSTGRES, pool, sqlDrv)

	got, err := Select[scannerItem]().Database(dbName).NoCache().One("SELECT id, note FROM items WHERE id = ?", 1)
	if err != nil {
		t.Fatalf("One() error: %v", err)
	}
	if got.ID != 1 || !got.Note.Valid || got.Note.String != "hello" {
		t.Fatalf("unexpected item: %+v", got)
	}
	totalOne := pool.queryCount.Load() + sqlDrv.sqlQueries.Load()
	if totalOne != 1 {
		t.Errorf("One() executed query %d times (binPool=%d, sql=%d), want 1",
			totalOne, pool.queryCount.Load(), sqlDrv.sqlQueries.Load())
	}

	pool.queryCount.Store(0)
	sqlDrv.sqlQueries.Store(0)

	list, err := Select[scannerItem]().Database(dbName).NoCache().Query("SELECT id, note FROM items")
	if err != nil {
		t.Fatalf("Query() error: %v", err)
	}
	if len(list) != 1 || list[0].Note.String != "hello" {
		t.Fatalf("unexpected list: %+v", list)
	}
	totalQuery := pool.queryCount.Load() + sqlDrv.sqlQueries.Load()
	if totalQuery != 1 {
		t.Errorf("Query() executed query %d times (binPool=%d, sql=%d), want 1",
			totalQuery, pool.queryCount.Load(), sqlDrv.sqlQueries.Load())
	}
}

func TestDirectBinary_NoDoubleExecOnUnsupportedFieldFallback(t *testing.T) {
	pool := &fakeBinPool{
		queryFn: func(ctx context.Context, query string, args ...any) (any, error) {
			return &fakeBinRows{
				cols: []fakeBinCol{{name: "id", oid: pgOIDInt4, format: 0}, {name: "note", oid: pgOIDText, format: 0}},
				rows: [][]fakeBinCell{{{data: []byte("1")}, {data: []byte("abc")}}},
			}, nil
		},
	}
	sqlDrv := &fakeSQLDriver{
		sqlQueryFn: func(query string, args []driver.NamedValue) (driver.Rows, error) {
			return &fakeSQLRows{
				cols: []string{"id", "note"},
				rows: [][]driver.Value{{int64(1), "abc"}},
			}, nil
		},
	}
	dbName := "test_nodouble_unsup_" + GenerateUUID()
	registerFakeDB(t, dbName, POSTGRES, pool, sqlDrv)

	got, err := Select[unsupportedFieldItem]().Database(dbName).NoCache().One("SELECT id, note FROM items WHERE id = ?", 1)
	if err != nil {
		t.Fatalf("One() error: %v", err)
	}
	if got.Note == nil || *got.Note != "abc" {
		t.Fatalf("unexpected item: %+v", got)
	}
	total := pool.queryCount.Load() + sqlDrv.sqlQueries.Load()
	if total != 1 {
		t.Errorf("One() executed query %d times (binPool=%d, sql=%d), want 1",
			total, pool.queryCount.Load(), sqlDrv.sqlQueries.Load())
	}
}

// --- Step 3: Prove lazy ColumnInfo (oid/format only available after Next()) fails in queryBinaryOne & scalar queryBinarySlice ---

type lazyRowStruct struct {
	ID int64
}

func TestDirectBinary_LazyColumnInfoAfterNext(t *testing.T) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], 42)

	pool := &fakeBinPool{
		queryFn: func(ctx context.Context, query string, args ...any) (any, error) {
			return &fakeBinRows{
				lazyOID: true,
				cols:    []fakeBinCol{{name: "id", oid: pgOIDInt8, format: 1}},
				rows:    [][]fakeBinCell{{{data: buf[:]}}},
			}, nil
		},
	}
	db := &DatabaseEntity{Name: "lazy_test", Dialect: SQLITE, binPool: pool}

	gotStruct, handled, err := queryBinaryOne[lazyRowStruct](context.Background(), db, "SELECT id FROM t", nil)
	if err != nil || !handled {
		t.Fatalf("queryBinaryOne(struct) handled=%v err=%v", handled, err)
	}
	if gotStruct.ID != 42 {
		t.Errorf("queryBinaryOne(struct) got ID=%d, want 42", gotStruct.ID)
	}

	gotScalars, handled, err := queryBinarySlice[int64](context.Background(), db, "SELECT id FROM t", nil, false, false)
	if err != nil || !handled {
		t.Fatalf("queryBinarySlice(scalar) handled=%v err=%v", handled, err)
	}
	if len(gotScalars) != 1 || gotScalars[0] != 42 {
		t.Errorf("queryBinarySlice(scalar) got %v, want [42]", gotScalars)
	}
}

// --- Step 4: Prove binary decoding edge cases ---

type decodeEdgeRow struct {
	CreatedAt string
	BirthDate string
	BigUint   uint64
}

func TestDirectBinary_DecodingEdgeCases(t *testing.T) {
	// 1. PG binary TIMESTAMP (2025-01-02T03:04:05Z) & DATE (2025-01-02) decoded into string fields
	ts := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	usec := (ts.Unix() - pgEpochUnixSec) * 1_000_000
	var tsBuf [8]byte
	binary.BigEndian.PutUint64(tsBuf[:], uint64(usec))

	days := int32((time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC).Unix() - pgEpochUnixSec) / 86400)
	var dateBuf [4]byte
	binary.BigEndian.PutUint32(dateBuf[:], uint32(days))

	// 2. uint64 > math.MaxInt64 in text format (e.g. MySQL BIGINT UNSIGNED)
	maxU64Str := "18446744073709551615"

	pool := &fakeBinPool{
		queryFn: func(ctx context.Context, query string, args ...any) (any, error) {
			return &fakeBinRows{
				cols: []fakeBinCol{
					{name: "created_at", oid: pgOIDTimestamptz, format: 1},
					{name: "birth_date", oid: pgOIDDate, format: 1},
					{name: "big_uint", oid: 0, format: 0},
				},
				rows: [][]fakeBinCell{{
					{data: tsBuf[:]},
					{data: dateBuf[:]},
					{data: []byte(maxU64Str)},
				}},
			}, nil
		},
	}
	db := &DatabaseEntity{Name: "decode_edge", Dialect: POSTGRES, binPool: pool}

	got, handled, err := queryBinaryOne[decodeEdgeRow](context.Background(), db, "SELECT created_at, birth_date, big_uint FROM t", nil)
	if err != nil || !handled {
		t.Fatalf("queryBinaryOne handled=%v err=%v", handled, err)
	}
	if got.CreatedAt != "2025-01-02T03:04:05Z" {
		t.Errorf("CreatedAt = %q, want %q", got.CreatedAt, "2025-01-02T03:04:05Z")
	}
	if got.BirthDate != "2025-01-02" {
		t.Errorf("BirthDate = %q, want %q", got.BirthDate, "2025-01-02")
	}
	if got.BigUint != math.MaxUint64 {
		t.Errorf("BigUint = %d, want %d", got.BigUint, uint64(math.MaxUint64))
	}

	// 3. Scalar uint64 > math.MaxInt64
	poolScalar := &fakeBinPool{
		queryFn: func(ctx context.Context, query string, args ...any) (any, error) {
			return &fakeBinRows{
				cols: []fakeBinCol{{name: "big_uint", oid: 0, format: 0}},
				rows: [][]fakeBinCell{{{data: []byte(maxU64Str)}}},
			}, nil
		},
	}
	dbScalar := &DatabaseEntity{Name: "decode_edge_u64", Dialect: MYSQL, binPool: poolScalar}
	u64, handled, err := queryBinaryOne[uint64](context.Background(), dbScalar, "SELECT big_uint FROM t", nil)
	if err != nil || !handled || u64 != math.MaxUint64 {
		t.Errorf("scalar uint64: got=%d handled=%v err=%v, want %d", u64, handled, err, uint64(math.MaxUint64))
	}

	// 4. Unparseable int64 in struct field must return an error instead of silently leaving 0
	poolBad := &fakeBinPool{
		queryFn: func(ctx context.Context, query string, args ...any) (any, error) {
			return &fakeBinRows{
				cols: []fakeBinCol{{name: "id", oid: pgOIDText, format: 0}},
				rows: [][]fakeBinCell{{{data: []byte("not_a_number")}}},
			}, nil
		},
	}
	dbBad := &DatabaseEntity{Name: "decode_edge_bad", Dialect: POSTGRES, binPool: poolBad}
	_, handled, err = queryBinaryOne[lazyRowStruct](context.Background(), dbBad, "SELECT id FROM t", nil)
	if !handled || err == nil {
		t.Errorf("expected decode error for invalid int64, got handled=%v err=%v", handled, err)
	}
}

// --- Step 5: Prove korm.New SQLite MaxConns, dbFound pool leak, and Exec trailing semicolon ---

func TestDirectBinary_NewSQLiteMaxConnsAndNoLeak(t *testing.T) {
	sqlDrv := &fakeSQLDriver{}
	dbName := "test_sqlite_new_" + GenerateUUID()
	t.Cleanup(func() {
		_ = Shutdown(dbName)
		for i := range databases {
			if databases[i].Name == dbName {
				databases = append(databases[:i], databases[i+1:]...)
				break
			}
		}
	})

	if err := New(SQLITE, dbName, sqlDrv, "?disable_wal"); err != nil {
		t.Fatalf("first New() failed: %v", err)
	}
	if len(sqlDrv.openedMax) != 1 || sqlDrv.openedMax[0] != 1 {
		t.Errorf("disable_wal SQLite OpenDirectPool maxConns = %v, want [1]", sqlDrv.openedMax)
	}

	// Second New() with the same dbName (dbFound == true) must not leak an unclosed binPool
	if err := New(SQLITE, dbName, sqlDrv, "?disable_wal"); err != nil {
		t.Fatalf("second New() failed: %v", err)
	}
	if len(sqlDrv.openedPools) > 1 && !sqlDrv.openedPools[1].closed.Load() {
		t.Errorf("second New() with existing dbName leaked an unclosed binaryPool")
	}
}

func TestDirectBinary_ExecTrailingSemicolonUsesFastPath(t *testing.T) {
	pool := &fakeBinPool{}
	sqlDrv := &fakeSQLDriver{}
	dbName := "test_exec_semi_" + GenerateUUID()
	registerFakeDB(t, dbName, POSTGRES, pool, sqlDrv)

	if err := Exec(dbName, "UPDATE users SET name = $1 WHERE id = $2;", "bob", 1); err != nil {
		t.Fatalf("Exec() error: %v", err)
	}
	if pool.execCount.Load() != 1 || sqlDrv.sqlExecs.Load() != 0 {
		t.Errorf("single statement with trailing ';' used binPool=%d sql=%d, want binPool=1 sql=0",
			pool.execCount.Load(), sqlDrv.sqlExecs.Load())
	}

	// Multi-statement must still fall back to database/sql
	if err := Exec(dbName, "UPDATE users SET name = 'a'; UPDATE users SET name = 'b'"); err != nil {
		t.Fatalf("multi-statement Exec() error: %v", err)
	}
	if pool.execCount.Load() != 1 || sqlDrv.sqlExecs.Load() != 1 {
		t.Errorf("multi-statement used binPool=%d sql=%d, want binPool=1 sql=1",
			pool.execCount.Load(), sqlDrv.sqlExecs.Load())
	}
}

// --- Step 6: Prove queryBinaryMaps panic on selected mismatch & duplicate Trace on BuilderS.Set ---

func TestDirectBinary_QueryMapsSelectedMismatchNoPanic(t *testing.T) {
	pool := &fakeBinPool{
		queryFn: func(ctx context.Context, query string, args ...any) (any, error) {
			return &fakeBinRows{
				cols: []fakeBinCol{
					{name: "id", oid: pgOIDInt4, format: 0},
					{name: "name", oid: pgOIDText, format: 0},
				},
				rows: [][]fakeBinCell{{{data: []byte("1")}, {data: []byte("alice")}}},
			}, nil
		},
	}
	db := &DatabaseEntity{Name: "maps_mismatch", Dialect: POSTGRES, binPool: pool}

	rows, handled, err := queryBinaryMaps(context.Background(), db, "SELECT id, name FROM users", "id", nil)
	if err != nil || !handled {
		t.Fatalf("queryBinaryMaps handled=%v err=%v", handled, err)
	}
	if len(rows) != 1 || rows[0]["name"] != "alice" {
		t.Errorf("unexpected rows: %+v", rows)
	}
}

func TestDirectBinary_BuilderSTraceNoDuplicate(t *testing.T) {
	prev := defaultTracer.enabled
	defaultTracer.enabled = true
	ClearDBTraces()
	t.Cleanup(func() {
		defaultTracer.enabled = prev
		ClearDBTraces()
	})

	pool := &fakeBinPool{}
	sqlDrv := &fakeSQLDriver{}
	dbName := "test_trace_dup_" + GenerateUUID()
	registerFakeDB(t, dbName, POSTGRES, pool, sqlDrv)

	aff, err := ModelTable[lazyRowStruct]("items").Database(dbName).Where("id = ?", 1).Trace().Set("id = ?", 2)
	if err != nil || aff != 1 {
		t.Fatalf("Set() aff=%d err=%v", aff, err)
	}
	traces := GetDBTraces()
	if len(traces) != 1 {
		t.Errorf("got %d traces for single traced Set(), want 1: %+v", len(traces), traces)
	}
}

// --- Step 7: Prove Insert & InsertR bypass binPool on SQLite & MySQL ---

type insertTestModel struct {
	Id   int `korm:"pk"`
	Name string
}

type fakeInsertBinPool struct {
	*fakeBinPool
	insertCount atomic.Int64
	lastID      int64
}

func (p *fakeInsertBinPool) ExecInsertBinary(ctx context.Context, query string, args ...any) (int64, int64, error) {
	p.insertCount.Add(1)
	p.mu.Lock()
	p.lastQuery = query
	p.lastArgs = append([]any(nil), args...)
	p.mu.Unlock()
	return p.lastID, 1, nil
}

func registerInsertTable(db *DatabaseEntity, tableName string) {
	db.Tables = append(db.Tables, TableEntity{
		Name:       tableName,
		Pk:         "id",
		Columns:    []string{"id", "name"},
		Types:      map[string]string{"id": "int", "name": "string"},
		ModelTypes: map[string]string{"id": "int", "name": "string"},
		Tags:       map[string][]string{"id": {"pk"}},
	})
}

func TestDirectBinary_InsertFastPathSQLite(t *testing.T) {
	pool := &fakeBinPool{
		queryFn: func(ctx context.Context, query string, args ...any) (any, error) {
			if len(query) >= 6 && (query[:6] == "INSERT" || query[:6] == "insert") {
				return &fakeBinRows{
					cols: []fakeBinCol{{name: "rowid", oid: pgOIDInt8, format: 0}},
					rows: [][]fakeBinCell{{{data: []byte("77")}}},
				}, nil
			}
			return &fakeBinRows{
				cols: []fakeBinCol{
					{name: "id", oid: pgOIDInt4, format: 0},
					{name: "name", oid: pgOIDText, format: 0},
				},
				rows: [][]fakeBinCell{{{data: []byte("77")}, {data: []byte("alice")}}},
			}, nil
		},
	}
	sqlDrv := &fakeSQLDriver{}
	dbName := "test_ins_sqlite_" + GenerateUUID()
	db := registerFakeDB(t, dbName, SQLITE, pool, sqlDrv)
	registerInsertTable(db, "insert_items_sq")

	// BuilderS.Insert
	id, err := ModelTable[insertTestModel]("insert_items_sq").Database(dbName).Insert(&insertTestModel{Name: "alice"})
	if err != nil {
		t.Fatalf("BuilderS.Insert error: %v", err)
	}
	if id != 77 || sqlDrv.sqlExecs.Load() != 0 {
		t.Errorf("BuilderS.Insert(SQLite): id=%d sqlExecs=%d, want id=77 sqlExecs=0", id, sqlDrv.sqlExecs.Load())
	}

	// BuilderS.InsertR
	row, err := ModelTable[insertTestModel]("insert_items_sq").Database(dbName).InsertR(&insertTestModel{Name: "alice"})
	if err != nil {
		t.Fatalf("BuilderS.InsertR error: %v", err)
	}
	if row.Id != 77 || row.Name != "alice" || sqlDrv.sqlExecs.Load() != 0 {
		t.Errorf("BuilderS.InsertR(SQLite): row=%+v sqlExecs=%d, want id=77 sqlExecs=0", row, sqlDrv.sqlExecs.Load())
	}

	// BuilderM.Insert
	mid, err := Table("insert_items_sq").Database(dbName).Insert(map[string]any{"name": "alice"})
	if err != nil {
		t.Fatalf("BuilderM.Insert error: %v", err)
	}
	if mid != 77 || sqlDrv.sqlExecs.Load() != 0 {
		t.Errorf("BuilderM.Insert(SQLite): id=%d sqlExecs=%d, want id=77 sqlExecs=0", mid, sqlDrv.sqlExecs.Load())
	}

	// BuilderM.InsertR
	mrow, err := Table("insert_items_sq").Database(dbName).InsertR(map[string]any{"name": "alice"})
	if err != nil {
		t.Fatalf("BuilderM.InsertR error: %v", err)
	}
	if mrow["name"] != "alice" || sqlDrv.sqlExecs.Load() != 0 {
		t.Errorf("BuilderM.InsertR(SQLite): row=%+v sqlExecs=%d, want name=alice sqlExecs=0", mrow, sqlDrv.sqlExecs.Load())
	}
}

func TestDirectBinary_InsertFastPathMySQLBinaryInsertPool(t *testing.T) {
	basePool := &fakeBinPool{
		queryFn: func(ctx context.Context, query string, args ...any) (any, error) {
			return &fakeBinRows{
				cols: []fakeBinCol{
					{name: "id", oid: pgOIDInt4, format: 0},
					{name: "name", oid: pgOIDText, format: 0},
				},
				rows: [][]fakeBinCell{{{data: []byte("88")}, {data: []byte("bob")}}},
			}, nil
		},
	}
	pool := &fakeInsertBinPool{fakeBinPool: basePool, lastID: 88}
	sqlDrv := &fakeSQLDriver{}
	dbName := "test_ins_mysql_" + GenerateUUID()
	db := registerFakeDB(t, dbName, MYSQL, pool, sqlDrv)
	registerInsertTable(db, "insert_items_my")

	id, err := ModelTable[insertTestModel]("insert_items_my").Database(dbName).Insert(&insertTestModel{Name: "bob"})
	if err != nil {
		t.Fatalf("BuilderS.Insert error: %v", err)
	}
	if id != 88 || pool.insertCount.Load() != 1 || sqlDrv.sqlExecs.Load() != 0 {
		t.Errorf("BuilderS.Insert(MySQL): id=%d insertCount=%d sqlExecs=%d, want 88/1/0",
			id, pool.insertCount.Load(), sqlDrv.sqlExecs.Load())
	}

	row, err := ModelTable[insertTestModel]("insert_items_my").Database(dbName).InsertR(&insertTestModel{Name: "bob"})
	if err != nil {
		t.Fatalf("BuilderS.InsertR error: %v", err)
	}
	if row.Id != 88 || pool.insertCount.Load() != 2 || sqlDrv.sqlExecs.Load() != 0 {
		t.Errorf("BuilderS.InsertR(MySQL): row=%+v insertCount=%d sqlExecs=%d, want 88/2/0",
			row, pool.insertCount.Load(), sqlDrv.sqlExecs.Load())
	}

	mid, err := Table("insert_items_my").Database(dbName).Insert(map[string]any{"name": "bob"})
	if err != nil {
		t.Fatalf("BuilderM.Insert error: %v", err)
	}
	if mid != 88 || pool.insertCount.Load() != 3 || sqlDrv.sqlExecs.Load() != 0 {
		t.Errorf("BuilderM.Insert(MySQL): id=%d insertCount=%d sqlExecs=%d, want 88/3/0",
			mid, pool.insertCount.Load(), sqlDrv.sqlExecs.Load())
	}

	mrow, err := Table("insert_items_my").Database(dbName).InsertR(map[string]any{"name": "bob"})
	if err != nil {
		t.Fatalf("BuilderM.InsertR error: %v", err)
	}
	if mrow["name"] != "bob" || pool.insertCount.Load() != 4 || sqlDrv.sqlExecs.Load() != 0 {
		t.Errorf("BuilderM.InsertR(MySQL): row=%+v insertCount=%d sqlExecs=%d, want bob/4/0",
			mrow, pool.insertCount.Load(), sqlDrv.sqlExecs.Load())
	}
}

// --- Prove TEXT/VARCHAR (format=1) of len 1/2/4/8 mis-decodes into bool/int/uint ---

type textAsTypedRow struct {
	FlagZero  bool
	FlagFalse bool
	SmallInt  int
	MedInt    int64
	BigUint   uint64
}

func TestDirectBinary_TextColumnWithFormat1IntoIntAndBool(t *testing.T) {
	pool := &fakeBinPool{
		queryFn: func(ctx context.Context, query string, args ...any) (any, error) {
			return &fakeBinRows{
				cols: []fakeBinCol{
					{name: "flag_zero", oid: pgOIDText, format: 1},
					{name: "flag_false", oid: pgOIDVarchar, format: 1},
					{name: "small_int", oid: pgOIDText, format: 1},
					{name: "med_int", oid: pgOIDText, format: 1},
					{name: "big_uint", oid: pgOIDText, format: 1},
				},
				rows: [][]fakeBinCell{{
					{data: []byte("0")},
					{data: []byte("f")},
					{data: []byte("42")},
					{data: []byte("1234")},
					{data: []byte("12345678")},
				}},
			}, nil
		},
	}
	db := &DatabaseEntity{Name: "text_fmt1", Dialect: POSTGRES, binPool: pool}

	got, handled, err := queryBinaryOne[textAsTypedRow](context.Background(), db, "SELECT * FROM t", nil)
	if err != nil || !handled {
		t.Fatalf("queryBinaryOne handled=%v err=%v", handled, err)
	}
	if got.FlagZero {
		t.Errorf("FlagZero = true for TEXT '0', want false")
	}
	if got.FlagFalse {
		t.Errorf("FlagFalse = true for VARCHAR 'f', want false")
	}
	if got.SmallInt != 42 {
		t.Errorf("SmallInt = %d for TEXT '42', want 42", got.SmallInt)
	}
	if got.MedInt != 1234 {
		t.Errorf("MedInt = %d for TEXT '1234', want 1234", got.MedInt)
	}
	if got.BigUint != 12345678 {
		t.Errorf("BigUint = %d for TEXT '12345678', want 12345678", got.BigUint)
	}
}

// --- Prove pointer (*string, nil *string), sql.NullString (driver.Valuer), and named primitives are normalized ---

type customStatus string

func TestDirectBinary_PointerAndValuerArgsNormalized(t *testing.T) {
	pool := &fakeBinPool{}
	db := &DatabaseEntity{Name: "norm_args", Dialect: SQLITE, binPool: pool}

	dateVal := "2026-12-29"
	var nilStr *string
	nullValid := sql.NullString{String: "hello", Valid: true}
	nullInvalid := sql.NullString{Valid: false}
	status := customStatus("active")

	_, handled, err := execDirect(context.Background(), db, "UPDATE t SET a=?, b=?, c=?, d=?, e=?",
		&dateVal, nilStr, nullValid, nullInvalid, status)
	if err != nil || !handled {
		t.Fatalf("execDirect handled=%v err=%v", handled, err)
	}
	if len(pool.lastArgs) != 5 {
		t.Fatalf("expected 5 args, got %d", len(pool.lastArgs))
	}
	if s, ok := pool.lastArgs[0].(string); !ok || s != "2026-12-29" {
		t.Errorf("arg[0] (*string) = %#v (%T), want string %q", pool.lastArgs[0], pool.lastArgs[0], "2026-12-29")
	}
	if pool.lastArgs[1] != nil {
		t.Errorf("arg[1] (nil *string) = %#v (%T), want nil", pool.lastArgs[1], pool.lastArgs[1])
	}
	if s, ok := pool.lastArgs[2].(string); !ok || s != "hello" {
		t.Errorf("arg[2] (valid NullString) = %#v (%T), want string %q", pool.lastArgs[2], pool.lastArgs[2], "hello")
	}
	if pool.lastArgs[3] != nil {
		t.Errorf("arg[3] (invalid NullString) = %#v (%T), want nil", pool.lastArgs[3], pool.lastArgs[3])
	}
	if s, ok := pool.lastArgs[4].(string); !ok || s != "active" {
		t.Errorf("arg[4] (named string) = %#v (%T), want string %q", pool.lastArgs[4], pool.lastArgs[4], "active")
	}
}

type jsonHiddenPtrModel struct {
	Id        uint       `korm:"pk" json:"id"`
	CreatedAt *time.Time `korm:"now" json:"-"`
}

func TestDirectBinary_JsonDashPtrFieldNoDoubleExec(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	pool := &fakeBinPool{
		queryFn: func(ctx context.Context, query string, args ...any) (any, error) {
			return &fakeBinRows{
				cols: []fakeBinCol{{name: "id", oid: pgOIDInt8, format: 0}, {name: "created_at", oid: pgOIDText, format: 0}},
				rows: [][]fakeBinCell{{{data: []byte("1")}, {data: []byte(now.Format(time.RFC3339))}}},
			}, nil
		},
	}
	sqlDrv := &fakeSQLDriver{
		sqlQueryFn: func(query string, args []driver.NamedValue) (driver.Rows, error) {
			return &fakeSQLRows{
				cols: []string{"id", "created_at"},
				rows: [][]driver.Value{{int64(1), now}},
			}, nil
		},
	}
	dbName := "test_jsondash_" + GenerateUUID()
	registerFakeDB(t, dbName, SQLITE, pool, sqlDrv)

	got, err := Select[jsonHiddenPtrModel]().Database(dbName).NoCache().One("SELECT id, created_at FROM items WHERE id = ?", 1)
	if err != nil {
		t.Fatalf("One() error: %v", err)
	}
	if got.Id != 1 || got.CreatedAt == nil {
		t.Fatalf("unexpected row: %+v", got)
	}
	if total := pool.queryCount.Load() + sqlDrv.sqlQueries.Load(); total != 1 {
		t.Errorf("executed query %d times (binPool=%d sql=%d), want 1", total, pool.queryCount.Load(), sqlDrv.sqlQueries.Load())
	}
}

type nestedChild struct {
	Id    int
	Label string
}

type nestedParent struct {
	Id       int
	Name     string
	Note     *string
	Children []nestedChild
}

func TestDirectBinary_NestedAndRichStructUseBinPool(t *testing.T) {
	pool := &fakeBinPool{
		queryFn: func(ctx context.Context, query string, args ...any) (any, error) {
			return &fakeBinRows{
				cols: []fakeBinCol{
					{name: "id", oid: pgOIDInt8, format: 0},
					{name: "name", oid: pgOIDText, format: 0},
					{name: "note", oid: pgOIDText, format: 0},
					{name: "children.id", oid: pgOIDInt8, format: 0},
					{name: "children.label", oid: pgOIDText, format: 0},
				},
				rows: [][]fakeBinCell{
					{{data: []byte("1")}, {data: []byte("Alice")}, {data: []byte("n1")}, {data: []byte("10")}, {data: []byte("c1")}},
					{{data: []byte("1")}, {data: []byte("Alice")}, {data: []byte("n1")}, {data: []byte("11")}, {data: []byte("c2")}},
					{{data: []byte("2")}, {data: []byte("Bob")}, {isNull: true}, {data: []byte("20")}, {data: []byte("c3")}},
				},
			}, nil
		},
	}
	sqlDrv := &fakeSQLDriver{
		sqlQueryFn: func(query string, args []driver.NamedValue) (driver.Rows, error) {
			return &fakeSQLRows{
				cols: []string{"id", "name", "note", "children.id", "children.label"},
				rows: [][]driver.Value{
					{int64(1), "Alice", "n1", int64(10), "c1"},
					{int64(1), "Alice", "n1", int64(11), "c2"},
					{int64(2), "Bob", nil, int64(20), "c3"},
				},
			}, nil
		},
	}
	dbName := "test_nested_bin_" + GenerateUUID()
	registerFakeDB(t, dbName, SQLITE, pool, sqlDrv)

	// 1. Nested SelectTo(..., true) must use binPool (0 database/sql queries)
	var parents []nestedParent
	_, err := SelectTo(&parents, true).Database(dbName).NoCache().Query("SELECT * FROM parents JOIN children")
	if err != nil {
		t.Fatalf("nested SelectTo error: %v", err)
	}
	if len(parents) != 2 || len(parents[0].Children) != 2 || len(parents[1].Children) != 1 || parents[0].Note == nil || *parents[0].Note != "n1" || parents[1].Note != nil {
		t.Fatalf("unexpected nested parents: %+v", parents)
	}
	if pool.queryCount.Load() != 1 || sqlDrv.sqlQueries.Load() != 0 {
		t.Errorf("nested SelectTo used binPool=%d sql=%d, want binPool=1 sql=0", pool.queryCount.Load(), sqlDrv.sqlQueries.Load())
	}

	// 2. Non-nested rich struct One() must also use binPool (0 database/sql queries)
	pool.queryCount.Store(0)
	sqlDrv.sqlQueries.Store(0)
	one, err := Select[nestedParent]().Database(dbName).NoCache().One("SELECT id, name, note FROM parents WHERE id = ?", 1)
	if err != nil {
		t.Fatalf("rich One error: %v", err)
	}
	if one.Id != 1 || one.Name != "Alice" || one.Note == nil || *one.Note != "n1" {
		t.Fatalf("unexpected rich One: %+v", one)
	}
	if pool.queryCount.Load() != 1 || sqlDrv.sqlQueries.Load() != 0 {
		t.Errorf("rich One used binPool=%d sql=%d, want binPool=1 sql=0", pool.queryCount.Load(), sqlDrv.sqlQueries.Load())
	}
}

func TestDirectBinaryFallbackReason(t *testing.T) {
	type fastModel struct {
		Id        uint
		Name      string
		Note      *string
		Tags      []string
		CreatedAt *time.Time
		UpdatedAt time.Time
	}
	if r := directBinaryFallbackReason(reflect.TypeFor[fastModel](), []string{"id", "name", "note", "tags", "created_at", "updated_at"}); r != "" {
		t.Errorf("expected no fallback reason for fastModel, got %q", r)
	}

	if r := directBinaryFallbackReason(reflect.TypeFor[scannerItem](), []string{"id", "note"}); r == "" {
		t.Errorf("expected sql.Scanner fallback reason for scannerItem, got empty string")
	}

	type customNamedModel struct {
		Id     int
		Status customStatus
	}
	if r := directBinaryFallbackReason(reflect.TypeFor[customNamedModel](), []string{"id", "status"}); r == "" {
		t.Errorf("expected non-direct fallback reason for customNamedModel, got empty string")
	}
}
