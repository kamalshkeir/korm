package korm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"time"
	"unsafe"

	"github.com/kamalshkeir/kstrct"
	"github.com/kamalshkeir/lg"
)

// adaptAsSingleToDoubleQuotes replaces AS 'alias' with AS "alias" for PostgreSQL compatibility
var asQuoteRegex = regexp.MustCompile(`(?i)\bAS\s+'([^']*)'`)

func adaptAsSingleToDoubleQuotes(statement string) string {
	return asQuoteRegex.ReplaceAllString(statement, `AS "$1"`)
}

type Selector[T any] struct {
	nested      bool
	debug       bool
	ctx         context.Context
	db          *DatabaseEntity
	tx          *sql.Tx
	dest        *[]T
	defaultDest []T
	nocache     bool
	trace       bool
}

func Select[T any](nestedSlice ...bool) *Selector[T] {
	s := &Selector[T]{
		db: &databases[0],
	}
	s.dest = &s.defaultDest
	if len(nestedSlice) > 0 && nestedSlice[0] {
		s.nested = true
	}
	return s
}

// SelectTo creates a Selector targeting an existing slice pointer (e.g. for anonymous structs).
func SelectTo[T any](dest *[]T, nestedSlice ...bool) *Selector[T] {
	s := &Selector[T]{
		dest: dest,
		db:   &databases[0],
	}
	if len(nestedSlice) > 0 && nestedSlice[0] {
		s.nested = true
	}
	return s
}

func (sl *Selector[T]) Database(dbName string) *Selector[T] {
	db, err := GetMemoryDatabase(dbName)
	if err == nil {
		sl.db = db
	} else if sl.db == nil {
		sl.db = &databases[0]
	}
	return sl
}

func (sl *Selector[T]) Ctx(ct context.Context) *Selector[T] {
	sl.ctx = ct
	return sl
}

func (sl *Selector[T]) Tx(tx *sql.Tx) *Selector[T] {
	sl.tx = tx
	sl.nocache = true
	return sl
}

func (sl *Selector[T]) Debug() *Selector[T] {
	sl.debug = true
	return sl
}

func (sl *Selector[T]) NoCache() *Selector[T] {
	sl.nocache = true
	return sl
}

func (sl *Selector[T]) Trace() *Selector[T] {
	if sl == nil {
		return nil
	}
	sl.trace = true
	if sl.ctx == nil {
		sl.ctx = context.Background()
	}
	sl.ctx = context.WithValue(sl.ctx, traceEnabledKey, true)
	return sl
}

func (sl *Selector[T]) Channel(ch T) *Selector[T] {
	if sl == nil || sl.dest == nil {
		return sl
	}
	*sl.dest = []T{ch}
	return sl
}

func (sl *Selector[T]) Query(statement string, args ...any) ([]T, error) {
	return sl.query(statement, false, args...)
}

func (sl *Selector[T]) execQuery(statement string, args []any, allowStmtCache bool) (*sql.Rows, error) {
	if sl.tx != nil {
		if sl.ctx != nil {
			return sl.tx.QueryContext(sl.ctx, statement, args...)
		}
		return sl.tx.Query(statement, args...)
	}
	if allowStmtCache && sl.db.stmtCache != nil {
		if stmt := sl.db.stmtCache.getOrPrepare(sl.ctx, sl.db.Conn, statement); stmt != nil {
			if sl.ctx != nil {
				return stmt.QueryContext(sl.ctx, args...)
			}
			return stmt.Query(args...)
		}
	}
	if sl.ctx != nil {
		return sl.db.Conn.QueryContext(sl.ctx, statement, args...)
	}
	return sl.db.Conn.Query(statement, args...)
}

func (sl *Selector[T]) prepareStatement(statement string, args []any) (string, []any) {
	hasSlice, hasTime := false, false
	if len(args) > 0 {
		hasSlice, hasTime = inspectQueryArgs(args)
	}
	if hasSlice {
		statement, args = In(statement, args...)
		AdaptPlaceholdersToDialect(&statement, sl.db.Dialect)
		statement = adaptAsSingleToDoubleQuotes(statement)
	} else {
		statement = adaptSelectorSQL(statement, sl.db.Dialect)
	}
	if hasTime {
		adaptTimeToUnixArgs(&args)
	}
	return statement, args
}

func (sl *Selector[T]) query(statement string, single bool, args ...any) ([]T, error) {
	if sl == nil || sl.dest == nil {
		return nil, errors.New("selector or destination is nil")
	}
	if sl.db == nil {
		if len(databases) > 0 {
			sl.db = &databases[0]
		} else {
			return nil, errors.New("no database connection available")
		}
	}
	// Ensure we have a context with trace flag if tracing is enabled
	if sl.trace && sl.ctx == nil {
		sl.ctx = context.WithValue(context.Background(), traceEnabledKey, true)
	}

	var stt string
	if useCache && !sl.nocache {
		typ := cachedTypeName[T]()
		// Include database name and type in cache key to prevent cross-database and cross-type cache collisions.
		// Prefix with "one::" for single-row queries so One() never truncates cached results for Query().
		if single {
			stt = "one::" + sl.db.Name + "::" + typ + "::" + statement + fmt.Sprint(args...)
		} else {
			stt = sl.db.Name + "::" + typ + "::" + statement + fmt.Sprint(args...)
		}
		if v, ok := cacheQ.Get(stt); ok {
			if cached, ok := v.([]T); ok {
				if len(*sl.dest) == 0 {
					*sl.dest = cached
					return *sl.dest, nil
				}
			}
		}
	}

	statement, args = sl.prepareStatement(statement, args)
	if sl.debug {
		lg.Info("DEBUG SELECTOR", "statement", statement, "args", fmt.Sprintf("%v", args))
	}

	if sl.tx == nil && sl.db.binPool != nil {
		if res, handled, err := queryBinarySlice[T](sl.ctx, sl.db, statement, args, single, sl.nested); handled {
			if err != nil {
				return nil, err
			}
			*sl.dest = res
			if useCache && !sl.nocache && len(*sl.dest) > 0 {
				cacheQ.Set(stt, *sl.dest)
			}
			return *sl.dest, nil
		}
	}

	rows, err := sl.execQuery(statement, args, true)
	if err != nil {
		return nil, err
	}
	isChan, err := sl.scanRows(rows, single)
	if err != nil {
		return nil, err
	}
	if useCache && !sl.nocache && !isChan && len(*sl.dest) > 0 {
		cacheQ.Set(stt, *sl.dest)
	}
	return *sl.dest, nil
}

func (sl *Selector[T]) Named(statement string, args map[string]any, unsafe ...bool) ([]T, error) {
	return sl.named(statement, args, false, unsafe...)
}

func (sl *Selector[T]) named(statement string, args map[string]any, single bool, unsafe ...bool) ([]T, error) {
	if sl == nil || sl.dest == nil {
		return nil, errors.New("selector or destination is nil")
	}
	if sl.db == nil {
		if len(databases) > 0 {
			sl.db = &databases[0]
		} else {
			return nil, errors.New("no database connection available")
		}
	}
	if sl.trace {
		if sl.ctx == nil {
			sl.ctx = context.Background()
		}
		sl.ctx = context.WithValue(sl.ctx, traceEnabledKey, true)
	}

	var stt string
	if useCache && !sl.nocache {
		typ := cachedTypeName[T]()
		// Include database name and type in cache key to prevent cross-database and cross-type cache collisions.
		// Prefix with "one::" for single-row queries so NamedOne() never truncates cached results for Named().
		if single {
			stt = "one::" + sl.db.Name + "::" + typ + "::" + statement + fmt.Sprint(args)
		} else {
			stt = sl.db.Name + "::" + typ + "::" + statement + fmt.Sprint(args)
		}
		if v, ok := cacheQ.Get(stt); ok {
			if cached, ok := v.([]T); ok {
				if len(*sl.dest) == 0 {
					*sl.dest = cached
					return *sl.dest, nil
				}
			}
		}
	}

	for k, vv := range args {
		switch v := vv.(type) {
		case time.Time:
			args[k] = v.Unix()
		case *time.Time:
			if v != nil {
				args[k] = v.Unix()
			} else {
				delete(args, k)
				continue
			}
		case string:
			args[k] = strings.ReplaceAll(v, "T", " ")
		case *string:
			if v != nil {
				args[k] = strings.ReplaceAll(*v, "T", " ")
			} else {
				delete(args, k)
				continue
			}
		}
	}
	var query string
	var newargs []any
	if len(unsafe) > 0 && unsafe[0] {
		var err error
		query, err = UnsafeNamedQuery(statement, args)
		if err != nil {
			return nil, err
		}
	} else {
		var err error
		query, newargs, err = AdaptNamedParams(sl.db.Dialect, statement, args)
		if err != nil {
			return nil, err
		}
	}
	// Replace AS 'alias' with AS "alias" for PostgreSQL compatibility
	query = adaptAsSingleToDoubleQuotes(query)
	if sl.debug {
		lg.Printfs("yl%s , args: %v", query, newargs)
	}
	isUnsafe := len(unsafe) > 0 && unsafe[0]
	if sl.tx == nil && !isUnsafe && sl.db.binPool != nil {
		if res, handled, err := queryBinarySlice[T](sl.ctx, sl.db, query, newargs, single, sl.nested); handled {
			if err != nil {
				return nil, err
			}
			*sl.dest = res
			if useCache && !sl.nocache && len(*sl.dest) > 0 {
				cacheQ.Set(stt, *sl.dest)
			}
			return *sl.dest, nil
		}
	}
	rows, err := sl.execQuery(query, newargs, !isUnsafe)
	if err != nil {
		return nil, err
	}
	isChan, err := sl.scanRows(rows, single)
	if err != nil {
		return nil, err
	}
	if useCache && !sl.nocache && !isChan && len(*sl.dest) > 0 {
		cacheQ.Set(stt, *sl.dest)
	}
	return *sl.dest, nil
}

func (sl *Selector[T]) scanRows(rows *sql.Rows, single bool) (bool, error) {
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return false, err
	}

	tType := reflect.TypeFor[T]()
	isPtr := tType.Kind() == reflect.Pointer
	baseType := tType
	if isPtr {
		baseType = tType.Elem()
	}
	isNested := sl.nested
	isChan := len(*sl.dest) == 1 || baseType.Kind() == reflect.Chan
	timeType := reflect.TypeFor[time.Time]()
	isMap, isStrct, isArith := false, false, false
	switch baseType.Kind() {
	case reflect.Map:
		isMap = true
	case reflect.Chan:
		elemType := baseType.Elem()
		if elemType.Kind() == reflect.Pointer {
			elemType = elemType.Elem()
		}
		switch elemType.Kind() {
		case reflect.Map:
			isMap = true
		case reflect.Struct:
			if elemType == timeType {
				isArith = true
			} else {
				isStrct = true
			}
		default:
			isArith = true
		}
	case reflect.Struct:
		if baseType == timeType {
			isArith = true
		} else {
			isStrct = true
		}
	default:
		isArith = true
	}

	if isStrct && !isChan && !isNested {
		if plan := getStructScanPlan(baseType, columns); plan.canDirect {
			return false, sl.scanRowsDirect(rows, plan, isPtr, baseType, single)
		}
	}

	var (
		columnsPtrToValues = make([]any, len(columns))
		kv                 = make([]kstrct.KV, len(columns))
		temp               = new(T)
		zero               T
		lastData           []kstrct.KV
		index              = 0
	)
loop:
	for rows.Next() {
		for i := range kv {
			kv[i].Key = columns[i]
			columnsPtrToValues[i] = &kv[i].Value
		}
		if err := rows.Scan(columnsPtrToValues...); err != nil {
			return isChan, err
		}
		// Convert []byte to string for all dialects (MySQL, SQLite, PostgreSQL can all return []byte for certain column types)
		for i, kvv := range kv {
			if v, ok := kvv.Value.([]byte); ok {
				kv[i] = kstrct.KV{Key: kvv.Key, Value: string(v)}
			}
		}
		switch {
		case isStrct && !isChan:
			if !isNested {
				if isPtr {
					newElem := reflect.New(baseType).Interface().(T)
					if err := kstrct.Fill(newElem, kv); lg.CheckError(err) {
						return isChan, err
					}
					*sl.dest = append(*sl.dest, newElem)
				} else {
					if err := kstrct.Fill(temp, kv); lg.CheckError(err) {
						return isChan, err
					}
					*sl.dest = append(*sl.dest, *temp)
					*temp = zero
				}
				if single {
					break loop
				}
				continue loop
			}
			if len(lastData) == 0 {
				lastData = make([]kstrct.KV, len(kv))
				copy(lastData, kv)
				if isPtr {
					newElem := reflect.New(baseType).Interface().(T)
					*sl.dest = append(*sl.dest, newElem)
					temp = &(*sl.dest)[0]
					if err := kstrct.Fill(*temp, kv, true); lg.CheckError(err) {
						return isChan, err
					}
				} else {
					*sl.dest = append(*sl.dest, zero)
					temp = &(*sl.dest)[0]
					if err := kstrct.Fill(temp, kv, true); lg.CheckError(err) {
						return isChan, err
					}
				}
			} else {
				for _, kvv := range kv {
					if kvv.Key == columns[0] {
						foundk := false
						for _, ld := range lastData {
							if ld.Key == columns[0] && ld.Value == kvv.Value {
								foundk = true
								break
							}
						}
						if !foundk {
							if single {
								break loop
							}
							lastData = append(lastData, kvv)
							index++
							if isPtr {
								newElem := reflect.New(baseType).Interface().(T)
								*sl.dest = append(*sl.dest, newElem)
								temp = &(*sl.dest)[index]
								if err := kstrct.Fill(*temp, kv, true); lg.CheckError(err) {
									return isChan, err
								}
							} else {
								*sl.dest = append(*sl.dest, zero)
								temp = &(*sl.dest)[index]
								if err := kstrct.Fill(temp, kv, true); lg.CheckError(err) {
									return isChan, err
								}
							}
						} else {
							lastData = append(lastData, kvv)
							if !isPtr {
								if err := kstrct.Fill(&(*sl.dest)[index], kv, true); lg.CheckError(err) {
									return isChan, err
								}
							} else {
								if err := kstrct.Fill((*sl.dest)[index], kv, true); lg.CheckError(err) {
									return isChan, err
								}
							}
						}
						break
					}
				}
			}
			continue loop
		case isMap && !isChan:
			if isNested {
				return isChan, fmt.Errorf("map is not nested struct")
			}
			m := make(map[string]any, len(kv))
			for _, kvv := range kv {
				m[kvv.Key] = kvv.Value
			}
			if isPtr {
				if v, ok := any(&m).(T); ok {
					*sl.dest = append(*sl.dest, v)
				}
			} else {
				if v, ok := any(m).(T); ok {
					*sl.dest = append(*sl.dest, v)
				}
			}
			if single {
				break loop
			}
			continue loop
		case isArith && !isChan:
			if isNested {
				return isChan, fmt.Errorf("arithmetic types cannot be nested")
			}
			if len(kv) == 1 {
				vKV := kv[0]
				if v, ok := convertScalar[T](vKV.Value, isPtr); ok {
					*sl.dest = append(*sl.dest, v)
				} else {
					elem := reflect.New(tType).Elem()
					if err := kstrct.SetReflectFieldValue(elem, vKV.Value); err != nil {
						return isChan, err
					}
					*sl.dest = append(*sl.dest, elem.Interface().(T))
				}
				if single {
					break loop
				}
				continue loop
			}
		case isChan:
			switch {
			case isStrct:
				if isPtr {
					return isChan, fmt.Errorf("channel of pointers not allowed in case of structs")
				}
				if !isNested {
					if err := kstrct.Fill((*sl.dest)[0], kv); lg.CheckError(err) {
						return isChan, err
					}
					continue loop
				}
				if err := kstrct.Fill((*sl.dest)[0], kv, true); lg.CheckError(err) {
					return isChan, err
				}
				continue loop
			case isMap:
				if isNested {
					return isChan, fmt.Errorf("map cannot be nested")
				}
				m := make(map[string]any, len(kv))
				for _, vkv := range kv {
					m[vkv.Key] = vkv.Value
				}
				if v, ok := any((*sl.dest)[0]).(chan map[string]any); ok {
					v <- m
				} else if v, ok := any((*sl.dest)[0]).(chan *map[string]any); ok {
					v <- &m
				}
				continue loop
			case isArith:
				if isNested {
					return isChan, fmt.Errorf("type cannot be nested")
				}
				chanType := reflect.New(baseType.Elem()).Elem()
				for _, vKv := range kv {
					if chanType.Kind() == reflect.Struct || (chanType.Kind() == reflect.Ptr && chanType.Elem().Kind() == reflect.Struct) {
						m := make(map[string]any, len(kv))
						for _, vkv := range kv {
							m[vkv.Key] = vkv.Value
						}
						if err := kstrct.SetReflectFieldValue(chanType, m); lg.CheckError(err) {
							return isChan, err
						}
					} else {
						if err := kstrct.SetReflectFieldValue(chanType, vKv.Value); lg.CheckError(err) {
							return isChan, err
						}
					}
					reflect.ValueOf((*sl.dest)[0]).Send(chanType)
				}
			default:
				return isChan, fmt.Errorf("channel case not handled")
			}
		default:
			return isChan, fmt.Errorf("default triggered, case not handled")
		}
	}
	if err := rows.Err(); err != nil {
		return isChan, err
	}
	return isChan, nil
}

func convertScalar[T any](val any, isPtr bool) (T, bool) {
	var out T
	if val == nil {
		return out, true
	}
	if !isPtr {
		if vok, ok := val.(T); ok {
			return vok, true
		}
		switch p := any(&out).(type) {
		case *int:
			if v, ok := val.(int64); ok {
				*p = int(v)
				return out, true
			}
		case *int32:
			if v, ok := val.(int64); ok {
				*p = int32(v)
				return out, true
			}
		case *int16:
			if v, ok := val.(int64); ok {
				*p = int16(v)
				return out, true
			}
		case *int8:
			if v, ok := val.(int64); ok {
				*p = int8(v)
				return out, true
			}
		case *uint:
			if v, ok := val.(int64); ok {
				*p = uint(v)
				return out, true
			}
		case *uint64:
			if v, ok := val.(int64); ok {
				*p = uint64(v)
				return out, true
			}
		case *uint32:
			if v, ok := val.(int64); ok {
				*p = uint32(v)
				return out, true
			}
		case *float32:
			if v, ok := val.(float64); ok {
				*p = float32(v)
				return out, true
			}
		}
		return out, false
	}
	switch p := any(&out).(type) {
	case **string:
		if v, ok := val.(string); ok {
			*p = &v
			return out, true
		}
	case **int:
		if v, ok := val.(int64); ok {
			vv := int(v)
			*p = &vv
			return out, true
		}
	case **int64:
		if v, ok := val.(int64); ok {
			*p = &v
			return out, true
		}
	case **uint:
		if v, ok := val.(int64); ok {
			vv := uint(v)
			*p = &vv
			return out, true
		}
	case **float64:
		if v, ok := val.(float64); ok {
			*p = &v
			return out, true
		}
	case **bool:
		if v, ok := val.(bool); ok {
			*p = &v
			return out, true
		}
	case **time.Time:
		if v, ok := val.(time.Time); ok {
			*p = &v
			return out, true
		}
	}
	return out, false
}

func bindScanScratch(sc *scanScratch, plan *structScanPlan, basePtr unsafe.Pointer) {
	for i, cp := range plan.cols {
		switch cp.kind {
		case scanKindDiscard:
			continue
		case scanKindScanner:
			sc.dests[i] = reflect.NewAt(cp.typ, unsafe.Add(basePtr, cp.offset)).Interface()
		default:
			sc.cells[i].ptr = unsafe.Add(basePtr, cp.offset)
		}
	}
}

func releaseScanScratch(plan *structScanPlan, sc *scanScratch) {
	for i := range sc.cells {
		sc.cells[i].ptr = nil
	}
	if plan.hasScanner {
		for i, cp := range plan.cols {
			if cp.kind == scanKindScanner {
				sc.dests[i] = nil
			}
		}
	}
	plan.scratchPool.Put(sc)
}

func (sl *Selector[T]) scanRowsDirect(rows *sql.Rows, plan *structScanPlan, isPtr bool, baseType reflect.Type, single bool) error {
	sc := plan.scratchPool.Get().(*scanScratch)
	defer releaseScanScratch(plan, sc)

	if !isPtr {
		var zero T
		for rows.Next() {
			idx := len(*sl.dest)
			*sl.dest = append(*sl.dest, zero)
			basePtr := unsafe.Pointer(&(*sl.dest)[idx])
			bindScanScratch(sc, plan, basePtr)
			if err := rows.Scan(sc.dests...); err != nil {
				*sl.dest = (*sl.dest)[:idx]
				return err
			}
			if single {
				break
			}
		}
	} else {
		for rows.Next() {
			elemVal := reflect.New(baseType)
			basePtr := elemVal.UnsafePointer()
			bindScanScratch(sc, plan, basePtr)
			if err := rows.Scan(sc.dests...); err != nil {
				return err
			}
			*sl.dest = append(*sl.dest, elemVal.Interface().(T))
			if single {
				break
			}
		}
	}
	return rows.Err()
}

// One executes the query and returns a single record of T. Returns ErrNoData if no row was found.
func (sl *Selector[T]) One(statement string, args ...any) (T, error) {
	var zero T
	if sl != nil && sl.dest == &sl.defaultDest && (!useCache || sl.nocache) && !sl.nested {
		tType := reflect.TypeFor[T]()
		isPtr := tType.Kind() == reflect.Pointer
		baseType := tType
		if isPtr {
			baseType = tType.Elem()
		}
		isFlatStruct := baseType.Kind() == reflect.Struct && baseType != reflect.TypeFor[time.Time]()
		isScalar := isDirectScalarType(tType)
		if isFlatStruct || isScalar {
			if sl.db == nil {
				if len(databases) > 0 {
					sl.db = &databases[0]
				} else {
					return zero, errors.New("no database connection available")
				}
			}
			canDirectScalar := isScalar && sl.tx == nil && sl.db.binPool != nil
			if isFlatStruct || canDirectScalar {
				if sl.trace && sl.ctx == nil {
					sl.ctx = context.WithValue(context.Background(), traceEnabledKey, true)
				}
				statement, args = sl.prepareStatement(statement, args)
				if sl.debug {
					lg.Info("DEBUG SELECTOR", "statement", statement, "args", fmt.Sprintf("%v", args))
				}
				if sl.tx == nil && sl.db.binPool != nil {
					if out, handled, err := queryBinaryOne[T](sl.ctx, sl.db, statement, args); handled {
						return out, err
					}
				}
				if isFlatStruct {
					rows, err := sl.execQuery(statement, args, true)
					if err != nil {
						return zero, err
					}
					columns, err := rows.Columns()
					if err != nil {
						_ = rows.Close()
						return zero, err
					}
					if plan := getStructScanPlan(baseType, columns); plan.canDirect {
						defer rows.Close()
						if !rows.Next() {
							if err := rows.Err(); err != nil {
								return zero, err
							}
							return zero, ErrNoData
						}
						sc := plan.scratchPool.Get().(*scanScratch)
						defer releaseScanScratch(plan, sc)
						var out T
						if !isPtr {
							bindScanScratch(sc, plan, unsafe.Pointer(&out))
						} else {
							elemVal := reflect.New(baseType)
							bindScanScratch(sc, plan, elemVal.UnsafePointer())
							out = elemVal.Interface().(T)
						}
						if err := rows.Scan(sc.dests...); err != nil {
							return zero, err
						}
						if err := rows.Err(); err != nil {
							return zero, err
						}
						return out, nil
					}
					// Fallback to full scanRows without re-executing the query
					_, err = sl.scanRows(rows, true)
					if err != nil {
						return zero, err
					}
					if len(*sl.dest) == 0 {
						return zero, ErrNoData
					}
					return (*sl.dest)[0], nil
				}
			}
		}
	}

	res, err := sl.query(statement, true, args...)
	if err != nil {
		return zero, err
	}
	if len(res) == 0 {
		return zero, ErrNoData
	}
	return res[0], nil
}

// NamedOne executes the named query and returns a single record of T. Returns ErrNoData if no row was found.
func (sl *Selector[T]) NamedOne(statement string, args map[string]any, unsafe ...bool) (T, error) {
	res, err := sl.named(statement, args, true, unsafe...)
	if err != nil {
		return *new(T), err
	}
	if len(res) == 0 {
		return *new(T), ErrNoData
	}
	return res[0], nil
}

// The input can be a struct, a pointer to a struct, or a pointer to a pointer to a struct.
func ResetStruct(input interface{}) error {
	v := reflect.ValueOf(input)

	// Handle double pointer
	if v.Kind() == reflect.Ptr && v.Elem().Kind() == reflect.Ptr {
		if v.IsNil() || v.Elem().IsNil() || v.Elem().Elem().Kind() != reflect.Struct {
			return errors.New("input must be a non-nil pointer to a struct or a struct")
		}
		v = v.Elem().Elem() // Dereference to get to the struct
	} else if v.Kind() == reflect.Ptr {
		// Handle single pointer
		if v.IsNil() || v.Elem().Kind() != reflect.Struct {
			return errors.New("input must be a non-nil pointer to a struct or a struct")
		}
		v = v.Elem()
	} else if v.Kind() != reflect.Struct {
		// Handle non-pointer struct
		return errors.New("input must be a struct or a pointer to a struct")
	}

	// Iterate through the fields and reset them
	for i := 0; i < v.NumField(); i++ {
		field := v.Field(i)
		if field.CanSet() {
			field.Set(reflect.Zero(field.Type()))
		}
	}

	return nil
}
