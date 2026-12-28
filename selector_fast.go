package korm

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/kamalshkeir/kstrct"
)

// 1. Cached type name lookup (avoids fmt.Sprintf("%T", *new(T))).
var selectorTypeNameCache sync.Map // map[reflect.Type]string

func cachedTypeName[T any]() string {
	t := reflect.TypeFor[T]()
	if v, ok := selectorTypeNameCache.Load(t); ok {
		return v.(string)
	}
	name := t.String()
	selectorTypeNameCache.Store(t, name)
	return name
}

// 2. Fast arg inspection & bounded SQL adaptation cache.
const maxAdaptedSQLPerDialect = 2048

type dialectSQLCache struct {
	mu sync.RWMutex
	m  map[string]string
}

func newDialectSQLCache() *dialectSQLCache {
	return &dialectSQLCache{m: make(map[string]string, 64)}
}

var (
	adaptedSQLSQLite    = newDialectSQLCache()
	adaptedSQLPostgres  = newDialectSQLCache()
	adaptedSQLMySQL     = newDialectSQLCache()
	adaptedSQLCockroach = newDialectSQLCache()
	adaptedSQLOther     = newDialectSQLCache()
)

func getDialectSQLCache(dialect string) *dialectSQLCache {
	switch dialect {
	case SQLITE, "":
		return adaptedSQLSQLite
	case POSTGRES:
		return adaptedSQLPostgres
	case MYSQL, MARIA:
		return adaptedSQLMySQL
	case COCKROACH:
		return adaptedSQLCockroach
	default:
		return adaptedSQLOther
	}
}

func adaptSelectorSQL(rawSQL, dialect string) string {
	c := getDialectSQLCache(dialect)
	c.mu.RLock()
	if adapted, ok := c.m[rawSQL]; ok {
		c.mu.RUnlock()
		return adapted
	}
	c.mu.RUnlock()

	adapted := rawSQL
	AdaptPlaceholdersToDialect(&adapted, dialect)
	adapted = adaptAsSingleToDoubleQuotes(adapted)

	c.mu.Lock()
	if len(c.m) < maxAdaptedSQLPerDialect {
		c.m[rawSQL] = adapted
	}
	c.mu.Unlock()
	return adapted
}

// inspectQueryArgs checks in one zero-alloc pass whether args need In() expansion or time.Time unix adaptation.
func inspectQueryArgs(args []any) (hasSlice bool, hasTime bool) {
	for _, a := range args {
		switch a.(type) {
		case int, int64, int32, int16, int8,
			uint, uint64, uint32, uint16, uint8,
			float64, float32, string, bool, nil:
			continue
		case time.Time, *time.Time:
			hasTime = true
		case []int, []string, []int64, []uint, []uint8,
			[]int32, []int16, []int8, []uint16, []uint32,
			[]float32, []float64, []any:
			hasSlice = true
		}
	}
	return hasSlice, hasTime
}

// 3. Bounded prepared statement cache per DatabaseEntity.
const defaultMaxPreparedStmts = 256

type preparedStmtCache struct {
	mu     sync.RWMutex
	stmts  map[string]*sql.Stmt
	max    int
	closed bool
}

func newPreparedStmtCache(max int) *preparedStmtCache {
	if max <= 0 {
		max = defaultMaxPreparedStmts
	}
	return &preparedStmtCache{
		stmts: make(map[string]*sql.Stmt, 32),
		max:   max,
	}
}

func (c *preparedStmtCache) getOrPrepare(ctx context.Context, conn *sql.DB, query string) *sql.Stmt {
	if c == nil || conn == nil {
		return nil
	}
	c.mu.RLock()
	if c.closed {
		c.mu.RUnlock()
		return nil
	}
	if stmt, ok := c.stmts[query]; ok {
		c.mu.RUnlock()
		return stmt
	}
	full := len(c.stmts) >= c.max
	c.mu.RUnlock()
	if full {
		return nil
	}

	var (
		stmt *sql.Stmt
		err  error
	)
	if ctx != nil {
		stmt, err = conn.PrepareContext(ctx, query)
	} else {
		stmt, err = conn.Prepare(query)
	}
	if err != nil {
		return nil
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = stmt.Close()
		return nil
	}
	if existing, ok := c.stmts[query]; ok {
		c.mu.Unlock()
		_ = stmt.Close()
		return existing
	}
	if len(c.stmts) >= c.max {
		c.mu.Unlock()
		_ = stmt.Close()
		return nil
	}
	c.stmts[query] = stmt
	c.mu.Unlock()
	return stmt
}

func (c *preparedStmtCache) close() {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	stmts := c.stmts
	c.stmts = nil
	c.mu.Unlock()

	for _, stmt := range stmts {
		if stmt != nil {
			_ = stmt.Close()
		}
	}
}

func (db *DatabaseEntity) closeStmtCache() {
	if db != nil && db.stmtCache != nil {
		db.stmtCache.close()
	}
}

// 4. Direct typed struct scan plan & pooled scratch.
type scanKind uint8

const (
	scanKindDiscard scanKind = iota
	scanKindString
	scanKindInt
	scanKindInt8
	scanKindInt16
	scanKindInt32
	scanKindInt64
	scanKindUint
	scanKindUint8
	scanKindUint16
	scanKindUint32
	scanKindUint64
	scanKindFloat32
	scanKindFloat64
	scanKindBool
	scanKindBytes
	scanKindTime
	scanKindStringSlice
	scanKindPtrString
	scanKindPtrInt
	scanKindPtrInt8
	scanKindPtrInt16
	scanKindPtrInt32
	scanKindPtrInt64
	scanKindPtrUint
	scanKindPtrUint8
	scanKindPtrUint16
	scanKindPtrUint32
	scanKindPtrUint64
	scanKindPtrFloat32
	scanKindPtrFloat64
	scanKindPtrBool
	scanKindPtrTime
	scanKindScanner
)

var (
	sqlScannerType  = reflect.TypeFor[sql.Scanner]()
	bytesSliceType  = reflect.TypeFor[[]byte]()
	stringSliceType = reflect.TypeFor[[]string]()
	timeStructType  = reflect.TypeFor[time.Time]()
	discardScanPtr  = &discardScanner{}
	structPlanCache sync.Map // map[reflect.Type]*typeScanPlans
)

// parseStringSliceBytes decodes a DB-encoded []string (JSON array `["a","b"]` or CSV `a,b`) with minimal allocations.
func parseStringSliceBytes(data []byte) []string {
	s := strings.TrimSpace(unsafe.String(unsafe.SliceData(data), len(data)))
	if s == "" || s == "[]" || s == "null" {
		return nil
	}
	if len(s) >= 2 && s[0] == '[' && s[len(s)-1] == ']' {
		// Fast path for unescaped JSON string arrays (99% of cases, avoids encoding/json reflection).
		if strings.IndexByte(s, '\\') < 0 {
			inner := strings.TrimSpace(s[1 : len(s)-1])
			if inner == "" {
				return nil
			}
			n := strings.Count(inner, ",") + 1
			out := make([]string, 0, n)
			i := 0
			ok := true
			for i < len(inner) {
				for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\n' || inner[i] == '\r') {
					i++
				}
				if i >= len(inner) || inner[i] != '"' {
					ok = false
					break
				}
				i++
				start := i
				for i < len(inner) && inner[i] != '"' {
					i++
				}
				if i >= len(inner) {
					ok = false
					break
				}
				out = append(out, string([]byte(inner[start:i])))
				i++
				for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\n' || inner[i] == '\r') {
					i++
				}
				if i < len(inner) {
					if inner[i] != ',' {
						ok = false
						break
					}
					i++
				}
			}
			if ok {
				return out
			}
		}
		var out []string
		if err := json.Unmarshal(data, &out); err == nil {
			return out
		}
	}
	n := strings.Count(s, ",") + 1
	out := make([]string, 0, n)
	for {
		part, rest, found := strings.Cut(s, ",")
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, string([]byte(part)))
		}
		if !found {
			break
		}
		s = rest
	}
	return out
}

type discardScanner struct{}

func (*discardScanner) Scan(any) error { return nil }

type scanColPlan struct {
	offset uintptr
	kind   scanKind
	typ    reflect.Type // only set for scanKindScanner
}

type structScanPlan struct {
	columns     []string
	cols        []scanColPlan
	canDirect   bool
	hasScanner  bool
	scratchPool sync.Pool
}

type scanScratch struct {
	dests []any
	cells []directScanCell
}

type directScanCell struct {
	ptr  unsafe.Pointer
	kind scanKind
}

func (c *directScanCell) Scan(src any) error {
	if src == nil {
		return nil
	}
	switch c.kind {
	case scanKindString:
		switch v := src.(type) {
		case string:
			*(*string)(c.ptr) = v
		case []byte:
			*(*string)(c.ptr) = string(v)
		case int64:
			*(*string)(c.ptr) = strconv.FormatInt(v, 10)
		case float64:
			*(*string)(c.ptr) = strconv.FormatFloat(v, 'f', -1, 64)
		case bool:
			*(*string)(c.ptr) = strconv.FormatBool(v)
		default:
			*(*string)(c.ptr) = fmt.Sprint(src)
		}
		return nil

	case scanKindInt:
		n, err := toInt64(src)
		if err != nil {
			return err
		}
		*(*int)(c.ptr) = int(n)
		return nil

	case scanKindInt8:
		n, err := toInt64(src)
		if err != nil {
			return err
		}
		*(*int8)(c.ptr) = int8(n)
		return nil

	case scanKindInt16:
		n, err := toInt64(src)
		if err != nil {
			return err
		}
		*(*int16)(c.ptr) = int16(n)
		return nil

	case scanKindInt32:
		n, err := toInt64(src)
		if err != nil {
			return err
		}
		*(*int32)(c.ptr) = int32(n)
		return nil

	case scanKindInt64:
		n, err := toInt64(src)
		if err != nil {
			return err
		}
		*(*int64)(c.ptr) = n
		return nil

	case scanKindUint:
		n, err := toUint64(src)
		if err != nil {
			return err
		}
		*(*uint)(c.ptr) = uint(n)
		return nil

	case scanKindUint8:
		n, err := toUint64(src)
		if err != nil {
			return err
		}
		*(*uint8)(c.ptr) = uint8(n)
		return nil

	case scanKindUint16:
		n, err := toUint64(src)
		if err != nil {
			return err
		}
		*(*uint16)(c.ptr) = uint16(n)
		return nil

	case scanKindUint32:
		n, err := toUint64(src)
		if err != nil {
			return err
		}
		*(*uint32)(c.ptr) = uint32(n)
		return nil

	case scanKindUint64:
		n, err := toUint64(src)
		if err != nil {
			return err
		}
		*(*uint64)(c.ptr) = n
		return nil

	case scanKindFloat32:
		f, err := toFloat64(src)
		if err != nil {
			return err
		}
		*(*float32)(c.ptr) = float32(f)
		return nil

	case scanKindFloat64:
		f, err := toFloat64(src)
		if err != nil {
			return err
		}
		*(*float64)(c.ptr) = f
		return nil

	case scanKindBool:
		b, err := toBool(src)
		if err != nil {
			return err
		}
		*(*bool)(c.ptr) = b
		return nil

	case scanKindBytes:
		switch v := src.(type) {
		case []byte:
			cp := make([]byte, len(v))
			copy(cp, v)
			*(*[]byte)(c.ptr) = cp
			return nil
		case string:
			*(*[]byte)(c.ptr) = []byte(v)
			return nil
		default:
			return fmt.Errorf("korm: cannot scan %T into []byte", src)
		}

	case scanKindTime:
		switch v := src.(type) {
		case time.Time:
			*(*time.Time)(c.ptr) = v
		case int64:
			*(*time.Time)(c.ptr) = time.Unix(v, 0).UTC()
		case string:
			if t, ok := parseFlexTime(v); ok {
				*(*time.Time)(c.ptr) = t
			}
		case []byte:
			if t, ok := parseFlexTime(string(v)); ok {
				*(*time.Time)(c.ptr) = t
			}
		default:
			return fmt.Errorf("korm: cannot scan %T into time.Time", src)
		}
		return nil

	case scanKindStringSlice:
		switch v := src.(type) {
		case string:
			*(*[]string)(c.ptr) = parseStringSliceBytes([]byte(v))
		case []byte:
			*(*[]string)(c.ptr) = parseStringSliceBytes(v)
		default:
			return fmt.Errorf("korm: cannot scan %T into []string", src)
		}
		return nil

	case scanKindPtrString:
		var tmp string
		sub := directScanCell{ptr: unsafe.Pointer(&tmp), kind: scanKindString}
		if err := sub.Scan(src); err != nil {
			return err
		}
		*(*(*string))(c.ptr) = &tmp
		return nil

	case scanKindPtrInt:
		var tmp int
		sub := directScanCell{ptr: unsafe.Pointer(&tmp), kind: scanKindInt}
		if err := sub.Scan(src); err != nil {
			return err
		}
		*(*(*int))(c.ptr) = &tmp
		return nil

	case scanKindPtrInt8:
		var tmp int8
		sub := directScanCell{ptr: unsafe.Pointer(&tmp), kind: scanKindInt8}
		if err := sub.Scan(src); err != nil {
			return err
		}
		*(*(*int8))(c.ptr) = &tmp
		return nil

	case scanKindPtrInt16:
		var tmp int16
		sub := directScanCell{ptr: unsafe.Pointer(&tmp), kind: scanKindInt16}
		if err := sub.Scan(src); err != nil {
			return err
		}
		*(*(*int16))(c.ptr) = &tmp
		return nil

	case scanKindPtrInt32:
		var tmp int32
		sub := directScanCell{ptr: unsafe.Pointer(&tmp), kind: scanKindInt32}
		if err := sub.Scan(src); err != nil {
			return err
		}
		*(*(*int32))(c.ptr) = &tmp
		return nil

	case scanKindPtrInt64:
		var tmp int64
		sub := directScanCell{ptr: unsafe.Pointer(&tmp), kind: scanKindInt64}
		if err := sub.Scan(src); err != nil {
			return err
		}
		*(*(*int64))(c.ptr) = &tmp
		return nil

	case scanKindPtrUint:
		var tmp uint
		sub := directScanCell{ptr: unsafe.Pointer(&tmp), kind: scanKindUint}
		if err := sub.Scan(src); err != nil {
			return err
		}
		*(*(*uint))(c.ptr) = &tmp
		return nil

	case scanKindPtrUint8:
		var tmp uint8
		sub := directScanCell{ptr: unsafe.Pointer(&tmp), kind: scanKindUint8}
		if err := sub.Scan(src); err != nil {
			return err
		}
		*(*(*uint8))(c.ptr) = &tmp
		return nil

	case scanKindPtrUint16:
		var tmp uint16
		sub := directScanCell{ptr: unsafe.Pointer(&tmp), kind: scanKindUint16}
		if err := sub.Scan(src); err != nil {
			return err
		}
		*(*(*uint16))(c.ptr) = &tmp
		return nil

	case scanKindPtrUint32:
		var tmp uint32
		sub := directScanCell{ptr: unsafe.Pointer(&tmp), kind: scanKindUint32}
		if err := sub.Scan(src); err != nil {
			return err
		}
		*(*(*uint32))(c.ptr) = &tmp
		return nil

	case scanKindPtrUint64:
		var tmp uint64
		sub := directScanCell{ptr: unsafe.Pointer(&tmp), kind: scanKindUint64}
		if err := sub.Scan(src); err != nil {
			return err
		}
		*(*(*uint64))(c.ptr) = &tmp
		return nil

	case scanKindPtrFloat32:
		var tmp float32
		sub := directScanCell{ptr: unsafe.Pointer(&tmp), kind: scanKindFloat32}
		if err := sub.Scan(src); err != nil {
			return err
		}
		*(*(*float32))(c.ptr) = &tmp
		return nil

	case scanKindPtrFloat64:
		var tmp float64
		sub := directScanCell{ptr: unsafe.Pointer(&tmp), kind: scanKindFloat64}
		if err := sub.Scan(src); err != nil {
			return err
		}
		*(*(*float64))(c.ptr) = &tmp
		return nil

	case scanKindPtrBool:
		var tmp bool
		sub := directScanCell{ptr: unsafe.Pointer(&tmp), kind: scanKindBool}
		if err := sub.Scan(src); err != nil {
			return err
		}
		*(*(*bool))(c.ptr) = &tmp
		return nil

	case scanKindPtrTime:
		var tmp time.Time
		sub := directScanCell{ptr: unsafe.Pointer(&tmp), kind: scanKindTime}
		if err := sub.Scan(src); err != nil {
			return err
		}
		*(*(*time.Time))(c.ptr) = &tmp
		return nil
	}
	return nil
}

func toInt64(src any) (int64, error) {
	switch v := src.(type) {
	case int64:
		return v, nil
	case int:
		return int64(v), nil
	case int32:
		return int64(v), nil
	case int16:
		return int64(v), nil
	case int8:
		return int64(v), nil
	case uint64:
		return int64(v), nil
	case uint:
		return int64(v), nil
	case uint32:
		return int64(v), nil
	case uint16:
		return int64(v), nil
	case uint8:
		return int64(v), nil
	case float64:
		return int64(v), nil
	case float32:
		return int64(v), nil
	case []byte:
		return strconv.ParseInt(string(v), 10, 64)
	case string:
		return strconv.ParseInt(v, 10, 64)
	case bool:
		if v {
			return 1, nil
		}
		return 0, nil
	default:
		return 0, fmt.Errorf("korm: cannot scan %T into integer", src)
	}
}

func toUint64(src any) (uint64, error) {
	switch v := src.(type) {
	case int64:
		return uint64(v), nil
	case uint64:
		return v, nil
	case int:
		return uint64(v), nil
	case uint:
		return uint64(v), nil
	case int32:
		return uint64(v), nil
	case uint32:
		return uint64(v), nil
	case int16:
		return uint64(v), nil
	case uint16:
		return uint64(v), nil
	case int8:
		return uint64(v), nil
	case uint8:
		return uint64(v), nil
	case float64:
		return uint64(v), nil
	case float32:
		return uint64(v), nil
	case []byte:
		return strconv.ParseUint(string(v), 10, 64)
	case string:
		return strconv.ParseUint(v, 10, 64)
	case bool:
		if v {
			return 1, nil
		}
		return 0, nil
	default:
		return 0, fmt.Errorf("korm: cannot scan %T into unsigned integer", src)
	}
}

func toFloat64(src any) (float64, error) {
	switch v := src.(type) {
	case float64:
		return v, nil
	case float32:
		return float64(v), nil
	case int64:
		return float64(v), nil
	case int:
		return float64(v), nil
	case int32:
		return float64(v), nil
	case uint64:
		return float64(v), nil
	case uint:
		return float64(v), nil
	case []byte:
		return strconv.ParseFloat(string(v), 64)
	case string:
		return strconv.ParseFloat(v, 64)
	default:
		return 0, fmt.Errorf("korm: cannot scan %T into float", src)
	}
}

func toBool(src any) (bool, error) {
	switch v := src.(type) {
	case bool:
		return v, nil
	case int64:
		return v != 0, nil
	case int:
		return v != 0, nil
	case int32:
		return v != 0, nil
	case uint64:
		return v != 0, nil
	case []byte:
		if len(v) == 1 {
			if v[0] == 0 {
				return false, nil
			}
			if v[0] == 1 {
				return true, nil
			}
		}
		return strconv.ParseBool(string(v))
	case string:
		return strconv.ParseBool(v)
	default:
		return false, fmt.Errorf("korm: cannot scan %T into bool", src)
	}
}

const maxPlansPerType = 64

type typeScanPlans struct {
	mu    sync.RWMutex
	plans []*structScanPlan
}

func sameColumns(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func getStructScanPlan(baseType reflect.Type, columns []string) *structScanPlan {
	var tp *typeScanPlans
	if v, ok := structPlanCache.Load(baseType); ok {
		tp = v.(*typeScanPlans)
	} else {
		tp = &typeScanPlans{}
		actual, _ := structPlanCache.LoadOrStore(baseType, tp)
		tp = actual.(*typeScanPlans)
	}

	tp.mu.RLock()
	for _, p := range tp.plans {
		if sameColumns(p.columns, columns) {
			tp.mu.RUnlock()
			return p
		}
	}
	tp.mu.RUnlock()

	plan := buildStructScanPlan(baseType, columns)

	tp.mu.Lock()
	for _, p := range tp.plans {
		if sameColumns(p.columns, columns) {
			tp.mu.Unlock()
			return p
		}
	}
	if len(tp.plans) < maxPlansPerType {
		tp.plans = append(tp.plans, plan)
	}
	tp.mu.Unlock()
	return plan
}

func buildStructScanPlan(baseType reflect.Type, columns []string) *structScanPlan {
	colsCopy := make([]string, len(columns))
	copy(colsCopy, columns)
	plan := &structScanPlan{
		columns: colsCopy,
	}

	// If any column uses dot-notation (nested field), fall back to kstrct.Fill.
	for _, col := range columns {
		if strings.Contains(col, ".") {
			return plan
		}
	}

	// Build field lookup matching kstrct.NewBuilder rules: ToSnakeCase(field.Name) and field.Name.
	numFields := baseType.NumField()
	fieldByName := make(map[string]reflect.StructField, numFields*2)
	for i := 0; i < numFields; i++ {
		f := baseType.Field(i)
		if !f.IsExported() {
			continue
		}
		snake := kstrct.ToSnakeCase(f.Name)
		if _, exists := fieldByName[snake]; !exists {
			fieldByName[snake] = f
		}
		if f.Name != snake {
			if _, exists := fieldByName[f.Name]; !exists {
				fieldByName[f.Name] = f
			}
		}
	}

	colPlans := make([]scanColPlan, len(columns))
	hasScanner := false
	for i, col := range columns {
		f, ok := fieldByName[col]
		if !ok {
			colPlans[i] = scanColPlan{kind: scanKindDiscard}
			continue
		}
		kind, supported := classifyFieldType(f.Type)
		if !supported {
			return plan // canDirect remains false -> fallback to kstrct.Fill
		}
		if kind == scanKindScanner {
			hasScanner = true
			colPlans[i] = scanColPlan{offset: f.Offset, kind: kind, typ: f.Type}
		} else {
			colPlans[i] = scanColPlan{offset: f.Offset, kind: kind}
		}
	}

	plan.cols = colPlans
	plan.canDirect = true
	plan.hasScanner = hasScanner
	plan.scratchPool.New = func() any {
		sc := &scanScratch{
			dests: make([]any, len(colPlans)),
			cells: make([]directScanCell, len(colPlans)),
		}
		for i, cp := range colPlans {
			switch cp.kind {
			case scanKindDiscard:
				sc.dests[i] = discardScanPtr
			case scanKindScanner:
				// populated per row
			default:
				sc.cells[i].kind = cp.kind
				sc.dests[i] = &sc.cells[i]
			}
		}
		return sc
	}
	return plan
}

func classifyFieldType(t reflect.Type) (scanKind, bool) {
	if t == timeStructType {
		return scanKindTime, true
	}
	if reflect.PointerTo(t).Implements(sqlScannerType) {
		return scanKindScanner, true
	}
	if t == bytesSliceType {
		return scanKindBytes, true
	}
	if t == stringSliceType {
		return scanKindStringSlice, true
	}
	if t.Kind() == reflect.Pointer {
		et := t.Elem()
		if et == timeStructType {
			return scanKindPtrTime, true
		}
		if et.PkgPath() != "" {
			return 0, false
		}
		switch et.Kind() {
		case reflect.String:
			return scanKindPtrString, true
		case reflect.Int:
			return scanKindPtrInt, true
		case reflect.Int8:
			return scanKindPtrInt8, true
		case reflect.Int16:
			return scanKindPtrInt16, true
		case reflect.Int32:
			return scanKindPtrInt32, true
		case reflect.Int64:
			return scanKindPtrInt64, true
		case reflect.Uint:
			return scanKindPtrUint, true
		case reflect.Uint8:
			return scanKindPtrUint8, true
		case reflect.Uint16:
			return scanKindPtrUint16, true
		case reflect.Uint32:
			return scanKindPtrUint32, true
		case reflect.Uint64:
			return scanKindPtrUint64, true
		case reflect.Float32:
			return scanKindPtrFloat32, true
		case reflect.Float64:
			return scanKindPtrFloat64, true
		case reflect.Bool:
			return scanKindPtrBool, true
		default:
			return 0, false
		}
	}
	// Only handle built-in unnamed primitive types directly; named/custom types fall back to kstrct.Fill.
	if t.PkgPath() != "" {
		return 0, false
	}
	switch t.Kind() {
	case reflect.String:
		return scanKindString, true
	case reflect.Int:
		return scanKindInt, true
	case reflect.Int8:
		return scanKindInt8, true
	case reflect.Int16:
		return scanKindInt16, true
	case reflect.Int32:
		return scanKindInt32, true
	case reflect.Int64:
		return scanKindInt64, true
	case reflect.Uint:
		return scanKindUint, true
	case reflect.Uint8:
		return scanKindUint8, true
	case reflect.Uint16:
		return scanKindUint16, true
	case reflect.Uint32:
		return scanKindUint32, true
	case reflect.Uint64:
		return scanKindUint64, true
	case reflect.Float32:
		return scanKindFloat32, true
	case reflect.Float64:
		return scanKindFloat64, true
	case reflect.Bool:
		return scanKindBool, true
	default:
		return 0, false
	}
}
