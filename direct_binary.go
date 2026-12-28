package korm

import (
	"context"
	"database/sql/driver"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/kamalshkeir/kstrct"
	"github.com/kamalshkeir/lg"
)

// Duck-typed contracts for zero-alloc direct binary drivers (pgdriver, mysqldriver, sqlitedriver).
// Zero cross-package imports: drivers remain completely agnostic of korm and kstrct.

type binaryDriverOpener interface {
	OpenDirectPool(dsn string, maxConns int) (any, error)
}

type binaryPool interface {
	QueryDirect(ctx context.Context, query string, args ...any) (any, error)
	ExecBinary(ctx context.Context, query string, args ...any) (int64, error)
	Close() error
}

// Optional duck-typed extension for drivers that can return LastInsertId directly (MySQL, SQLite).
type binaryInsertPool interface {
	ExecInsertBinary(ctx context.Context, query string, args ...any) (lastInsertID int64, rowsAffected int64, err error)
}

type binaryRows interface {
	ColumnCount() int
	ColumnInfo(i int) (name string, oid uint32, format int16)
	Next() bool
	RawColumn(i int) (data []byte, isNull bool)
	Err() error
	Close() error
}

// PostgreSQL OIDs used for binary wire decoding (driver-agnostic uint32 codes).
const (
	pgOIDBool        uint32 = 16
	pgOIDBytea       uint32 = 17
	pgOIDChar        uint32 = 18
	pgOIDName        uint32 = 19
	pgOIDInt8        uint32 = 20
	pgOIDInt2        uint32 = 21
	pgOIDInt4        uint32 = 23
	pgOIDText        uint32 = 25
	pgOIDJSON        uint32 = 114
	pgOIDFloat4      uint32 = 700
	pgOIDFloat8      uint32 = 701
	pgOIDBpchar      uint32 = 1042
	pgOIDVarchar     uint32 = 1043
	pgOIDDate        uint32 = 1082
	pgOIDTimestamp   uint32 = 1114
	pgOIDTimestamptz uint32 = 1184
	pgOIDUUID        uint32 = 2950
	pgOIDJSONB       uint32 = 3802
	pgEpochUnixSec   int64  = 946684800
)

func (db *DatabaseEntity) closeBinaryPool() {
	if db != nil && db.binPool != nil {
		_ = db.binPool.Close()
		db.binPool = nil
	}
}

func directBefore(ctx context.Context, query string, args []any) (time.Time, bool) {
	tracing := ctx != nil && ctx.Value(traceEnabledKey) != nil
	if !logQueries && !tracing {
		return time.Time{}, false
	}
	if logQueries {
		lg.Printfs("yl> %s %v", query, args)
	}
	return time.Now(), true
}

func directAfter(ctx context.Context, dbName, query string, args []any, start time.Time, active bool, isMutation bool) {
	if isMutation {
		flushCache()
		if len(query) >= 4 && (strings.HasPrefix(query, "DROP") || strings.HasPrefix(query, "drop") || strings.Contains(strings.ToUpper(query), "DROP")) {
			if v, ok := hooks.Get("drop"); ok {
				for _, vv := range v {
					vv(HookData{
						Operation: "drop",
						Data: map[string]any{
							"query": query,
							"args":  args,
						},
					})
				}
			}
		}
	}
	if !active {
		return
	}
	duration := time.Since(start)
	if ctx != nil && ctx.Value(traceEnabledKey) != nil && defaultTracer.enabled {
		if dbName == "" {
			dbName = defaultDB
		}
		defaultTracer.addTrace(TraceData{
			Database:  dbName,
			Query:     query,
			Args:      args,
			StartTime: start,
			Duration:  duration,
		})
	}
	if logQueries {
		lg.InfoC("Query executed",
			"query", query,
			"args", fmt.Sprint(args...),
			"duration", duration)
	}
}

func isDirectPrimitiveArg(arg any) bool {
	switch arg.(type) {
	case nil, int, int64, int32, int16, int8,
		uint, uint64, uint32, uint16, uint8,
		float64, float32, bool, string, []byte, time.Time:
		return true
	}
	return false
}

func normalizeOneDirectArg(arg any) (any, error) {
	if isDirectPrimitiveArg(arg) {
		return arg, nil
	}
	if v, ok := arg.(driver.Valuer); ok {
		rv := reflect.ValueOf(arg)
		if rv.Kind() == reflect.Pointer && rv.IsNil() {
			return nil, nil
		}
		val, err := v.Value()
		if err != nil {
			return nil, err
		}
		if isDirectPrimitiveArg(val) {
			return val, nil
		}
		arg = val
	}
	rv := reflect.ValueOf(arg)
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil, nil
		}
		rv = rv.Elem()
		iv := rv.Interface()
		if isDirectPrimitiveArg(iv) {
			return iv, nil
		}
		if v, ok := iv.(driver.Valuer); ok {
			val, err := v.Value()
			if err != nil {
				return nil, err
			}
			return val, nil
		}
	}
	switch rv.Kind() {
	case reflect.String:
		return rv.String(), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int(), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return rv.Uint(), nil
	case reflect.Float32, reflect.Float64:
		return rv.Float(), nil
	case reflect.Bool:
		return rv.Bool(), nil
	case reflect.Slice:
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			return rv.Bytes(), nil
		}
	}
	return rv.Interface(), nil
}

// normalizeDirectArgs converts pointers, nil pointers, driver.Valuer, and named primitives
// into raw primitive values understood by binary drivers, with 0 allocations on the common primitive path.
func normalizeDirectArgs(args []any) ([]any, error) {
	allPrimitive := true
	for _, a := range args {
		if !isDirectPrimitiveArg(a) {
			allPrimitive = false
			break
		}
	}
	if allPrimitive {
		return args, nil
	}
	out := make([]any, len(args))
	for i, a := range args {
		v, err := normalizeOneDirectArg(a)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

// execDirect executes INSERT/UPDATE/DELETE directly on the binary pool if available,
// bypassing database/sql completely while honoring Korm hooks, cache invalidation, logging, and tracing.
func execDirect(ctx context.Context, db *DatabaseEntity, query string, args ...any) (int64, bool, error) {
	if db == nil || db.binPool == nil {
		return 0, false, nil
	}
	normArgs, err := normalizeDirectArgs(args)
	if err != nil {
		return 0, true, err
	}
	start, active := directBefore(ctx, query, normArgs)
	affected, err := db.binPool.ExecBinary(ctx, query, normArgs...)
	if err != nil {
		return affected, true, err
	}
	directAfter(ctx, db.Name, query, normArgs, start, active, true)
	return affected, true, nil
}

// execInsertDirect executes a non-Postgres INSERT on the binary pool returning LastInsertId:
// uses binaryInsertPool.ExecInsertBinary if implemented (MySQL/SQLite), or SQLite RETURNING rowid.
func execInsertDirect(ctx context.Context, db *DatabaseEntity, query string, args ...any) (int64, bool, error) {
	if db == nil || db.binPool == nil {
		return 0, false, nil
	}
	normArgs, err := normalizeDirectArgs(args)
	if err != nil {
		return 0, true, err
	}
	if ip, ok := db.binPool.(binaryInsertPool); ok {
		start, active := directBefore(ctx, query, normArgs)
		lastID, _, err := ip.ExecInsertBinary(ctx, query, normArgs...)
		if err != nil {
			return 0, true, err
		}
		directAfter(ctx, db.Name, query, normArgs, start, active, true)
		return lastID, true, nil
	}
	if db.Dialect == SQLITE {
		id64, handled, err := queryBinaryOne[int64](ctx, db, query+" RETURNING rowid", normArgs)
		if handled {
			if err != nil {
				return 0, true, err
			}
			flushCache()
			return id64, true, nil
		}
	}
	return 0, false, nil
}

// decodeBinaryInt64 decodes a binary/text integer column without allocating.
func decodeBinaryInt64(oid uint32, format int16, data []byte) (int64, bool) {
	if format == 1 {
		switch oid {
		case pgOIDInt2:
			if len(data) >= 2 {
				return int64(int16(binary.BigEndian.Uint16(data))), true
			}
		case pgOIDInt4:
			if len(data) >= 4 {
				return int64(int32(binary.BigEndian.Uint32(data))), true
			}
		case pgOIDInt8:
			if len(data) >= 8 {
				return int64(binary.BigEndian.Uint64(data)), true
			}
		case pgOIDBool:
			if len(data) >= 1 {
				if data[0] != 0 {
					return 1, true
				}
				return 0, true
			}
		case pgOIDFloat4:
			if len(data) >= 4 {
				return int64(math.Float32frombits(binary.BigEndian.Uint32(data))), true
			}
		case pgOIDFloat8:
			if len(data) >= 8 {
				return int64(math.Float64frombits(binary.BigEndian.Uint64(data))), true
			}
		}
		if oid == 0 {
			if len(data) == 8 {
				return int64(binary.BigEndian.Uint64(data)), true
			}
			if len(data) == 4 {
				return int64(int32(binary.BigEndian.Uint32(data))), true
			}
			if len(data) == 2 {
				return int64(int16(binary.BigEndian.Uint16(data))), true
			}
		}
	}
	v, err := strconv.ParseInt(unsafe.String(unsafe.SliceData(data), len(data)), 10, 64)
	return v, err == nil
}

func decodeBinaryUint64(oid uint32, format int16, data []byte) (uint64, bool) {
	if format == 1 {
		switch oid {
		case pgOIDInt8:
			if len(data) >= 8 {
				return binary.BigEndian.Uint64(data), true
			}
		case pgOIDInt4:
			if len(data) >= 4 {
				return uint64(binary.BigEndian.Uint32(data)), true
			}
		case pgOIDInt2:
			if len(data) >= 2 {
				return uint64(binary.BigEndian.Uint16(data)), true
			}
		case pgOIDBool:
			if len(data) >= 1 {
				if data[0] != 0 {
					return 1, true
				}
				return 0, true
			}
		case pgOIDFloat4:
			if len(data) >= 4 {
				return uint64(math.Float32frombits(binary.BigEndian.Uint32(data))), true
			}
		case pgOIDFloat8:
			if len(data) >= 8 {
				return uint64(math.Float64frombits(binary.BigEndian.Uint64(data))), true
			}
		}
		if oid == 0 {
			if len(data) == 8 {
				return binary.BigEndian.Uint64(data), true
			}
			if len(data) == 4 {
				return uint64(binary.BigEndian.Uint32(data)), true
			}
			if len(data) == 2 {
				return uint64(binary.BigEndian.Uint16(data)), true
			}
		}
	}
	v, err := strconv.ParseUint(unsafe.String(unsafe.SliceData(data), len(data)), 10, 64)
	return v, err == nil
}

func decodeBinaryFloat64(oid uint32, format int16, data []byte) (float64, bool) {
	if format == 1 {
		switch oid {
		case pgOIDFloat4:
			if len(data) >= 4 {
				return float64(math.Float32frombits(binary.BigEndian.Uint32(data))), true
			}
		case pgOIDFloat8:
			if len(data) >= 8 {
				return math.Float64frombits(binary.BigEndian.Uint64(data)), true
			}
		case pgOIDInt2, pgOIDInt4, pgOIDInt8:
			if iv, ok := decodeBinaryInt64(oid, format, data); ok {
				return float64(iv), true
			}
		}
	}
	v, err := strconv.ParseFloat(unsafe.String(unsafe.SliceData(data), len(data)), 64)
	return v, err == nil
}

func decodeBinaryBool(oid uint32, format int16, data []byte) bool {
	if format == 1 && len(data) >= 1 {
		if oid == pgOIDBool || (oid == 0 && len(data) == 1) {
			return data[0] != 0
		}
		switch oid {
		case pgOIDInt2, pgOIDInt4, pgOIDInt8, pgOIDFloat4, pgOIDFloat8, 0:
			if iv, ok := decodeBinaryInt64(oid, format, data); ok {
				return iv != 0
			}
		}
	}
	if len(data) == 0 {
		return false
	}
	return data[0] == 't' || data[0] == 'T' || data[0] == '1'
}

func decodeBinaryString(oid uint32, format int16, data []byte) string {
	if format == 1 {
		switch oid {
		case pgOIDJSONB:
			if len(data) >= 1 && data[0] == 1 {
				return string(data[1:])
			}
		case pgOIDUUID:
			if len(data) == 16 {
				var buf [36]byte
				hex.Encode(buf[0:8], data[0:4])
				buf[8] = '-'
				hex.Encode(buf[9:13], data[4:6])
				buf[13] = '-'
				hex.Encode(buf[14:18], data[6:8])
				buf[18] = '-'
				hex.Encode(buf[19:23], data[8:10])
				buf[23] = '-'
				hex.Encode(buf[24:36], data[10:16])
				return string(buf[:])
			}
		case pgOIDInt2, pgOIDInt4, pgOIDInt8:
			if iv, ok := decodeBinaryInt64(oid, format, data); ok {
				return strconv.FormatInt(iv, 10)
			}
		case pgOIDFloat4, pgOIDFloat8:
			if fv, ok := decodeBinaryFloat64(oid, format, data); ok {
				return strconv.FormatFloat(fv, 'f', -1, 64)
			}
		case pgOIDBool:
			if decodeBinaryBool(oid, format, data) {
				return "true"
			}
			return "false"
		case pgOIDTimestamp, pgOIDTimestamptz:
			if t, ok := decodeBinaryTime(oid, format, data); ok {
				return t.Format(time.RFC3339Nano)
			}
		case pgOIDDate:
			if t, ok := decodeBinaryTime(oid, format, data); ok {
				return t.Format("2006-01-02")
			}
		}
	}
	return string(data)
}

func decodeBinaryAny(oid uint32, format int16, data []byte, isNull bool) any {
	if isNull || data == nil {
		return nil
	}
	if format == 1 {
		switch oid {
		case pgOIDBool:
			return decodeBinaryBool(oid, format, data)
		case pgOIDInt2, pgOIDInt4, pgOIDInt8:
			if iv, ok := decodeBinaryInt64(oid, format, data); ok {
				return iv
			}
		case pgOIDFloat4, pgOIDFloat8:
			if fv, ok := decodeBinaryFloat64(oid, format, data); ok {
				return fv
			}
		case pgOIDBytea:
			cp := make([]byte, len(data))
			copy(cp, data)
			return cp
		case pgOIDTimestamp, pgOIDTimestamptz:
			if len(data) >= 8 {
				usec := int64(binary.BigEndian.Uint64(data))
				sec := pgEpochUnixSec + usec/1_000_000
				nsec := (usec % 1_000_000) * 1000
				if nsec < 0 {
					sec--
					nsec += 1_000_000_000
				}
				return time.Unix(sec, nsec).UTC()
			}
		case pgOIDDate:
			if len(data) >= 4 {
				days := int64(int32(binary.BigEndian.Uint32(data)))
				return time.Unix(pgEpochUnixSec+days*86400, 0).UTC()
			}
		case pgOIDJSONB, pgOIDUUID, pgOIDText, pgOIDVarchar, pgOIDBpchar, pgOIDName, pgOIDChar, pgOIDJSON:
			return decodeBinaryString(oid, format, data)
		}
	}
	return string(data)
}

func decodeBinaryForFill(oid uint32, format int16, data []byte, isNull bool) any {
	if isNull || data == nil {
		return nil
	}
	if format == 1 && oid == pgOIDBytea {
		return string(data)
	}
	return decodeBinaryAny(oid, format, data, false)
}

// writeBinaryField writes one binary wire column directly to basePtr+spec.offset with zero boxing.
func writeBinaryField(basePtr unsafe.Pointer, spec scanColPlan, oid uint32, format int16, data []byte, isNull bool) error {
	if isNull || spec.kind == scanKindDiscard {
		return nil
	}
	dst := unsafe.Add(basePtr, spec.offset)
	switch spec.kind {
	case scanKindString:
		*(*string)(dst) = decodeBinaryString(oid, format, data)
	case scanKindInt:
		v, ok := decodeBinaryInt64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into int", oid, format)
		}
		*(*int)(dst) = int(v)
	case scanKindInt8:
		v, ok := decodeBinaryInt64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into int8", oid, format)
		}
		*(*int8)(dst) = int8(v)
	case scanKindInt16:
		v, ok := decodeBinaryInt64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into int16", oid, format)
		}
		*(*int16)(dst) = int16(v)
	case scanKindInt32:
		v, ok := decodeBinaryInt64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into int32", oid, format)
		}
		*(*int32)(dst) = int32(v)
	case scanKindInt64:
		v, ok := decodeBinaryInt64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into int64", oid, format)
		}
		*(*int64)(dst) = v
	case scanKindUint:
		v, ok := decodeBinaryUint64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into uint", oid, format)
		}
		*(*uint)(dst) = uint(v)
	case scanKindUint8:
		v, ok := decodeBinaryUint64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into uint8", oid, format)
		}
		*(*uint8)(dst) = uint8(v)
	case scanKindUint16:
		v, ok := decodeBinaryUint64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into uint16", oid, format)
		}
		*(*uint16)(dst) = uint16(v)
	case scanKindUint32:
		v, ok := decodeBinaryUint64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into uint32", oid, format)
		}
		*(*uint32)(dst) = uint32(v)
	case scanKindUint64:
		v, ok := decodeBinaryUint64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into uint64", oid, format)
		}
		*(*uint64)(dst) = v
	case scanKindFloat32:
		v, ok := decodeBinaryFloat64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into float32", oid, format)
		}
		*(*float32)(dst) = float32(v)
	case scanKindFloat64:
		v, ok := decodeBinaryFloat64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into float64", oid, format)
		}
		*(*float64)(dst) = v
	case scanKindBool:
		*(*bool)(dst) = decodeBinaryBool(oid, format, data)
	case scanKindBytes:
		cp := make([]byte, len(data))
		copy(cp, data)
		*(*[]byte)(dst) = cp
	case scanKindTime:
		t, ok := decodeBinaryTime(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into time.Time", oid, format)
		}
		*(*time.Time)(dst) = t
	case scanKindStringSlice:
		*(*[]string)(dst) = parseStringSliceBytes(data)
	case scanKindPtrString:
		v := decodeBinaryString(oid, format, data)
		*(*(*string))(dst) = &v
	case scanKindPtrInt:
		v, ok := decodeBinaryInt64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into *int", oid, format)
		}
		iv := int(v)
		*(*(*int))(dst) = &iv
	case scanKindPtrInt8:
		v, ok := decodeBinaryInt64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into *int8", oid, format)
		}
		iv := int8(v)
		*(*(*int8))(dst) = &iv
	case scanKindPtrInt16:
		v, ok := decodeBinaryInt64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into *int16", oid, format)
		}
		iv := int16(v)
		*(*(*int16))(dst) = &iv
	case scanKindPtrInt32:
		v, ok := decodeBinaryInt64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into *int32", oid, format)
		}
		iv := int32(v)
		*(*(*int32))(dst) = &iv
	case scanKindPtrInt64:
		v, ok := decodeBinaryInt64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into *int64", oid, format)
		}
		*(*(*int64))(dst) = &v
	case scanKindPtrUint:
		v, ok := decodeBinaryUint64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into *uint", oid, format)
		}
		uv := uint(v)
		*(*(*uint))(dst) = &uv
	case scanKindPtrUint8:
		v, ok := decodeBinaryUint64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into *uint8", oid, format)
		}
		uv := uint8(v)
		*(*(*uint8))(dst) = &uv
	case scanKindPtrUint16:
		v, ok := decodeBinaryUint64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into *uint16", oid, format)
		}
		uv := uint16(v)
		*(*(*uint16))(dst) = &uv
	case scanKindPtrUint32:
		v, ok := decodeBinaryUint64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into *uint32", oid, format)
		}
		uv := uint32(v)
		*(*(*uint32))(dst) = &uv
	case scanKindPtrUint64:
		v, ok := decodeBinaryUint64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into *uint64", oid, format)
		}
		*(*(*uint64))(dst) = &v
	case scanKindPtrFloat32:
		v, ok := decodeBinaryFloat64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into *float32", oid, format)
		}
		fv := float32(v)
		*(*(*float32))(dst) = &fv
	case scanKindPtrFloat64:
		v, ok := decodeBinaryFloat64(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into *float64", oid, format)
		}
		*(*(*float64))(dst) = &v
	case scanKindPtrBool:
		bv := decodeBinaryBool(oid, format, data)
		*(*(*bool))(dst) = &bv
	case scanKindPtrTime:
		t, ok := decodeBinaryTime(oid, format, data)
		if !ok {
			return fmt.Errorf("korm: cannot decode binary column (oid=%d fmt=%d) into *time.Time", oid, format)
		}
		*(*(*time.Time))(dst) = &t
	default:
		return fmt.Errorf("korm: unsupported binary scan kind %d", spec.kind)
	}
	return nil
}

func decodeBinaryTime(oid uint32, format int16, data []byte) (time.Time, bool) {
	if len(data) == 0 {
		return time.Time{}, false
	}
	if format == 1 {
		switch oid {
		case pgOIDTimestamp, pgOIDTimestamptz:
			if len(data) >= 8 {
				usec := int64(binary.BigEndian.Uint64(data))
				sec := pgEpochUnixSec + usec/1_000_000
				nsec := (usec % 1_000_000) * 1000
				if nsec < 0 {
					sec--
					nsec += 1_000_000_000
				}
				return time.Unix(sec, nsec).UTC(), true
			}
		case pgOIDDate:
			if len(data) >= 4 {
				days := int64(int32(binary.BigEndian.Uint32(data)))
				return time.Unix(pgEpochUnixSec+days*86400, 0).UTC(), true
			}
		case pgOIDInt8, pgOIDInt4:
			if iv, ok := decodeBinaryInt64(oid, format, data); ok {
				return time.Unix(iv, 0).UTC(), true
			}
		}
	}
	return parseFlexTime(unsafe.String(unsafe.SliceData(data), len(data)))
}

var flexTimeLayouts = [...]string{
	time.RFC3339Nano,
	time.RFC3339,
	"2006-01-02 15:04:05.999999999-07:00",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02 15:04:05-07:00",
	"2006-01-02 15:04:05",
	"2006-01-02",
}

func parseFlexTime(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, false
	}
	for _, layout := range flexTimeLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t, true
		}
	}
	if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
		return time.Unix(iv, 0).UTC(), true
	}
	return time.Time{}, false
}

func writeBinaryScalar[T any](out *T, oid uint32, format int16, data []byte, isNull bool) bool {
	if isNull {
		return true
	}
	switch dst := any(out).(type) {
	case *int:
		if v, ok := decodeBinaryInt64(oid, format, data); ok {
			*dst = int(v)
			return true
		}
	case *int64:
		if v, ok := decodeBinaryInt64(oid, format, data); ok {
			*dst = v
			return true
		}
	case *int32:
		if v, ok := decodeBinaryInt64(oid, format, data); ok {
			*dst = int32(v)
			return true
		}
	case *uint:
		if v, ok := decodeBinaryUint64(oid, format, data); ok {
			*dst = uint(v)
			return true
		}
	case *uint64:
		if v, ok := decodeBinaryUint64(oid, format, data); ok {
			*dst = v
			return true
		}
	case *float64:
		if v, ok := decodeBinaryFloat64(oid, format, data); ok {
			*dst = v
			return true
		}
	case *float32:
		if v, ok := decodeBinaryFloat64(oid, format, data); ok {
			*dst = float32(v)
			return true
		}
	case *bool:
		*dst = decodeBinaryBool(oid, format, data)
		return true
	case *string:
		*dst = decodeBinaryString(oid, format, data)
		return true
	}
	return false
}

func isDirectScalarType(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Int, reflect.Int64, reflect.Int32, reflect.Uint, reflect.Uint64,
		reflect.Float64, reflect.Float32, reflect.Bool, reflect.String:
		return true
	}
	return false
}

var hasScannerStructCache sync.Map // map[reflect.Type]bool

// hasScannerField reports whether struct t has any exported mapped field implementing sql.Scanner
// (other than time.Time), which requires database/sql's rows.Scan rather than kstrct.Fill.
func hasScannerField(t reflect.Type) bool {
	if v, ok := hasScannerStructCache.Load(t); ok {
		return v.(bool)
	}
	found := false
	for i := range t.NumField() {
		f := t.Field(i)
		if !f.IsExported() || f.Tag.Get("korm") == "-" {
			continue
		}
		ft := f.Type
		if ft == timeStructType {
			continue
		}
		if reflect.PointerTo(ft).Implements(sqlScannerType) || ft.Implements(sqlScannerType) {
			found = true
			break
		}
	}
	hasScannerStructCache.Store(t, found)
	return found
}

// directBinaryFallbackReason inspects struct baseType and its DB columns and returns
// a human-readable reason if the model cannot use the zero-reflection direct binary fast path,
// or "" if it is fully eligible.
func directBinaryFallbackReason(baseType reflect.Type, columns []string) string {
	if baseType.Kind() != reflect.Struct {
		return "type is not a struct"
	}
	numFields := baseType.NumField()
	fieldByName := make(map[string]reflect.StructField, numFields*2)
	for i := range numFields {
		f := baseType.Field(i)
		if !f.IsExported() || f.Tag.Get("korm") == "-" {
			continue
		}
		ft := f.Type
		if ft != timeStructType && (reflect.PointerTo(ft).Implements(sqlScannerType) || ft.Implements(sqlScannerType)) {
			return fmt.Sprintf("field %s (%s) implements sql.Scanner (falls back to database/sql)", f.Name, ft.String())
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
	for _, col := range columns {
		f, ok := fieldByName[col]
		if !ok {
			continue
		}
		kind, supported := classifyFieldType(f.Type)
		if !supported || kind == scanKindScanner {
			return fmt.Sprintf("field %s (%s) is not a direct binary type (falls back to kstrct.Fill)", f.Name, f.Type.String())
		}
	}
	return ""
}

// queryBinaryOne executes a direct binary wire query for a single flat struct or scalar T.
func queryBinaryOne[T any](ctx context.Context, db *DatabaseEntity, query string, args []any) (T, bool, error) {
	var zero T
	if db == nil || db.binPool == nil {
		return zero, false, nil
	}
	tType := reflect.TypeFor[T]()
	isScalar := isDirectScalarType(tType)
	isPtr := tType.Kind() == reflect.Pointer
	baseType := tType
	if isPtr {
		baseType = tType.Elem()
	}
	isFlatStruct := baseType.Kind() == reflect.Struct && baseType != reflect.TypeFor[time.Time]()
	if !isScalar && !isFlatStruct {
		return zero, false, nil
	}
	if isFlatStruct && hasScannerField(baseType) {
		return zero, false, nil
	}

	args, err := normalizeDirectArgs(args)
	if err != nil {
		return zero, true, err
	}
	start, active := directBefore(ctx, query, args)
	raw, err := db.binPool.QueryDirect(ctx, query, args...)
	if err != nil {
		return zero, true, err
	}
	br, ok := raw.(binaryRows)
	if !ok {
		return zero, false, nil
	}
	defer func() {
		_ = br.Close()
		directAfter(ctx, db.Name, query, args, start, active, false)
	}()

	nCols := br.ColumnCount()
	if isScalar {
		if !br.Next() {
			if err := br.Err(); err != nil {
				return zero, true, err
			}
			return zero, true, ErrNoData
		}
		if nCols < 1 {
			return zero, true, ErrNoData
		}
		_, oid, fmtCode := br.ColumnInfo(0)
		data, isNull := br.RawColumn(0)
		var out T
		if !writeBinaryScalar(&out, oid, fmtCode, data, isNull) {
			return zero, false, nil
		}
		return out, true, br.Err()
	}

	// Struct: reuse cached structScanPlan (stack-allocated colNames for <= 32 cols).
	var colNamesBuf [32]string
	var colNames []string
	if nCols <= len(colNamesBuf) {
		colNames = colNamesBuf[:nCols]
	} else {
		colNames = make([]string, nCols)
	}
	var colOIDsBuf [32]uint32
	var colFmtsBuf [32]int16
	var colOIDs []uint32
	var colFmts []int16
	if nCols <= len(colOIDsBuf) {
		colOIDs = colOIDsBuf[:nCols]
		colFmts = colFmtsBuf[:nCols]
	} else {
		colOIDs = make([]uint32, nCols)
		colFmts = make([]int16, nCols)
	}
	for i := range nCols {
		colNames[i], colOIDs[i], colFmts[i] = br.ColumnInfo(i)
	}

	plan := getStructScanPlan(baseType, colNames)
	if !plan.canDirect || plan.hasScanner {
		res, err := fillFromBinaryRows[T](br, colNames, colOIDs, colFmts, isPtr, baseType, true, false)
		if err != nil {
			return zero, true, err
		}
		if len(res) == 0 {
			return zero, true, ErrNoData
		}
		return res[0], true, nil
	}

	if !br.Next() {
		if err := br.Err(); err != nil {
			return zero, true, err
		}
		return zero, true, ErrNoData
	}

	var out T
	var basePtr unsafe.Pointer
	if !isPtr {
		basePtr = unsafe.Pointer(&out)
	} else {
		elemVal := reflect.New(baseType)
		basePtr = elemVal.UnsafePointer()
		out = elemVal.Interface().(T)
	}
	for i := range nCols {
		data, isNull := br.RawColumn(i)
		if !isNull && colOIDs[i] == 0 {
			_, colOIDs[i], colFmts[i] = br.ColumnInfo(i)
		}
		if err := writeBinaryField(basePtr, plan.cols[i], colOIDs[i], colFmts[i], data, isNull); err != nil {
			return zero, true, err
		}
	}
	return out, true, br.Err()
}

// queryBinarySlice executes a direct binary wire query returning []T for flat structs, nested/rich structs, or scalars.
func queryBinarySlice[T any](ctx context.Context, db *DatabaseEntity, query string, args []any, single bool, nested bool) ([]T, bool, error) {
	if db == nil || db.binPool == nil {
		return nil, false, nil
	}
	tType := reflect.TypeFor[T]()
	isScalar := isDirectScalarType(tType)
	isPtr := tType.Kind() == reflect.Pointer
	baseType := tType
	if isPtr {
		baseType = tType.Elem()
	}
	isFlatStruct := baseType.Kind() == reflect.Struct && baseType != reflect.TypeFor[time.Time]()
	if !isScalar && !isFlatStruct {
		return nil, false, nil
	}
	if isScalar && nested {
		return nil, false, nil
	}
	if isFlatStruct && hasScannerField(baseType) {
		return nil, false, nil
	}

	args, err := normalizeDirectArgs(args)
	if err != nil {
		return nil, true, err
	}
	start, active := directBefore(ctx, query, args)
	raw, err := db.binPool.QueryDirect(ctx, query, args...)
	if err != nil {
		return nil, true, err
	}
	br, ok := raw.(binaryRows)
	if !ok {
		return nil, false, nil
	}
	defer func() {
		_ = br.Close()
		directAfter(ctx, db.Name, query, args, start, active, false)
	}()

	nCols := br.ColumnCount()
	if isScalar {
		initCap := 8
		if single {
			initCap = 1
		}
		res := make([]T, 0, initCap)
		if nCols < 1 {
			return res, true, br.Err()
		}
		_, oid, fmtCode := br.ColumnInfo(0)
		for br.Next() {
			data, isNull := br.RawColumn(0)
			if !isNull && oid == 0 {
				_, oid, fmtCode = br.ColumnInfo(0)
			}
			var v T
			if !writeBinaryScalar(&v, oid, fmtCode, data, isNull) {
				return nil, false, nil
			}
			res = append(res, v)
			if single {
				break
			}
		}
		return res, true, br.Err()
	}

	var colNamesBuf [32]string
	var colOIDsBuf [32]uint32
	var colFmtsBuf [32]int16
	var colNames []string
	var colOIDs []uint32
	var colFmts []int16
	if nCols <= len(colNamesBuf) {
		colNames = colNamesBuf[:nCols]
		colOIDs = colOIDsBuf[:nCols]
		colFmts = colFmtsBuf[:nCols]
	} else {
		colNames = make([]string, nCols)
		colOIDs = make([]uint32, nCols)
		colFmts = make([]int16, nCols)
	}
	for i := range nCols {
		colNames[i], colOIDs[i], colFmts[i] = br.ColumnInfo(i)
	}

	if nested {
		nplan := getNestedScanPlan(baseType, colNames)
		if nplan.canDirect {
			res, err := scanNestedBinaryDirect[T](br, nplan, colOIDs, colFmts, isPtr, baseType, single)
			return res, true, err
		}
		res, err := fillFromBinaryRows[T](br, colNames, colOIDs, colFmts, isPtr, baseType, single, true)
		return res, true, err
	}

	plan := getStructScanPlan(baseType, colNames)
	if !plan.canDirect || plan.hasScanner {
		res, err := fillFromBinaryRows[T](br, colNames, colOIDs, colFmts, isPtr, baseType, single, false)
		return res, true, err
	}

	initCap := 16
	if single {
		initCap = 1
	}
	res := make([]T, 0, initCap)
	for br.Next() {
		if !isPtr {
			var elem T
			basePtr := unsafe.Pointer(&elem)
			for i := range nCols {
				data, isNull := br.RawColumn(i)
				if !isNull && colOIDs[i] == 0 {
					_, colOIDs[i], colFmts[i] = br.ColumnInfo(i)
				}
				if err := writeBinaryField(basePtr, plan.cols[i], colOIDs[i], colFmts[i], data, isNull); err != nil {
					return nil, true, err
				}
			}
			res = append(res, elem)
		} else {
			elemVal := reflect.New(baseType)
			basePtr := elemVal.UnsafePointer()
			for i := range nCols {
				data, isNull := br.RawColumn(i)
				if !isNull && colOIDs[i] == 0 {
					_, colOIDs[i], colFmts[i] = br.ColumnInfo(i)
				}
				if err := writeBinaryField(basePtr, plan.cols[i], colOIDs[i], colFmts[i], data, isNull); err != nil {
					return nil, true, err
				}
			}
			res = append(res, elemVal.Interface().(T))
		}
		if single {
			break
		}
	}
	return res, true, br.Err()
}

// --- Precompiled zero-reflection nested scan plan (0 kstrct.Fill, 0 map[string]any, 0 KV boxing) ---

type nestedGroupKind uint8

const (
	nestedGroupSlice     nestedGroupKind = iota + 1 // []Child
	nestedGroupPtrSlice                             // []*Child
	nestedGroupStruct                               // Child
	nestedGroupPtrStruct                            // *Child
)

type nestedGroupPlan struct {
	parentOffset uintptr
	kind         nestedGroupKind
	sliceType    reflect.Type
	elemType     reflect.Type
	elemSize     uintptr
	childPlan    *structScanPlan
	srcColIdx    []int
}

type compiledNestedPlan struct {
	columns     []string
	canDirect   bool
	parentCols  []int
	parentSpecs []scanColPlan
	groups      []nestedGroupPlan
}

type typeNestedPlans struct {
	mu    sync.RWMutex
	plans []*compiledNestedPlan
}

var nestedPlanCache sync.Map // map[reflect.Type]*typeNestedPlans

func getNestedScanPlan(baseType reflect.Type, columns []string) *compiledNestedPlan {
	var tp *typeNestedPlans
	if v, ok := nestedPlanCache.Load(baseType); ok {
		tp = v.(*typeNestedPlans)
	} else {
		fresh := &typeNestedPlans{}
		actual, _ := nestedPlanCache.LoadOrStore(baseType, fresh)
		tp = actual.(*typeNestedPlans)
	}
	tp.mu.RLock()
	for _, p := range tp.plans {
		if len(p.columns) == len(columns) {
			match := true
			for i := range columns {
				if p.columns[i] != columns[i] {
					match = false
					break
				}
			}
			if match {
				tp.mu.RUnlock()
				return p
			}
		}
	}
	tp.mu.RUnlock()

	plan := buildNestedScanPlan(baseType, columns)
	tp.mu.Lock()
	for _, p := range tp.plans {
		if len(p.columns) == len(columns) {
			match := true
			for i := range columns {
				if p.columns[i] != columns[i] {
					match = false
					break
				}
			}
			if match {
				tp.mu.Unlock()
				return p
			}
		}
	}
	tp.plans = append(tp.plans, plan)
	tp.mu.Unlock()
	return plan
}

func buildNestedScanPlan(baseType reflect.Type, columns []string) *compiledNestedPlan {
	colsCopy := make([]string, len(columns))
	copy(colsCopy, columns)
	plan := &compiledNestedPlan{columns: colsCopy}
	if len(columns) == 0 {
		return plan
	}

	numFields := baseType.NumField()
	fieldByName := make(map[string]reflect.StructField, numFields*2)
	for i := range numFields {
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

	type groupBuilder struct {
		prefix    string
		field     reflect.StructField
		kind      nestedGroupKind
		elemType  reflect.Type
		childCols []string
		srcIdx    []int
	}
	var groups []*groupBuilder
	groupIdx := make(map[string]int, 4)

	for i, col := range columns {
		prefix, childCol, hasDot := strings.Cut(col, ".")
		if !hasDot {
			f, ok := fieldByName[col]
			if !ok {
				continue
			}
			kind, supported := classifyFieldType(f.Type)
			if !supported || kind == scanKindScanner {
				return plan // canDirect remains false -> fallback to kstrct.Fill
			}
			plan.parentCols = append(plan.parentCols, i)
			plan.parentSpecs = append(plan.parentSpecs, scanColPlan{offset: f.Offset, kind: kind})
			continue
		}

		// 3+ level deep nesting falls back to kstrct.Fill
		if strings.ContainsRune(childCol, '.') {
			return plan
		}
		f, ok := fieldByName[prefix]
		if !ok {
			continue
		}
		gi, exists := groupIdx[prefix]
		if !exists {
			var gkind nestedGroupKind
			var elemType reflect.Type
			ft := f.Type
			switch ft.Kind() {
			case reflect.Slice:
				et := ft.Elem()
				if et.Kind() == reflect.Struct && et != timeStructType {
					gkind = nestedGroupSlice
					elemType = et
				} else if et.Kind() == reflect.Pointer && et.Elem().Kind() == reflect.Struct && et.Elem() != timeStructType {
					gkind = nestedGroupPtrSlice
					elemType = et.Elem()
				} else {
					return plan
				}
			case reflect.Struct:
				if ft == timeStructType {
					return plan
				}
				gkind = nestedGroupStruct
				elemType = ft
			case reflect.Pointer:
				et := ft.Elem()
				if et.Kind() == reflect.Struct && et != timeStructType {
					gkind = nestedGroupPtrStruct
					elemType = et
				} else {
					return plan
				}
			default:
				return plan
			}
			gi = len(groups)
			groupIdx[prefix] = gi
			groups = append(groups, &groupBuilder{
				prefix:   prefix,
				field:    f,
				kind:     gkind,
				elemType: elemType,
			})
		}
		gb := groups[gi]
		gb.childCols = append(gb.childCols, childCol)
		gb.srcIdx = append(gb.srcIdx, i)
	}

	plan.groups = make([]nestedGroupPlan, len(groups))
	for i, gb := range groups {
		cplan := getStructScanPlan(gb.elemType, gb.childCols)
		if !cplan.canDirect || cplan.hasScanner {
			return plan
		}
		plan.groups[i] = nestedGroupPlan{
			parentOffset: gb.field.Offset,
			kind:         gb.kind,
			sliceType:    gb.field.Type,
			elemType:     gb.elemType,
			elemSize:     gb.elemType.Size(),
			childPlan:    cplan,
			srcColIdx:    gb.srcIdx,
		}
	}

	plan.canDirect = true
	return plan
}

func scanNestedBinaryDirect[T any](br binaryRows, plan *compiledNestedPlan, colOIDs []uint32, colFmts []int16, isPtr bool, baseType reflect.Type, single bool) ([]T, error) {
	initCap := 16
	if single {
		initCap = 1
	}
	res := make([]T, 0, initCap)
	var zero T

	var (
		hasFirst  bool
		isIntKey  bool
		lastInt   int64
		seenInts  map[int64]struct{}
		lastStr   string
		seenStrs  map[string]struct{}
		index     int
	)

	for br.Next() {
		d0, isNull0 := br.RawColumn(0)
		if !isNull0 && colOIDs[0] == 0 {
			_, colOIDs[0], colFmts[0] = br.ColumnInfo(0)
		}

		var isNewParent bool
		if !hasFirst {
			hasFirst = true
			isNewParent = true
			if !isNull0 && colFmts[0] == 1 && (colOIDs[0] == pgOIDInt8 || colOIDs[0] == pgOIDInt4 || colOIDs[0] == pgOIDInt2) {
				isIntKey = true
				lastInt, _ = decodeBinaryInt64(colOIDs[0], colFmts[0], d0)
				seenInts = make(map[int64]struct{}, initCap)
				seenInts[lastInt] = struct{}{}
			} else {
				lastStr = string(d0)
				seenStrs = make(map[string]struct{}, initCap)
				seenStrs[lastStr] = struct{}{}
			}
		} else if isIntKey {
			kv, _ := decodeBinaryInt64(colOIDs[0], colFmts[0], d0)
			if kv != lastInt {
				if _, seen := seenInts[kv]; !seen {
					if single {
						break
					}
					isNewParent = true
					lastInt = kv
					seenInts[kv] = struct{}{}
					index++
				}
			}
		} else {
			ks := unsafe.String(unsafe.SliceData(d0), len(d0))
			if ks != lastStr {
				if _, seen := seenStrs[ks]; !seen {
					if single {
						break
					}
					isNewParent = true
					owned := string(d0)
					lastStr = owned
					seenStrs[owned] = struct{}{}
					index++
				}
			}
		}

		var parentPtr unsafe.Pointer
		if isNewParent {
			if !isPtr {
				res = append(res, zero)
				parentPtr = unsafe.Pointer(&res[index])
			} else {
				ev := reflect.New(baseType)
				parentPtr = ev.UnsafePointer()
				res = append(res, ev.Interface().(T))
			}
			for k, ci := range plan.parentCols {
				data, isNull := br.RawColumn(ci)
				if !isNull && colOIDs[ci] == 0 {
					_, colOIDs[ci], colFmts[ci] = br.ColumnInfo(ci)
				}
				if err := writeBinaryField(parentPtr, plan.parentSpecs[k], colOIDs[ci], colFmts[ci], data, isNull); err != nil {
					return nil, err
				}
			}
		} else {
			if !isPtr {
				parentPtr = unsafe.Pointer(&res[index])
			} else {
				parentPtr = reflect.ValueOf(res[index]).UnsafePointer()
			}
		}

		// Hydrate each nested child group directly into parent memory (0 KV, 0 map, 0 kstrct.Fill).
		for gi := range plan.groups {
			g := &plan.groups[gi]
			allNull := true
			for _, ci := range g.srcColIdx {
				if _, isNull := br.RawColumn(ci); !isNull {
					allNull = false
					break
				}
			}
			if allNull {
				continue
			}

			var childPtr unsafe.Pointer
			switch g.kind {
			case nestedGroupSlice:
				sv := reflect.NewAt(g.sliceType, unsafe.Add(parentPtr, g.parentOffset)).Elem()
				n := sv.Len()
				if n == sv.Cap() {
					newCap := max(4, n*2)
					ns := reflect.MakeSlice(g.sliceType, n+1, newCap)
					if n > 0 {
						reflect.Copy(ns, sv)
					}
					sv.Set(ns)
				} else {
					sv.SetLen(n + 1)
				}
				childPtr = unsafe.Add(sv.UnsafePointer(), uintptr(n)*g.elemSize)
			case nestedGroupPtrSlice:
				sv := reflect.NewAt(g.sliceType, unsafe.Add(parentPtr, g.parentOffset)).Elem()
				n := sv.Len()
				if n == sv.Cap() {
					newCap := max(4, n*2)
					ns := reflect.MakeSlice(g.sliceType, n+1, newCap)
					if n > 0 {
						reflect.Copy(ns, sv)
					}
					sv.Set(ns)
				} else {
					sv.SetLen(n + 1)
				}
				ev := reflect.New(g.elemType)
				sv.Index(n).Set(ev)
				childPtr = ev.UnsafePointer()
			case nestedGroupStruct:
				childPtr = unsafe.Add(parentPtr, g.parentOffset)
			case nestedGroupPtrStruct:
				slot := unsafe.Add(parentPtr, g.parentOffset)
				if *(*unsafe.Pointer)(slot) == nil {
					ev := reflect.New(g.elemType)
					*(*unsafe.Pointer)(slot) = ev.UnsafePointer()
				}
				childPtr = *(*unsafe.Pointer)(slot)
			}

			for j, ci := range g.srcColIdx {
				data, isNull := br.RawColumn(ci)
				if !isNull && colOIDs[ci] == 0 {
					_, colOIDs[ci], colFmts[ci] = br.ColumnInfo(ci)
				}
				if err := writeBinaryField(childPtr, g.childPlan.cols[j], colOIDs[ci], colFmts[ci], data, isNull); err != nil {
					return nil, err
				}
			}
		}
	}
	return res, br.Err()
}

// fillFromBinaryRows hydrates an already-open binaryRows cursor into []T via kstrct.Fill
// (used only when a query has 3+ level nesting or custom non-primitive types, with 0 re-execution).
func fillFromBinaryRows[T any](br binaryRows, colNames []string, colOIDs []uint32, colFmts []int16, isPtr bool, baseType reflect.Type, single bool, nested bool) ([]T, error) {
	nCols := len(colNames)
	var kvBuf [32]kstrct.KV
	var kv []kstrct.KV
	if nCols <= len(kvBuf) {
		kv = kvBuf[:nCols]
	} else {
		kv = make([]kstrct.KV, nCols)
	}
	for i := range nCols {
		kv[i].Key = colNames[i]
	}

	initCap := 16
	if single {
		initCap = 1
	}
	res := make([]T, 0, initCap)
	var zero T

	if !nested {
		var temp T
		for br.Next() {
			for i := range nCols {
				data, isNull := br.RawColumn(i)
				if !isNull && colOIDs[i] == 0 {
					_, colOIDs[i], colFmts[i] = br.ColumnInfo(i)
				}
				kv[i].Value = decodeBinaryForFill(colOIDs[i], colFmts[i], data, isNull)
			}
			if isPtr {
				newElem := reflect.New(baseType).Interface().(T)
				if err := kstrct.Fill(newElem, kv); err != nil {
					return nil, err
				}
				res = append(res, newElem)
			} else {
				temp = zero
				if err := kstrct.Fill(&temp, kv); err != nil {
					return nil, err
				}
				res = append(res, temp)
			}
			if single {
				break
			}
		}
		return res, br.Err()
	}

	var dotColsBuf [32]int
	dotCols := dotColsBuf[:0]
	for i := range nCols {
		if strings.ContainsRune(colNames[i], '.') {
			dotCols = append(dotCols, i)
		}
	}
	var dotKVBuf [32]kstrct.KV
	var dotKV []kstrct.KV
	if len(dotCols) <= len(dotKVBuf) {
		dotKV = dotKVBuf[:len(dotCols)]
	} else {
		dotKV = make([]kstrct.KV, len(dotCols))
	}
	for j, ci := range dotCols {
		dotKV[j].Key = colNames[ci]
	}

	var (
		hasFirst bool
		lastKey  any
		seenKeys map[any]struct{}
		index    int
	)
	for br.Next() {
		if nCols == 0 {
			continue
		}
		d0, isNull0 := br.RawColumn(0)
		if !isNull0 && colOIDs[0] == 0 {
			_, colOIDs[0], colFmts[0] = br.ColumnInfo(0)
		}
		keyVal := decodeBinaryForFill(colOIDs[0], colFmts[0], d0, isNull0)

		if !hasFirst {
			hasFirst = true
			lastKey = keyVal
			seenKeys = make(map[any]struct{}, 16)
			seenKeys[keyVal] = struct{}{}
			kv[0].Value = keyVal
			for i := 1; i < nCols; i++ {
				data, isNull := br.RawColumn(i)
				if !isNull && colOIDs[i] == 0 {
					_, colOIDs[i], colFmts[i] = br.ColumnInfo(i)
				}
				kv[i].Value = decodeBinaryForFill(colOIDs[i], colFmts[i], data, isNull)
			}
			if isPtr {
				newElem := reflect.New(baseType).Interface().(T)
				res = append(res, newElem)
				if err := kstrct.Fill(res[0], kv, true); err != nil {
					return nil, err
				}
			} else {
				res = append(res, zero)
				if err := kstrct.Fill(&res[0], kv, true); err != nil {
					return nil, err
				}
			}
			continue
		}

		found := keyVal == lastKey
		if !found {
			_, found = seenKeys[keyVal]
		}
		if !found {
			if single {
				break
			}
			lastKey = keyVal
			seenKeys[keyVal] = struct{}{}
			index++
			kv[0].Value = keyVal
			for i := 1; i < nCols; i++ {
				data, isNull := br.RawColumn(i)
				if !isNull && colOIDs[i] == 0 {
					_, colOIDs[i], colFmts[i] = br.ColumnInfo(i)
				}
				kv[i].Value = decodeBinaryForFill(colOIDs[i], colFmts[i], data, isNull)
			}
			if isPtr {
				newElem := reflect.New(baseType).Interface().(T)
				res = append(res, newElem)
				if err := kstrct.Fill(res[index], kv, true); err != nil {
					return nil, err
				}
			} else {
				res = append(res, zero)
				if err := kstrct.Fill(&res[index], kv, true); err != nil {
					return nil, err
				}
			}
		} else if len(dotCols) > 0 {
			for j, ci := range dotCols {
				data, isNull := br.RawColumn(ci)
				if !isNull && colOIDs[ci] == 0 {
					_, colOIDs[ci], colFmts[ci] = br.ColumnInfo(ci)
				}
				dotKV[j].Value = decodeBinaryForFill(colOIDs[ci], colFmts[ci], data, isNull)
			}
			if isPtr {
				if err := kstrct.Fill(res[index], dotKV, true); err != nil {
					return nil, err
				}
			} else {
				if err := kstrct.Fill(&res[index], dotKV, true); err != nil {
					return nil, err
				}
			}
		}
	}
	return res, br.Err()
}

// queryBinaryMaps executes a direct binary wire query directly into []map[string]any for BuilderM.
func queryBinaryMaps(ctx context.Context, db *DatabaseEntity, query, selected string, args []any) ([]map[string]any, bool, error) {
	if db == nil || db.binPool == nil {
		return nil, false, nil
	}
	args, err := normalizeDirectArgs(args)
	if err != nil {
		return nil, true, err
	}
	start, active := directBefore(ctx, query, args)
	raw, err := db.binPool.QueryDirect(ctx, query, args...)
	if err != nil {
		return nil, true, err
	}
	br, ok := raw.(binaryRows)
	if !ok {
		return nil, false, nil
	}
	defer func() {
		_ = br.Close()
		directAfter(ctx, db.Name, query, args, start, active, false)
	}()

	nCols := br.ColumnCount()
	var colNames []string
	if selected != "" && selected != "*" {
		colNames = strings.Split(selected, ",")
	}
	if len(colNames) != nCols {
		colNames = make([]string, nCols)
		for i := range nCols {
			colNames[i], _, _ = br.ColumnInfo(i)
		}
	}
	colOIDs := make([]uint32, nCols)
	colFmts := make([]int16, nCols)
	for i := range nCols {
		_, colOIDs[i], colFmts[i] = br.ColumnInfo(i)
	}

	listMap := make([]map[string]any, 0, 16)
	for br.Next() {
		m := make(map[string]any, nCols)
		for i := range nCols {
			data, isNull := br.RawColumn(i)
			if !isNull && colOIDs[i] == 0 {
				_, colOIDs[i], colFmts[i] = br.ColumnInfo(i)
			}
			name := colNames[i]
			m[name] = decodeBinaryAny(colOIDs[i], colFmts[i], data, isNull)
		}
		listMap = append(listMap, m)
	}
	if err := br.Err(); err != nil {
		return nil, true, err
	}
	if len(listMap) == 0 {
		return nil, true, ErrNoData
	}
	return listMap, true, nil
}
