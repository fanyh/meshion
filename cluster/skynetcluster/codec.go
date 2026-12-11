// Skynet payload codec，对齐 lua-seri.c：type 字节 = type(低3位)|cookie(高5位)，
// 整数按值域选最窄编码，小端。
package skynetcluster

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

const (
	typeNil      = 0
	typeBoolean  = 1
	typeNumber   = 2
	typeUserdata = 3
	typeShortStr = 4
	typeLongStr  = 5
	typeTable    = 6
	maxCookie    = 32 // cookie 是 5 位，最大 31；array_size >=31 用 31 + 后跟 integer
)

// number 子类型（cookie 值）
const (
	numZero  = 0
	numByte  = 1
	numWord  = 2
	numDword = 4
	numQword = 6
	numReal  = 8
)

func combineType(t, cookie int) byte { return byte(t | (cookie << 3)) }

// Table 表示 lua table 的 array+hash 混合（Go 无原生混合容器）。
// 纯 array 解为 []any；纯 hash 按 key 类型解为 map[string]any/map[any]any；混合解为 Table。
type Table struct {
	Array []any
	Hash  map[any]any
}

func packSkynet(values ...any) ([]byte, error) {
	return appendSkynet(nil, values...)
}

func appendSkynet(dst []byte, values ...any) ([]byte, error) {
	w := &writer{buf: dst}
	for _, v := range values {
		if err := packOne(w, v, 0); err != nil {
			return nil, err
		}
	}
	return w.buf, nil
}

func unpackSkynet(b []byte) ([]any, error) {
	r := &reader{buf: b}
	var out []any
	for r.remaining() > 0 {
		v, err := unpackOne(r, 0)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

type writer struct{ buf []byte }

func (w *writer) write(p []byte)   { w.buf = append(w.buf, p...) }
func (w *writer) writeByte(b byte) { w.buf = append(w.buf, b) }
func (w *writer) writeU16(v uint16) {
	w.buf = binary.LittleEndian.AppendUint16(w.buf, v)
}
func (w *writer) writeU32(v uint32) {
	w.buf = binary.LittleEndian.AppendUint32(w.buf, v)
}
func (w *writer) writeI32(v int32) { w.writeU32(uint32(v)) }
func (w *writer) writeI64(v int64) { w.writeU64(uint64(v)) }
func (w *writer) writeU64(v uint64) {
	w.buf = binary.LittleEndian.AppendUint64(w.buf, v)
}
func (w *writer) writeF64(v float64) { w.writeU64(math.Float64bits(v)) }

type reader struct {
	buf []byte
	pos int
}

func (r *reader) remaining() int { return len(r.buf) - r.pos }
func (r *reader) read(n int) ([]byte, error) {
	if n < 0 || r.remaining() < n {
		return nil, errors.New("codec: unexpected end of stream")
	}
	p := r.buf[r.pos : r.pos+n]
	r.pos += n
	return p, nil
}
func (r *reader) readByte() (byte, error) {
	p, err := r.read(1)
	if err != nil {
		return 0, err
	}
	return p[0], nil
}
func (r *reader) readU16() (uint16, error) {
	p, err := r.read(2)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint16(p), nil
}
func (r *reader) readU32() (uint32, error) {
	p, err := r.read(4)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(p), nil
}
func (r *reader) readI32() (int32, error) { v, err := r.readU32(); return int32(v), err }
func (r *reader) readI64() (int64, error) {
	p, err := r.read(8)
	if err != nil {
		return 0, err
	}
	return int64(binary.LittleEndian.Uint64(p)), nil
}
func (r *reader) readF64() (float64, error) {
	v, err := r.readI64()
	return math.Float64frombits(uint64(v)), err
}

func packOne(w *writer, v any, depth int) error {
	if depth > 32 {
		return errors.New("codec: pack too deep")
	}
	switch val := v.(type) {
	case nil:
		w.writeByte(combineType(typeNil, 0))
	case bool:
		c := 0
		if val {
			c = 1
		}
		w.writeByte(combineType(typeBoolean, c))
	case int:
		packInteger(w, int64(val))
	case int8:
		packInteger(w, int64(val))
	case int16:
		packInteger(w, int64(val))
	case int32:
		packInteger(w, int64(val))
	case int64:
		packInteger(w, val)
	case uint:
		if uint64(val) > math.MaxInt64 {
			return errors.New("cluster: Lua integer cannot represent uint above MaxInt64")
		}
		packInteger(w, int64(val))
	case uint8:
		packInteger(w, int64(val))
	case uint16:
		packInteger(w, int64(val))
	case uint32:
		packInteger(w, int64(val))
	case uint64:
		if val > math.MaxInt64 {
			return errors.New("cluster: Lua integer cannot represent uint64 above MaxInt64")
		}
		packInteger(w, int64(val))
	case float32:
		if math.IsNaN(float64(val)) {
			return errors.New("cluster: Skynet codec cannot encode NaN")
		}
		packReal(w, float64(val))
	case float64:
		if math.IsNaN(val) {
			return errors.New("cluster: Skynet codec cannot encode NaN")
		}
		packReal(w, val)
	case string:
		if uint64(len(val)) > uint64(math.MaxUint32) {
			return errors.New("cluster: Lua string exceeds uint32 length")
		}
		packString(w, val)
	case []byte:
		if uint64(len(val)) > uint64(math.MaxUint32) {
			return errors.New("cluster: Lua string exceeds uint32 length")
		}
		packStringHeader(w, len(val))
		w.write(val) // Lua string 的同一格式，不先复制成 Go string
	case []any:
		return packArrayTable(w, val, depth)
	case map[string]any:
		return packHashTable(w, val, depth)
	case map[any]any:
		return packTable(w, Table{Hash: val}, depth)
	case Table:
		return packTable(w, val, depth)
	default:
		return fmt.Errorf("codec: unsupported type %T", v)
	}
	return nil
}

func packInteger(w *writer, v int64) {
	switch {
	case v == 0: // 0
		w.writeByte(combineType(typeNumber, numZero))
	case v != int64(int32(v)): // 超 int32 → qword
		w.writeByte(combineType(typeNumber, numQword))
		w.writeI64(v)
	case v < 0: // 负数（int32 范围）→ dword
		w.writeByte(combineType(typeNumber, numDword))
		w.writeI32(int32(v))
	case v < 0x100: // byte
		w.writeByte(combineType(typeNumber, numByte))
		w.writeByte(byte(v))
	case v < 0x10000: // word
		w.writeByte(combineType(typeNumber, numWord))
		w.writeU16(uint16(v))
	default: // dword
		w.writeByte(combineType(typeNumber, numDword))
		w.writeU32(uint32(v))
	}
}

func packReal(w *writer, v float64) {
	w.writeByte(combineType(typeNumber, numReal))
	w.writeF64(v)
}

func packString(w *writer, s string) {
	packStringHeader(w, len(s))
	w.buf = append(w.buf, s...)
}

func packStringHeader(w *writer, n int) {
	switch {
	case n < maxCookie: // 短串，cookie=len
		w.writeByte(combineType(typeShortStr, n))
	case n < 0x10000: // 长串，cookie=2 + uint16 len
		w.writeByte(combineType(typeLongStr, 2))
		w.writeU16(uint16(n))
	default: // 更长，cookie=4 + uint32 len
		w.writeByte(combineType(typeLongStr, 4))
		w.writeU32(uint32(n))
	}
}

func packArrayTable(w *writer, arr []any, depth int) error {
	n := len(arr)
	if n >= maxCookie-1 {
		w.writeByte(combineType(typeTable, maxCookie-1))
		packInteger(w, int64(n))
	} else {
		w.writeByte(combineType(typeTable, n))
	}
	for _, e := range arr {
		if err := packOne(w, e, depth+1); err != nil {
			return err
		}
	}
	w.writeByte(combineType(typeNil, 0)) // hash 部分空，nil 结束
	return nil
}

func packHashTable(w *writer, m map[string]any, depth int) error {
	w.writeByte(combineType(typeTable, 0)) // array 部分空，size=0
	for k, v := range m {
		packString(w, k)
		if err := packOne(w, v, depth+1); err != nil {
			return err
		}
	}
	w.writeByte(combineType(typeNil, 0)) // hash 结束
	return nil
}

func packTable(w *writer, t Table, depth int) error {
	n := len(t.Array)
	if n >= maxCookie-1 {
		w.writeByte(combineType(typeTable, maxCookie-1))
		packInteger(w, int64(n))
	} else {
		w.writeByte(combineType(typeTable, n))
	}
	for _, e := range t.Array {
		if err := packOne(w, e, depth+1); err != nil {
			return err
		}
	}
	for k, v := range t.Hash {
		if k == nil {
			return errors.New("cluster: Lua table key cannot be nil")
		}
		if err := packOne(w, k, depth+1); err != nil {
			return err
		}
		if err := packOne(w, v, depth+1); err != nil {
			return err
		}
	}
	w.writeByte(combineType(typeNil, 0)) // hash 结束
	return nil
}

func unpackOne(r *reader, depth int) (any, error) {
	if depth > 32 {
		return nil, errors.New("cluster: Lua table nesting exceeds 32")
	}
	t, err := r.readByte()
	if err != nil {
		return nil, err
	}
	return pushValue(r, int(t&0x7), int(t>>3), depth)
}

func pushValue(r *reader, typ, cookie, depth int) (any, error) {
	switch typ {
	case typeNil:
		return nil, nil
	case typeBoolean:
		return cookie != 0, nil
	case typeNumber:
		if cookie == numReal {
			return r.readF64()
		}
		return unpackInteger(r, cookie)
	case typeShortStr, typeLongStr:
		return unpackEncodedString(r, typ, cookie)
	case typeTable:
		return unpackTable(r, cookie, depth)
	default:
		return nil, fmt.Errorf("codec: unknown type byte (type=%d cookie=%d)", typ, cookie)
	}
}

func unpackInteger(r *reader, cookie int) (any, error) {
	switch cookie {
	case numZero:
		return int64(0), nil
	case numByte:
		b, err := r.readByte()
		return int64(b), err
	case numWord:
		v, err := r.readU16()
		return int64(v), err
	case numDword:
		v, err := r.readI32()
		return int64(v), err
	case numQword:
		v, err := r.readI64()
		return v, err
	default:
		return nil, fmt.Errorf("codec: bad number cookie %d", cookie)
	}
}

func unpackString(r *reader, n int) (string, error) {
	p, err := r.read(n)
	if err != nil {
		return "", err
	}
	return string(p), nil
}

func unpackEncodedString(r *reader, typ, cookie int) (string, error) {
	if typ == typeShortStr {
		return unpackString(r, cookie)
	}
	var n int
	switch cookie {
	case 2:
		v, err := r.readU16()
		if err != nil {
			return "", err
		}
		n = int(v)
	case 4:
		v, err := r.readU32()
		if err != nil {
			return "", err
		}
		n = int(v)
	default:
		return "", fmt.Errorf("codec: bad long string cookie %d", cookie)
	}
	return unpackString(r, n)
}

// unpackArraySize array 长度头：cookie==maxCookie-1 表示大 array，后跟 integer 编码的真实长度。
func unpackArraySize(r *reader, cookie int) (int, error) {
	if cookie != maxCookie-1 {
		return cookie, nil
	}
	t, err := r.readByte()
	if err != nil {
		return 0, err
	}
	sizeCookie := int(t >> 3)
	sizeType := int(t & 0x7)
	if sizeType != typeNumber || sizeCookie == numReal {
		return 0, errors.New("codec: bad table size encoding")
	}
	v, err := unpackInteger(r, sizeCookie)
	if err != nil {
		return 0, err
	}
	n := v.(int64)
	if n < 0 || uint64(n) > uint64(^uint(0)>>1) {
		return 0, errors.New("codec: array size is not representable on this platform")
	}
	return int(n), nil
}

func unpackTableKey(r *reader, typ, cookie, depth int) (k any, key string, stringKey bool, err error) {
	if typ == typeShortStr || typ == typeLongStr {
		key, err = unpackEncodedString(r, typ, cookie) // 常见 string key 不先装箱到 any
		return nil, key, true, err
	}
	k, err = pushValue(r, typ, cookie, depth)
	if err == nil {
		switch k.(type) {
		case bool, int64, float64:
		default:
			return nil, "", false, fmt.Errorf("cluster: unsupported Lua table key %T", k)
		}
	}
	return k, "", false, err
}

// luaHash 键值收集：纯 string 键留在 map[string]any，首个非 string 键（或与 array 混布）时整体升级为 any 键。
type luaHash struct {
	m       map[any]any
	strings map[string]any
}

func (h *luaHash) put(arraySize int, k any, key string, stringKey bool, v any) {
	if stringKey && arraySize == 0 && h.m == nil {
		if h.strings == nil {
			h.strings = make(map[string]any)
		}
		h.strings[key] = v
		return
	}
	if stringKey {
		k = key
	}
	if h.m == nil {
		h.m = make(map[any]any, len(h.strings)+1)
		for key, value := range h.strings {
			h.m[key] = value
		}
		h.strings = nil
	}
	h.m[k] = v
}

// unpackTableHash 读到 nil 结束标记为止的键值对（nil 是 table 结束标记，不是更深的一层值）。
func unpackTableHash(r *reader, depth, arraySize int) (*luaHash, error) {
	h := &luaHash{}
	for {
		tag, err := r.readByte()
		if err != nil {
			return nil, err
		}
		typ, cookie := int(tag&7), int(tag>>3)
		if typ == typeNil {
			return h, nil
		}
		if depth+1 > 32 {
			return nil, errors.New("cluster: Lua table nesting exceeds 32")
		}
		k, key, stringKey, err := unpackTableKey(r, typ, cookie, depth+1)
		if err != nil {
			return nil, err
		}
		v, err := unpackOne(r, depth+1)
		if err != nil {
			return nil, err
		}
		h.put(arraySize, k, key, stringKey, v)
	}
}

func unpackTable(r *reader, cookie, depth int) (any, error) {
	arraySize, err := unpackArraySize(r, cookie)
	if err != nil {
		return nil, err
	}
	if arraySize > r.remaining() { // 每个元素至少占一个 type 字节，不按坏声明分配巨量内存
		return nil, errors.New("cluster: Lua array size exceeds available payload")
	}
	arr := make([]any, arraySize)
	for i := range arr {
		if arr[i], err = unpackOne(r, depth+1); err != nil {
			return nil, err
		}
	}
	h, err := unpackTableHash(r, depth, arraySize)
	if err != nil {
		return nil, err
	}
	if h.strings != nil {
		return h.strings, nil
	}
	switch {
	case len(h.m) == 0:
		return arr, nil
	case arraySize == 0:
		return h.m, nil
	default:
		return Table{Array: arr, Hash: h.m}, nil
	}
}
