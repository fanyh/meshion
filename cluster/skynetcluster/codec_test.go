package skynetcluster

import (
	"bytes"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestSkynetCodecRoundTrip(t *testing.T) {
	for _, want := range []any{
		nil, true, false, int64(0), int64(1), int64(255), int64(256), int64(70000),
		int64(-1), int64(-70000), int64(1) << 40, int64(math.MaxInt64), int64(math.MinInt64),
		float64(3.14), "", "hi", strings.Repeat("a", 50), strings.Repeat("b", 70000),
		[]any{int64(1), "two", nil, true},
		map[string]any{"a": int64(1), "b": "two"},
		map[any]any{false: "bool-key", int64(-1): "number-key"},
		Table{Array: []any{int64(1)}, Hash: map[any]any{"name": "value", false: "bool-key"}},
	} {
		if v, ok := want.(int); ok {
			want = int64(v)
		}
		b, err := packSkynet(want)
		if err != nil {
			t.Fatalf("pack %T: %v", want, err)
		}
		got, err := unpackSkynet(b)
		if err != nil || len(got) != 1 || !reflect.DeepEqual(got[0], want) {
			t.Fatalf("codec roundtrip mismatch: want=%#v got=%#v err=%v", want, got, err)
		}
	}
}

func TestSkynetCodecGolden(t *testing.T) {
	for _, tc := range []struct {
		value any
		bytes []byte
	}{
		{int64(0), []byte{2}},
		{int64(1), []byte{10, 1}},
		{int64(256), []byte{18, 0, 1}},
		{int64(-1), []byte{34, 255, 255, 255, 255}},
		{"hi", []byte{20, 'h', 'i'}},
		{[]any{int64(1)}, []byte{14, 10, 1, 0}},
	} {
		b, err := packSkynet(tc.value)
		if err != nil || !bytes.Equal(b, tc.bytes) {
			t.Fatalf("golden mismatch: got=%x want=%x err=%v", b, tc.bytes, err)
		}
	}
	b, err := packSkynet([]byte{0, 1, 255})
	got, decodeErr := unpackSkynet(b)
	if err != nil || decodeErr != nil || got[0] != string([]byte{0, 1, 255}) {
		t.Fatal("binary Go bytes must encode as a Lua string")
	}
}

func TestSkynetCodecRejectsUnrepresentableValues(t *testing.T) {
	for _, v := range []any{struct{ X int }{1}, uint64(math.MaxUint64), make(chan int)} {
		if _, err := packSkynet(v); err == nil {
			t.Fatalf("unsupported %T accepted", v)
		}
	}
	for _, b := range [][]byte{
		{6 | 31<<3, 34, 255, 255, 255, 255},
		{6 | 31<<3, 34, 255, 255, 255, 127},
		{5 | 4<<3, 255, 255, 255, 255},
		{6, 6, 0, 0},
	} {
		if _, err := unpackSkynet(b); err == nil {
			t.Fatalf("malformed codec payload accepted: %x", b)
		}
	}
}

func TestSkynetStringHashUpgradePreservesTypes(t *testing.T) {
	// 同一 Lua table，两种字段顺序：先 string 后 bool / 先 bool 后 string。
	for _, b := range [][]byte{
		{6, 36, 'n', 'a', 'm', 'e', 12, 'v', 1, 12, 'b', 0},
		{6, 1, 12, 'b', 36, 'n', 'a', 'm', 'e', 12, 'v', 0},
	} {
		got, err := unpackSkynet(b)
		want := map[any]any{"name": "v", false: "b"}
		if err != nil || len(got) != 1 || !reflect.DeepEqual(got[0], want) {
			t.Fatalf("hash key upgrade mismatch: got=%#v err=%v", got, err)
		}
	}
	want := []byte{14, 10, 1, 1, 68, 'b', 'o', 'o', 'l', '-', 'k', 'e', 'y', 0}
	got, err := packSkynet(Table{Array: []any{int64(1)}, Hash: map[any]any{false: "bool-key"}})
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("mixed table wire mismatch: got=%x want=%x err=%v", got, want, err)
	}
}

func TestSkynetCodecKeepsOwnedData(t *testing.T) {
	source := []byte("hello")
	encoded, err := packSkynet(source)
	if err != nil {
		t.Fatal(err)
	}
	source[0] = 'x'
	decoded, err := unpackSkynet(encoded)
	if err != nil || decoded[0] != "hello" {
		t.Fatal("encoder borrowed mutable input bytes")
	}
	encoded[len(encoded)-1] = 'x'
	if decoded[0] != "hello" {
		t.Fatal("decoder borrowed mutable wire bytes")
	}

	prefix := []byte{1, 2, 3}
	appended, err := appendSkynet(prefix, "hello", int64(256))
	payload, _ := packSkynet("hello", int64(256))
	if err != nil || !bytes.Equal(appended[:3], prefix) || !bytes.Equal(appended[3:], payload) {
		t.Fatal("encoding directly after a packet header changed payload bytes")
	}
}

func TestSkynetCodecDepthBoundary(t *testing.T) {
	var value any = []any{}
	for i := 0; i < 32; i++ {
		value = []any{value}
	}
	encoded, err := packSkynet(value)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := unpackSkynet(encoded)
	if err != nil || len(decoded) != 1 || !reflect.DeepEqual(decoded[0], value) {
		t.Fatalf("valid Skynet depth boundary rejected: %v", err)
	}
	if _, err := packSkynet([]any{value}); err == nil {
		t.Fatal("depth beyond Skynet MAX_DEPTH accepted")
	}
}

func TestSkynetCodecRejectsNaN(t *testing.T) {
	for _, nan := range []any{math.NaN(), float32(math.NaN())} {
		for _, value := range []any{
			nan,
			[]any{nan},
			map[string]any{"value": nan},
			map[any]any{nan: "value"},
			map[any]any{"value": nan},
			Table{Array: []any{int64(1)}, Hash: map[any]any{nan: "value"}},
			Table{Array: []any{nan}},
			Table{Hash: map[any]any{"value": nan}},
			[]any{map[string]any{"nested": nan}},
		} {
			if _, err := packSkynet(value); err == nil {
				t.Fatalf("NaN %T in %T accepted", nan, value)
			}
			if _, err := Protocol.EncodeRequest(Request{Session: 1, Target: ".echo", Msg: Args{value}}); err == nil {
				t.Fatal("request containing NaN should fail before socket.Write")
			}
			if _, err := Protocol.EncodeResponse(Response{Session: 1, Val: Args{value}}); err == nil {
				t.Fatal("response containing NaN should fail before socket.Write")
			}
		}
	}
}

func TestSkynetCodecDecodesNativeNaN(t *testing.T) {
	w := &writer{}
	packReal(w, math.NaN()) // 原生线上浮点格式；仅编码入口拒绝 NaN。
	values, err := unpackSkynet(w.buf)
	if err != nil || len(values) != 1 {
		t.Fatalf("native NaN decode: values=%v err=%v", values, err)
	}
	if value, ok := values[0].(float64); !ok || !math.IsNaN(value) {
		t.Fatalf("native NaN changed: %v", values[0])
	}
}

func FuzzSkynetRequestDecoder(f *testing.F) {
	for _, b := range [][]byte{{0}, {4}, {2, 1, 0, 0, 0}, {1, 0, 0, 0, 0, 1, 0, 0, 0, 10, 0, 0, 0}} {
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		decode := Protocol.NewRequestDecoder()
		_, _ = decode(b)
		_, _ = decode(b)
	})
}

func FuzzSkynetCodec(f *testing.F) {
	for _, b := range [][]byte{
		{}, {0}, {20, 'h', 'i'}, {6, 36, 'n', 'a', 'm', 'e', 12, 'v', 0},
		{6, 1, 12, 'b', 0}, {6 | 31<<3, 34, 255, 255, 255, 127},
	} {
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		_, _ = unpackSkynet(b)
	})
}
