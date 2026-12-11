package skynetcluster

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/fanyh/meshion/cluster"
	"github.com/fanyh/meshion/meshion"
	"github.com/fanyh/meshion/socket"
)

type Request = cluster.Request
type Response = cluster.Response

func physicalPackets(t *testing.T, f socket.Framer, logical []byte) [][]byte {
	t.Helper()
	bufs, err := f.WriteFrame(logical)
	if err != nil {
		t.Fatal(err)
	}
	var wire bytes.Buffer
	if _, err := bufs.WriteTo(&wire); err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(&wire)
	var packets [][]byte
	for {
		b, err := f.ReadFrame(r)
		if errors.Is(err, io.EOF) {
			return packets
		}
		if err != nil {
			t.Fatal(err)
		}
		if len(b) > 65535 {
			t.Fatal("physical I2 frame exceeds length field")
		}
		packets = append(packets, b)
	}
}

func TestSkynetRequestFraming(t *testing.T) {
	for _, target := range []any{meshion.Handle(123), ".echo", "@echo"} {
		wantTarget := target
		if target == "@echo" {
			wantTarget = "echo"
		}
		for _, push := range []bool{false, true} {
			for _, size := range []int{0, 10, skynetPart - 8, skynetPart, skynetPart + 1, 4*skynetPart + 7} {
				want := Args{"echo", strings.Repeat("x", size), int64(42), true}
				b, err := Protocol.EncodeRequest(Request{Target: target, Session: 17, Push: push, Msg: want})
				if err != nil {
					t.Fatal(err)
				}
				packets := physicalPackets(t, Protocol.ConnectFramer(), b)
				decode := Protocol.NewRequestDecoder()
				var result *Request
				for i, p := range packets {
					result, err = decode(p)
					if err != nil {
						t.Fatal(err)
					}
					if i < len(packets)-1 && result != nil {
						t.Fatal("multipart request delivered early")
					}
				}
				if result == nil || result.Push != push || result.Target != wantTarget || !reflect.DeepEqual(result.Msg, want) {
					t.Fatalf("request mismatch: target=%v push=%v size=%d result=%+v", target, push, size, result)
				}
				if len(packets) == 1 && push && result.Session != 0 {
					t.Fatal("single push session must be zero")
				}
			}
		}
	}
}

func TestSkynetResponseFraming(t *testing.T) {
	for _, size := range []int{0, 10, skynetPart - 5, skynetPart, skynetPart + 1, 4*skynetPart + 7} {
		want := Args{strings.Repeat("y", size), int64(42)}
		b, err := Protocol.EncodeResponse(Response{Session: 19, Val: want})
		if err != nil {
			t.Fatal(err)
		}
		packets := physicalPackets(t, Protocol.ListenFramer(), b)
		decode := Protocol.NewResponseDecoder()
		var result *Response
		for i, p := range packets {
			result, err = decode(p)
			if err != nil {
				t.Fatal(err)
			}
			if i < len(packets)-1 && result != nil {
				t.Fatal("multipart response delivered early")
			}
		}
		if result == nil || result.Session != 19 || result.Err != nil || !reflect.DeepEqual(result.Val, want) {
			t.Fatalf("response mismatch: size=%d result=%+v", size, result)
		}
	}
	b, err := Protocol.EncodeResponse(Response{Session: 19, Err: errors.New(strings.Repeat("e", 70000))})
	if err != nil {
		t.Fatal(err)
	}
	packets := physicalPackets(t, Protocol.ListenFramer(), b)
	result, err := Protocol.NewResponseDecoder()(packets[0])
	if err != nil || result.Err == nil || !strings.HasSuffix(result.Err.Error(), strings.Repeat("e", skynetPart)) {
		t.Fatal("native error text truncation/decoding mismatch")
	}
}

func TestSkynetInterleavedFragments(t *testing.T) {
	b1, _ := Protocol.EncodeResponse(Response{Session: 1, Val: Args{strings.Repeat("a", 70000)}})
	b2, _ := Protocol.EncodeResponse(Response{Session: 2, Val: Args{strings.Repeat("b", 70000)}})
	p1 := physicalPackets(t, Protocol.ListenFramer(), b1)
	p2 := physicalPackets(t, Protocol.ListenFramer(), b2)
	decode := Protocol.NewResponseDecoder()
	seen := make(map[uint32]bool)
	for i := range p1 {
		for _, p := range [][]byte{p1[i], p2[i]} {
			r, err := decode(p)
			if err != nil {
				t.Fatal(err)
			}
			if r != nil {
				seen[r.Session] = true
			}
		}
	}
	if !seen[1] || !seen[2] {
		t.Fatal("interleaved sessions were not reassembled independently")
	}
}

func TestSkynetMalformedFragments(t *testing.T) {
	for _, packet := range [][]byte{{}, {2}, {3, 1, 0, 0, 0}, {1, 0, 0}, {0x81, 255}} {
		if _, err := Protocol.NewRequestDecoder()(packet); err == nil {
			t.Fatalf("bad request accepted: %x", packet)
		}
	}
	decode := Protocol.NewResponseDecoder()
	begin := []byte{1, 0, 0, 0, 2, 4, 0, 0, 0}
	if r, err := decode(begin); r != nil || err != nil {
		t.Fatal("valid begin rejected")
	}
	if _, err := decode([]byte{1, 0, 0, 0, 4, 0}); err == nil {
		t.Fatal("truncated multipart accepted")
	}
	if _, err := decode([]byte{1, 0, 0, 0, 4, 0}); err == nil {
		t.Fatal("failed session retained")
	}
}

func TestSkynetNativeSmallPacketGolden(t *testing.T) {
	b, err := Protocol.EncodeRequest(Request{Target: meshion.Handle(0x1234), Session: 7, Msg: Args{"hi"}})
	if err != nil {
		t.Fatal(err)
	}
	bufs, _ := Protocol.ConnectFramer().WriteFrame(b)
	var wire bytes.Buffer
	_, _ = bufs.WriteTo(&wire)
	want := []byte{0, 12, 0, 0x34, 0x12, 0, 0, 7, 0, 0, 0, 0x14, 'h', 'i'}
	if !bytes.Equal(wire.Bytes(), want) {
		t.Fatalf("native request bytes=%x, want %x", wire.Bytes(), want)
	}
	if binary.BigEndian.Uint16(wire.Bytes()[:2]) != 12 {
		t.Fatal("outer frame must be big endian")
	}
}

func TestSkynetNameQueryValidation(t *testing.T) {
	cases := []struct {
		name string
		msg  Args
		push bool
		want string
	}{
		{"push", Args{"echo"}, true, "invalid Skynet name query"},
		{"multi arg", Args{"echo", "extra"}, false, "invalid Skynet name query"},
		{"non string", Args{int64(1)}, false, "requires a string"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, err := Protocol.EncodeRequest(Request{Target: meshion.Handle(0), Session: 7, Push: tc.push, Msg: tc.msg})
			if err != nil {
				t.Fatal(err)
			}
			decode := Protocol.NewRequestDecoder()
			var got *Request
			for _, p := range physicalPackets(t, Protocol.ConnectFramer(), b) {
				if got, err = decode(p); err != nil {
					break
				}
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("decode=%+v err=%v, want %q", got, err, tc.want)
			}
		})
	}

	b, err := Protocol.EncodeRequest(Request{Target: meshion.Handle(0), Session: 7, Msg: Args{"echo"}})
	if err != nil {
		t.Fatal(err)
	}
	decode := Protocol.NewRequestDecoder()
	var got *Request
	for _, p := range physicalPackets(t, Protocol.ConnectFramer(), b) {
		if got, err = decode(p); err != nil {
			break
		}
	}
	if err != nil || got == nil || got.Target != cluster.NameQuery("echo") || got.Push {
		t.Fatalf("name query decode: %+v err=%v", got, err)
	}
}
