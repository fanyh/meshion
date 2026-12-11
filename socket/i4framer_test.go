package socket

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"testing"
)

func TestI4HasNo64MiBLimit(t *testing.T) {
	payload := make([]byte, (64<<20)+1)
	bufs, err := I4Framer.WriteFrame(payload)
	if err != nil {
		t.Fatal(err)
	}
	if int(binary.BigEndian.Uint32(bufs[0])) != len(payload) || len(bufs[1]) != len(payload) {
		t.Fatal("I4 truncated the length or payload")
	}
	data, err := I4Framer.ReadFrame(bufio.NewReader(io.MultiReader(bytes.NewReader(bufs[0]), bytes.NewReader(payload))))
	if err != nil || len(data) != len(payload) {
		t.Fatalf("I4 read %d bytes, err=%v", len(data), err)
	}
}
