package codec

import (
	"errors"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	w := NewWriter(0)
	w.Uvarint(300)
	w.Byte(7)
	w.Bool(true)
	w.Bytes([]byte("hello"))
	w.String("")
	w.Uint32(0xdeadbeef)
	w.Uint64(1 << 60)
	w.Uvarints([]uint64{1, 2, 3})
	r := NewReader(w.Buf)
	if r.Uvarint() != 300 || r.Byte() != 7 || !r.Bool() || string(r.Bytes()) != "hello" || r.String() != "" ||
		r.Uint32() != 0xdeadbeef || r.Uint64() != 1<<60 || len(r.Uvarints()) != 3 {
		t.Fatalf("round trip mismatch")
	}
	if r.Err() != nil || r.Len() != 0 {
		t.Fatalf("err=%v len=%d", r.Err(), r.Len())
	}
}

func TestErrorsStick(t *testing.T) {
	w := NewWriter(0)
	w.Uvarint(1000) // length prefix larger than the rest
	r := NewReader(w.Buf)
	if b := r.Bytes(); b != nil || !errors.Is(r.Err(), ErrTooLarge) {
		t.Fatalf("bytes = %v, err = %v", b, r.Err())
	}
	if r.Uvarint() != 0 || r.Uint64() != 0 {
		t.Fatalf("reads after an error must return zero")
	}
	if r := NewReader([]byte{1, 2}); r.Uint32() != 0 || !errors.Is(r.Err(), ErrShort) {
		t.Fatalf("short read not detected")
	}
}

func TestChecksumIsCastagnoli(t *testing.T) {
	// Known CRC32C value of "123456789".
	if got := Checksum([]byte("123456789")); got != 0xe3069283 {
		t.Fatalf("crc32c = %#x", got)
	}
}
