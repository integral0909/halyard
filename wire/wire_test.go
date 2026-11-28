package wire

import (
	"bufio"
	"bytes"
	"reflect"
	"testing"

	"github.com/integral0909/halyard/internal/codec"
	"github.com/integral0909/halyard/raft"
)

func TestEnvelopeRoundTrip(t *testing.T) {
	envs := []*Envelope{
		{Kind: KindHello, From: 7},
		{Kind: KindRaft, From: 1, Raft: []GroupMessage{{Group: 2, Msg: raft.Message{Type: raft.MsgApp, To: 2, From: 1, Term: 3, Entries: []raft.Entry{{Term: 3, Index: 9, Data: []byte("x")}}}}}},
		{Kind: KindRequest, From: 0, Req: &Request{ID: 5, Op: OpCAS, Group: 2, Key: []byte("k"), Value: []byte("v"), Expect: []byte("e"), End: []byte{}, ExpectAbsent: true, Limit: 3, ClientID: 8, Seq: 9}},
		{Kind: KindResponse, From: 3, Resp: &Response{ID: 5, Code: CodeNotLeader, Leader: 2, KVs: []KV{{Key: []byte("a"), Value: []byte("b"), Version: 2}}, More: true, Err: "x"}},
	}
	var buf bytes.Buffer
	for _, e := range envs {
		if err := WriteFrame(&buf, e); err != nil {
			t.Fatal(err)
		}
	}
	r := bufio.NewReader(&buf)
	for i, want := range envs {
		got, err := ReadFrame(r)
		if err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("frame %d:\n got %+v\nwant %+v", i, got, want)
		}
	}
}

func TestRejectsGarbage(t *testing.T) {
	if _, err := DecodeEnvelope([]byte{99, 1}); err == nil {
		t.Fatalf("unknown kind accepted")
	}
	w := codec.NewWriter(0)
	(&Envelope{Kind: KindRequest, Req: &Request{Key: []byte("long key")}}).Encode(w)
	if _, err := DecodeEnvelope(w.Buf[:len(w.Buf)-5]); err == nil {
		t.Fatalf("truncated envelope accepted")
	}
	r := bufio.NewReader(bytes.NewReader([]byte{0, 0, 0, 0}))
	if _, err := ReadFrame(r); err == nil {
		t.Fatalf("zero-length frame accepted")
	}
}

func TestStatusRoundTrip(t *testing.T) {
	s := NodeStatus{ID: 1, Ticks: 9, Groups: []GroupStatus{{ID: 2, Kind: "data", Role: "leader", Term: 6, Voters: []uint64{1, 2}, Start: []byte("a"), End: nil, Keys: 3}}}
	w := codec.NewWriter(0)
	s.Encode(w)
	got, err := DecodeNodeStatus(w.Buf)
	if err != nil || !reflect.DeepEqual(got, s) {
		t.Fatalf("got %+v, %v", got, err)
	}
}
