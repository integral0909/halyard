package kv

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/integral0909/halyard/internal/codec"
)

func TestPutGetVersions(t *testing.T) {
	s := New(nil, nil, 1)
	r := s.Apply(1, &Command{Op: OpPut, Key: []byte("a"), Value: []byte("1")})
	if r.Code != CodeOK || r.Version != 1 || r.Existed {
		t.Fatalf("first put: %+v", r)
	}
	r = s.Apply(2, &Command{Op: OpPut, Key: []byte("a"), Value: []byte("2")})
	if r.Version != 2 || !r.Existed {
		t.Fatalf("second put: %+v", r)
	}
	it := s.Get([]byte("a"))
	if it == nil || string(it.Value) != "2" || it.Version != 2 || it.ModIndex != 2 {
		t.Fatalf("get: %+v", it)
	}
	r = s.Apply(3, &Command{Op: OpDelete, Key: []byte("a")})
	if !r.Existed {
		t.Fatalf("delete: %+v", r)
	}
	if s.Get([]byte("a")) != nil {
		t.Fatalf("key still present after delete")
	}
	r = s.Apply(4, &Command{Op: OpPut, Key: []byte("a"), Value: []byte("3")})
	if r.Version != 1 {
		t.Fatalf("recreated key version %d, want 1", r.Version)
	}
}

func TestCAS(t *testing.T) {
	s := New(nil, nil, 1)
	r := s.Apply(1, &Command{Op: OpCAS, Key: []byte("k"), ExpectAbsent: true, Value: []byte("v1")})
	if r.Code != CodeOK {
		t.Fatalf("absent cas: %+v", r)
	}
	r = s.Apply(2, &Command{Op: OpCAS, Key: []byte("k"), ExpectAbsent: true, Value: []byte("v2")})
	if r.Code != CodeCASFailed || string(r.Value) != "v1" {
		t.Fatalf("second absent cas: %+v", r)
	}
	r = s.Apply(3, &Command{Op: OpCAS, Key: []byte("k"), Expect: []byte("v1"), Value: []byte("v2")})
	if r.Code != CodeOK || r.Version != 2 {
		t.Fatalf("matching cas: %+v", r)
	}
	r = s.Apply(4, &Command{Op: OpCAS, Key: []byte("k"), Expect: []byte("v1"), Value: []byte("v3")})
	if r.Code != CodeCASFailed || r.Version != 2 {
		t.Fatalf("mismatching cas: %+v", r)
	}
}

func TestSessionDedup(t *testing.T) {
	s := New(nil, nil, 1)
	cmd := &Command{Op: OpCAS, Key: []byte("k"), ExpectAbsent: true, Value: []byte("v"), ClientID: 9, Seq: 1}
	r1 := s.Apply(1, cmd)
	// The same request applied again (a client retry that was proposed
	// twice) returns the first result and does not run the CAS again.
	r2 := s.Apply(2, cmd)
	if r1.Code != CodeOK || r2.Code != CodeOK {
		t.Fatalf("retry result %+v, first %+v", r2, r1)
	}
	if it := s.Get([]byte("k")); it.Version != 1 {
		t.Fatalf("retry applied twice: version %d", it.Version)
	}
	s.Apply(3, &Command{Op: OpPut, Key: []byte("k"), Value: []byte("w"), ClientID: 9, Seq: 2})
	r := s.Apply(4, &Command{Op: OpPut, Key: []byte("k"), Value: []byte("old"), ClientID: 9, Seq: 1})
	if r.Code != CodeStale {
		t.Fatalf("old seq: %+v", r)
	}
	if string(s.Get([]byte("k")).Value) != "w" {
		t.Fatalf("stale request changed the value")
	}
}

func TestSessionEvictionIsDeterministic(t *testing.T) {
	a := New(nil, nil, 1)
	b := New(nil, nil, 1)
	for i := uint64(1); i <= MaxSessions+50; i++ {
		cmd := &Command{Op: OpPut, Key: []byte("k"), Value: []byte("v"), ClientID: i, Seq: 1}
		a.Apply(i, cmd)
		b.Apply(i, cmd)
	}
	if a.Sessions() != MaxSessions {
		t.Fatalf("sessions = %d", a.Sessions())
	}
	if !bytes.Equal(a.Snapshot(), b.Snapshot()) {
		t.Fatalf("replicas diverged after eviction")
	}
}

func TestWrongShard(t *testing.T) {
	s := New([]byte("m"), []byte("t"), 1)
	for _, k := range []string{"a", "t", "z"} {
		if r := s.Apply(1, &Command{Op: OpPut, Key: []byte(k), Value: []byte("v")}); r.Code != CodeWrongShard {
			t.Fatalf("put %s: %+v", k, r)
		}
	}
	if r := s.Apply(2, &Command{Op: OpPut, Key: []byte("m"), Value: []byte("v")}); r.Code != CodeOK {
		t.Fatalf("put m: %+v", r)
	}
}

func TestSplit(t *testing.T) {
	s := New(nil, nil, 1)
	for i := 0; i < 100; i++ {
		s.Apply(uint64(i+1), &Command{Op: OpPut, Key: []byte(fmt.Sprintf("k%03d", i)), Value: []byte("v"), ClientID: 5, Seq: uint64(i + 1)})
	}
	res := s.Apply(200, &Command{Op: OpSplit, Key: []byte("k050"), NewGroup: 7})
	if res.Code != CodeOK || res.Split == nil || res.NewGroup != 7 {
		t.Fatalf("split: %+v", res)
	}
	right := res.Split
	if s.Len() != 50 || right.Len() != 50 {
		t.Fatalf("sizes %d / %d", s.Len(), right.Len())
	}
	ls, le, lep := s.Range()
	rs, re, rep := right.Range()
	if ls != nil || string(le) != "k050" || lep != 2 || string(rs) != "k050" || re != nil || rep != 2 {
		t.Fatalf("ranges [%q,%q)@%d [%q,%q)@%d", ls, le, lep, rs, re, rep)
	}
	if r := s.Apply(201, &Command{Op: OpPut, Key: []byte("k060"), Value: []byte("x")}); r.Code != CodeWrongShard {
		t.Fatalf("left accepted a right key: %+v", r)
	}
	// Sessions were copied: a retry routed to the right half is deduped.
	if r := right.Apply(201, &Command{Op: OpPut, Key: []byte("k099"), Value: []byte("again"), ClientID: 5, Seq: 100}); r.Code != CodeOK {
		t.Fatalf("retry: %+v", r)
	}
	if string(right.Get([]byte("k099")).Value) != "v" {
		t.Fatalf("retried write applied twice")
	}
	// A retried split is a no-op.
	if r := s.Apply(202, &Command{Op: OpSplit, Key: []byte("k050"), NewGroup: 7}); r.Code != CodeOK || r.Split != nil {
		t.Fatalf("retried split: %+v", r)
	}
	if r := s.Apply(203, &Command{Op: OpSplit, Key: []byte("k070"), NewGroup: 8}); r.Code != CodeBadRequest {
		t.Fatalf("split outside range: %+v", r)
	}
}

func TestScan(t *testing.T) {
	s := New([]byte("b"), []byte("y"), 1)
	keys := []string{"b", "c", "d", "m", "x"}
	for i, k := range keys {
		s.Apply(uint64(i+1), &Command{Op: OpPut, Key: []byte(k), Value: []byte(k)})
	}
	var got []string
	for _, it := range s.Scan([]byte("a"), nil, 0) {
		got = append(got, string(it.Key))
	}
	if fmt.Sprint(got) != fmt.Sprint(keys) {
		t.Fatalf("scan all = %v", got)
	}
	got = nil
	for _, it := range s.Scan([]byte("c"), []byte("x"), 2) {
		got = append(got, string(it.Key))
	}
	if fmt.Sprint(got) != "[c d]" {
		t.Fatalf("scan [c,x) limit 2 = %v", got)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	s := New([]byte("a"), []byte("z"), 3)
	rng := rand.New(rand.NewSource(1))
	for i := 1; i <= 500; i++ {
		k := []byte(fmt.Sprintf("k%d", rng.Intn(100)))
		if rng.Intn(4) == 0 {
			s.Apply(uint64(i), &Command{Op: OpDelete, Key: k, ClientID: uint64(rng.Intn(5) + 1), Seq: uint64(i)})
		} else {
			s.Apply(uint64(i), &Command{Op: OpPut, Key: k, Value: []byte(fmt.Sprint(i)), ClientID: uint64(rng.Intn(5) + 1), Seq: uint64(i)})
		}
	}
	data := s.Snapshot()
	r, err := Restore(data)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(r.Snapshot(), data) {
		t.Fatalf("restored store encodes differently")
	}
	if r.Applied() != 500 || r.Len() != s.Len() {
		t.Fatalf("applied %d len %d", r.Applied(), r.Len())
	}
	unbounded := New(nil, nil, 1)
	r2, err := Restore(unbounded.Snapshot())
	if err != nil || !r2.Contains([]byte("anything")) {
		t.Fatalf("unbounded restore: %v", err)
	}
}

func TestTreeAgainstMap(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	var tr tree
	ref := map[string]string{}
	for i := 0; i < 20000; i++ {
		k := fmt.Sprintf("%04d", rng.Intn(2000))
		switch rng.Intn(3) {
		case 0, 1:
			v := fmt.Sprint(i)
			tr.put(Item{Key: []byte(k), Value: []byte(v)})
			ref[k] = v
		case 2:
			_, had := ref[k]
			if tr.delete([]byte(k)) != had {
				t.Fatalf("delete %s mismatch", k)
			}
			delete(ref, k)
		}
	}
	if tr.size != len(ref) {
		t.Fatalf("size %d, want %d", tr.size, len(ref))
	}
	keys := make([]string, 0, len(ref))
	for k := range ref {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	i := 0
	tr.ascend(nil, nil, func(it *Item) bool {
		if string(it.Key) != keys[i] || string(it.Value) != ref[keys[i]] {
			t.Fatalf("item %d = %s, want %s", i, it.Key, keys[i])
		}
		i++
		return true
	})
	right := tr.splitAt([]byte("1000"))
	if tr.size+right.size != len(ref) || tr.size != count(tr.root) {
		t.Fatalf("split sizes %d + %d != %d", tr.size, right.size, len(ref))
	}
}

func TestCommandEncoding(t *testing.T) {
	c := Command{Op: OpCAS, Key: []byte("k"), Value: []byte("v"), Expect: []byte("e"), ExpectAbsent: true, ClientID: 3, Seq: 4, NewGroup: 5}
	w := codec.NewWriter(0)
	c.Encode(w)
	got, err := DecodeCommand(codec.NewReader(w.Buf))
	if err != nil || fmt.Sprintf("%+v", got) != fmt.Sprintf("%+v", c) {
		t.Fatalf("got %+v, %v", got, err)
	}
}
