package linearize

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
	"time"
)

func put(c int, key, v string, call, ret int64) Operation {
	return Operation{ClientID: c, Input: KVInput{Kind: KVPut, Key: key, Value: v}, Output: KVOutput{}, Call: call, Return: ret}
}

func get(c int, key string, found bool, v string, call, ret int64) Operation {
	return Operation{ClientID: c, Input: KVInput{Kind: KVGet, Key: key}, Output: KVOutput{Found: found, Value: v}, Call: call, Return: ret}
}

func cas(c int, key string, absent bool, expect, v string, ok bool, call, ret int64) Operation {
	return Operation{ClientID: c, Input: KVInput{Kind: KVCAS, Key: key, Expect: expect, ExpectAbsent: absent, Value: v}, Output: KVOutput{OK: ok}, Call: call, Return: ret}
}

func del(c int, key string, existed bool, call, ret int64) Operation {
	return Operation{ClientID: c, Input: KVInput{Kind: KVDelete, Key: key}, Output: KVOutput{Existed: existed}, Call: call, Return: ret}
}

func unknown(op Operation) Operation {
	op.Output = KVOutput{Unknown: true}
	op.Return = math.MaxInt64
	return op
}

func expect(t *testing.T, name string, want Result, h []Operation) {
	t.Helper()
	got, info := Check(KVModel, h, 10*time.Second)
	if got != want {
		msg := ""
		if info != nil {
			msg = info.Format(DescribeKV)
		}
		t.Errorf("%s: result %s, want %s\n%s", name, got, want, msg)
	}
}

func TestLinearizableHistories(t *testing.T) {
	expect(t, "empty", Ok, nil)
	expect(t, "sequential", Ok, []Operation{
		put(1, "x", "1", 0, 10),
		get(2, "x", true, "1", 20, 30),
		del(1, "x", true, 40, 50),
		get(2, "x", false, "", 60, 70),
	})
	expect(t, "concurrent writes, reads agree", Ok, []Operation{
		put(1, "x", "1", 0, 100),
		put(2, "x", "2", 0, 100),
		get(3, "x", true, "2", 110, 120),
		get(4, "x", true, "2", 130, 140),
	})
	expect(t, "read overlapping a write may see either value", Ok, []Operation{
		put(1, "x", "1", 0, 10),
		put(2, "x", "2", 20, 100),
		get(3, "x", true, "1", 30, 40),
		get(4, "x", true, "2", 50, 60),
	})
	expect(t, "cas chain", Ok, []Operation{
		cas(1, "x", true, "", "a", true, 0, 10),
		cas(2, "x", false, "a", "b", true, 5, 20),
		cas(3, "x", false, "a", "c", false, 6, 25),
		get(1, "x", true, "b", 30, 40),
	})
	expect(t, "unknown put that took effect", Ok, []Operation{
		unknown(put(1, "x", "1", 0, 0)),
		get(2, "x", true, "1", 50, 60),
	})
	expect(t, "unknown put that did not take effect yet", Ok, []Operation{
		unknown(put(1, "x", "1", 0, 0)),
		get(2, "x", false, "", 50, 60),
	})
	expect(t, "independent keys", Ok, []Operation{
		put(1, "x", "1", 0, 10),
		put(2, "y", "2", 0, 10),
		get(3, "x", true, "1", 20, 30),
		get(3, "y", true, "2", 40, 50),
	})
}

func TestRejectsNonLinearizableHistories(t *testing.T) {
	expect(t, "stale read", Illegal, []Operation{
		put(1, "x", "1", 0, 10),
		put(1, "x", "2", 20, 30),
		get(2, "x", true, "1", 40, 50),
	})
	expect(t, "lost write", Illegal, []Operation{
		put(1, "x", "1", 0, 10),
		get(2, "x", false, "", 20, 30),
	})
	expect(t, "value never written", Illegal, []Operation{
		put(1, "x", "1", 0, 10),
		get(2, "x", true, "7", 20, 30),
	})
	expect(t, "reads go back in time", Illegal, []Operation{
		put(1, "x", "1", 0, 100),
		put(2, "x", "2", 0, 100),
		get(3, "x", true, "1", 110, 120),
		get(4, "x", true, "2", 130, 140),
		get(5, "x", true, "1", 150, 160),
	})
	expect(t, "two absent-CAS both succeed", Illegal, []Operation{
		cas(1, "x", true, "", "a", true, 0, 10),
		cas(2, "x", true, "", "b", true, 0, 10),
	})
	expect(t, "CAS fails although value matched", Illegal, []Operation{
		put(1, "x", "a", 0, 10),
		cas(2, "x", false, "a", "b", false, 20, 30),
	})
	expect(t, "delete reports missing key", Illegal, []Operation{
		put(1, "x", "a", 0, 10),
		del(2, "x", false, 20, 30),
	})
	expect(t, "read before write started", Illegal, []Operation{
		get(1, "x", true, "1", 0, 10),
		put(2, "x", "1", 20, 30),
	})
	expect(t, "one bad key among good ones", Illegal, []Operation{
		put(1, "y", "1", 0, 10),
		get(1, "y", true, "1", 20, 30),
		put(1, "x", "1", 0, 10),
		put(1, "x", "2", 20, 30),
		get(2, "x", true, "1", 40, 50),
	})
}

// randomHistory builds a linearizable history by running operations
// against a real map at random points inside their intervals.
func randomHistory(rng *rand.Rand, clients, opsPerClient int, keys []string) []Operation {
	type pending struct {
		op       Operation
		linPoint int64
	}
	var ps []pending
	for c := 0; c < clients; c++ {
		t := int64(rng.Intn(10))
		for i := 0; i < opsPerClient; i++ {
			call := t
			ret := call + 1 + int64(rng.Intn(30))
			lin := call + int64(rng.Int63n(ret-call+1))
			k := keys[rng.Intn(len(keys))]
			var in KVInput
			switch rng.Intn(4) {
			case 0:
				in = KVInput{Kind: KVGet, Key: k}
			case 1:
				in = KVInput{Kind: KVPut, Key: k, Value: fmt.Sprint(rng.Intn(5))}
			case 2:
				in = KVInput{Kind: KVDelete, Key: k}
			case 3:
				in = KVInput{Kind: KVCAS, Key: k, Expect: fmt.Sprint(rng.Intn(5)), ExpectAbsent: rng.Intn(4) == 0, Value: fmt.Sprint(rng.Intn(5))}
			}
			ps = append(ps, pending{op: Operation{ClientID: c, Input: in, Call: call, Return: ret}, linPoint: lin})
			t = ret + 1 + int64(rng.Intn(5))
		}
	}
	// Apply in linearization-point order; ties broken by call time.
	order := make([]int, len(ps))
	for i := range order {
		order[i] = i
	}
	for i := 1; i < len(order); i++ {
		for j := i; j > 0; j-- {
			a, b := ps[order[j-1]], ps[order[j]]
			if a.linPoint > b.linPoint {
				order[j-1], order[j] = order[j], order[j-1]
			}
		}
	}
	state := map[string]string{}
	for _, idx := range order {
		p := &ps[idx]
		in := p.op.Input.(KVInput)
		v, ok := state[in.Key]
		var out KVOutput
		switch in.Kind {
		case KVGet:
			out = KVOutput{Found: ok, Value: v}
		case KVPut:
			state[in.Key] = in.Value
		case KVDelete:
			out = KVOutput{Existed: ok}
			delete(state, in.Key)
		case KVCAS:
			cond := (in.ExpectAbsent && !ok) || (!in.ExpectAbsent && ok && v == in.Expect)
			out = KVOutput{OK: cond}
			if cond {
				state[in.Key] = in.Value
			}
		}
		p.op.Output = out
	}
	h := make([]Operation, len(ps))
	for i := range ps {
		h[i] = ps[i].op
	}
	return h
}

func TestRandomLinearizableHistories(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	for i := 0; i < 50; i++ {
		h := randomHistory(rng, 5, 40, []string{"a", "b", "c"})
		if res, info := Check(KVModel, h, 10*time.Second); res != Ok {
			t.Fatalf("history %d: %s\n%s", i, res, info.Format(DescribeKV))
		}
	}
}

func TestRandomHistoriesWithInjectedStaleRead(t *testing.T) {
	// Take a valid history and make one read return a value no write
	// ever produced. Every such history must be rejected.
	rng := rand.New(rand.NewSource(5))
	rejected := 0
	for i := 0; i < 50; i++ {
		h := randomHistory(rng, 4, 30, []string{"a", "b"})
		for j := range h {
			in := h[j].Input.(KVInput)
			if in.Kind == KVGet {
				h[j].Output = KVOutput{Found: true, Value: "never-written"}
				break
			}
		}
		if res, _ := Check(KVModel, h, 10*time.Second); res == Illegal {
			rejected++
		}
	}
	if rejected != 50 {
		t.Fatalf("rejected %d of 50 corrupted histories", rejected)
	}
}

func TestCheckerScales(t *testing.T) {
	rng := rand.New(rand.NewSource(9))
	h := randomHistory(rng, 10, 200, []string{"k"})
	start := time.Now()
	res, _ := Check(KVModel, h, 30*time.Second)
	if res != Ok {
		t.Fatalf("result %s", res)
	}
	t.Logf("checked %d operations on one key in %v", len(h), time.Since(start))
}
