// Package linearize checks whether a concurrent history of operations is
// linearizable with respect to a sequential model.
//
// The algorithm is the one of Wing and Gong, with the improvements
// described by Lowe ("Testing for linearizability", 2017) and used by the
// Porcupine checker: the history is turned into a list of call and return
// events, the search linearizes one pending call at a time and backtracks
// when a return event is reached whose call was not linearized, and a
// cache of (set of linearized operations, model state) pairs prunes states
// that were already explored. Histories are first split into independent
// parts (for a key-value store, one per key), which keeps each search
// small.
package linearize

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

// Operation is one completed (or abandoned) call in a history.
type Operation struct {
	ClientID int
	Input    any
	// Call and Return are timestamps. An operation whose outcome is
	// unknown (the client gave up) should have Return set to math.MaxInt64
	// and an Output the model treats as "unknown".
	Call   int64
	Output any
	Return int64
}

// Model is a sequential specification.
type Model struct {
	// Partition splits a history into independent sub-histories. Nil
	// means the whole history is checked as one.
	Partition func(history []Operation) [][]Operation
	// Init returns the initial state.
	Init func() any
	// Step applies input with the observed output to state. It returns
	// false if the output is impossible in that state.
	Step func(state, input, output any) (bool, any)
	// Equal compares states. Nil means ==.
	Equal func(a, b any) bool
	// Describe formats an operation for error messages.
	Describe func(input, output any) string
}

// Result is the verdict of a check.
type Result int

const (
	// Ok means the history is linearizable.
	Ok Result = iota
	// Illegal means no linearization exists.
	Illegal
	// Unknown means the check timed out.
	Unknown
)

func (r Result) String() string {
	switch r {
	case Ok:
		return "ok"
	case Illegal:
		return "illegal"
	}
	return "unknown"
}

// Info explains a failed check.
type Info struct {
	// Partition is the index of the sub-history that failed.
	Partition int
	// Ops is that sub-history.
	Ops []Operation
	// Longest is the longest prefix of operations that could be
	// linearized, as indexes into Ops.
	Longest []int
}

// String formats the failing partition for a test log.
func (in Info) String() string {
	return in.Format(nil)
}

// Format prints the failing partition using describe.
func (in Info) Format(describe func(input, output any) string) string {
	var b strings.Builder
	ops := append([]Operation(nil), in.Ops...)
	sort.Slice(ops, func(i, j int) bool { return ops[i].Call < ops[j].Call })
	fmt.Fprintf(&b, "partition %d, %d operations, longest linearizable prefix %d:\n", in.Partition, len(ops), len(in.Longest))
	for _, op := range ops {
		ret := fmt.Sprint(op.Return)
		if op.Return == math.MaxInt64 {
			ret = "inf"
		}
		desc := fmt.Sprintf("%v -> %v", op.Input, op.Output)
		if describe != nil {
			desc = describe(op.Input, op.Output)
		}
		fmt.Fprintf(&b, "  client %d [%d, %s] %s\n", op.ClientID, op.Call, ret, desc)
	}
	return b.String()
}

// Check runs the check with a time limit (0 means no limit).
func Check(m Model, history []Operation, timeout time.Duration) (Result, *Info) {
	parts := [][]Operation{history}
	if m.Partition != nil {
		parts = m.Partition(history)
	}
	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}
	result := Ok
	for i, p := range parts {
		ok, longest, timedOut := checkSingle(m, p, deadline)
		if timedOut {
			result = Unknown
			continue
		}
		if !ok {
			return Illegal, &Info{Partition: i, Ops: p, Longest: longest}
		}
	}
	return result, nil
}

type entryKind uint8

const (
	callEntry entryKind = iota
	returnEntry
)

type event struct {
	kind  entryKind
	time  int64
	id    int
	input any
	// output is set on call events too, for convenience.
	output any
}

// listEntry is a node of the doubly linked event list. A call entry's
// match points to its return entry.
type listEntry struct {
	kind  entryKind
	id    int
	input any
	out   any
	match *listEntry
	prev  *listEntry
	next  *listEntry
}

func makeEntries(history []Operation) *listEntry {
	events := make([]event, 0, 2*len(history))
	for i, op := range history {
		events = append(events,
			event{kind: callEntry, time: op.Call, id: i, input: op.Input, output: op.Output},
			event{kind: returnEntry, time: op.Return, id: i, output: op.Output})
	}
	// Order by time. At equal times calls come first: two operations that
	// touch the same instant are treated as concurrent, which is the
	// conservative choice.
	sort.SliceStable(events, func(i, j int) bool {
		if events[i].time != events[j].time {
			return events[i].time < events[j].time
		}
		return events[i].kind < events[j].kind
	})
	head := &listEntry{id: -1}
	calls := map[int]*listEntry{}
	last := head
	for _, ev := range events {
		e := &listEntry{kind: ev.kind, id: ev.id, input: ev.input, out: ev.output, prev: last}
		last.next = e
		last = e
		if ev.kind == callEntry {
			calls[ev.id] = e
		} else {
			calls[ev.id].match = e
		}
	}
	return head
}

// lift removes a call entry and its return from the list.
func lift(e *listEntry) {
	e.prev.next = e.next
	e.next.prev = e.prev
	m := e.match
	m.prev.next = m.next
	if m.next != nil {
		m.next.prev = m.prev
	}
}

// unlift puts a lifted call entry and its return back.
func unlift(e *listEntry) {
	m := e.match
	m.prev.next = m
	if m.next != nil {
		m.next.prev = m
	}
	e.prev.next = e
	e.next.prev = e
}

type bitset []uint64

func newBitset(n int) bitset { return make(bitset, (n+63)/64) }

func (b bitset) set(i int) bitset   { b[i/64] |= 1 << (uint(i) % 64); return b }
func (b bitset) clear(i int) bitset { b[i/64] &^= 1 << (uint(i) % 64); return b }

func (b bitset) clone() bitset { return append(bitset(nil), b...) }

func (b bitset) equals(o bitset) bool {
	for i := range b {
		if b[i] != o[i] {
			return false
		}
	}
	return true
}

func (b bitset) hash() uint64 {
	h := uint64(14695981039346656037)
	for _, w := range b {
		h ^= w
		h *= 1099511628211
	}
	return h
}

func (b bitset) count() int {
	n := 0
	for _, w := range b {
		for w != 0 {
			w &= w - 1
			n++
		}
	}
	return n
}

type cacheEntry struct {
	linearized bitset
	state      any
}

type frame struct {
	entry *listEntry
	state any
}

func checkSingle(m Model, history []Operation, deadline time.Time) (ok bool, longest []int, timedOut bool) {
	if len(history) == 0 {
		return true, nil, false
	}
	equal := m.Equal
	if equal == nil {
		equal = func(a, b any) bool { return a == b }
	}
	head := makeEntries(history)
	n := len(history)
	linearized := newBitset(n)
	cache := map[uint64][]cacheEntry{}
	var calls []frame
	state := m.Init()
	best := 0
	var bestSet []int
	steps := 0

	entry := head.next
	for head.next != nil {
		steps++
		if steps%4096 == 0 && !deadline.IsZero() && time.Now().After(deadline) {
			return false, nil, true
		}
		if entry.kind == callEntry {
			okStep, newState := m.Step(state, entry.input, entry.match.out)
			if okStep {
				newLin := linearized.clone().set(entry.id)
				h := newLin.hash()
				seen := false
				for _, ce := range cache[h] {
					if ce.linearized.equals(newLin) && equal(ce.state, newState) {
						seen = true
						break
					}
				}
				if !seen {
					cache[h] = append(cache[h], cacheEntry{linearized: newLin, state: newState})
					calls = append(calls, frame{entry: entry, state: state})
					state = newState
					linearized.set(entry.id)
					lift(entry)
					if len(calls) > best {
						best = len(calls)
						bestSet = bestSet[:0]
						for _, f := range calls {
							bestSet = append(bestSet, f.entry.id)
						}
					}
					entry = head.next
					continue
				}
			}
			entry = entry.next
			continue
		}
		// A return event whose call has not been linearized: undo the
		// last choice.
		if len(calls) == 0 {
			return false, append([]int(nil), bestSet...), false
		}
		top := calls[len(calls)-1]
		calls = calls[:len(calls)-1]
		entry = top.entry
		state = top.state
		linearized.clear(entry.id)
		unlift(entry)
		entry = entry.next
	}
	return true, nil, false
}
