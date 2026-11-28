package linearize

import (
	"fmt"
	"sort"
)

// KV operation kinds.
const (
	KVGet = iota
	KVPut
	KVDelete
	KVCAS
)

// KVInput is the input of a key-value operation.
type KVInput struct {
	Kind  int
	Key   string
	Value string
	// Expect and ExpectAbsent describe a CAS precondition.
	Expect       string
	ExpectAbsent bool
}

// KVOutput is what the client observed.
type KVOutput struct {
	// Unknown is set when the client never learned the outcome.
	Unknown bool
	// Found and Value are the result of a get.
	Found bool
	Value string
	// OK is the result of a CAS.
	OK bool
	// Existed is the result of a delete.
	Existed bool
}

type kvState struct {
	exists bool
	value  string
}

// KVModel is a model of a map from string keys to string values,
// partitioned by key.
var KVModel = Model{
	Partition: func(history []Operation) [][]Operation {
		byKey := map[string][]Operation{}
		for _, op := range history {
			k := op.Input.(KVInput).Key
			byKey[k] = append(byKey[k], op)
		}
		keys := make([]string, 0, len(byKey))
		for k := range byKey {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([][]Operation, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, byKey[k])
		}
		return parts
	},
	Init: func() any { return kvState{} },
	Step: func(state, input, output any) (bool, any) {
		s := state.(kvState)
		in := input.(KVInput)
		out := output.(KVOutput)
		switch in.Kind {
		case KVGet:
			if out.Unknown {
				return true, s
			}
			if out.Found != s.exists || (out.Found && out.Value != s.value) {
				return false, s
			}
			return true, s
		case KVPut:
			return true, kvState{exists: true, value: in.Value}
		case KVDelete:
			if !out.Unknown && out.Existed != s.exists {
				return false, s
			}
			return true, kvState{}
		case KVCAS:
			cond := (in.ExpectAbsent && !s.exists) || (!in.ExpectAbsent && s.exists && s.value == in.Expect)
			if out.Unknown {
				// Either branch could have happened; the search tries
				// every position, and at each one the outcome is fixed
				// by the state.
				if cond {
					return true, kvState{exists: true, value: in.Value}
				}
				return true, s
			}
			if out.OK != cond {
				return false, s
			}
			if cond {
				return true, kvState{exists: true, value: in.Value}
			}
			return true, s
		}
		return false, s
	},
	Describe: DescribeKV,
}

// DescribeKV formats a key-value operation.
func DescribeKV(input, output any) string {
	in := input.(KVInput)
	out := output.(KVOutput)
	res := ""
	switch in.Kind {
	case KVGet:
		if out.Unknown {
			res = "?"
		} else if out.Found {
			res = fmt.Sprintf("%q", out.Value)
		} else {
			res = "<none>"
		}
		return fmt.Sprintf("get(%s) -> %s", in.Key, res)
	case KVPut:
		if out.Unknown {
			res = " ?"
		}
		return fmt.Sprintf("put(%s, %q)%s", in.Key, in.Value, res)
	case KVDelete:
		if out.Unknown {
			res = "?"
		} else {
			res = fmt.Sprint(out.Existed)
		}
		return fmt.Sprintf("delete(%s) -> %s", in.Key, res)
	case KVCAS:
		exp := fmt.Sprintf("%q", in.Expect)
		if in.ExpectAbsent {
			exp = "<none>"
		}
		if out.Unknown {
			res = "?"
		} else {
			res = fmt.Sprint(out.OK)
		}
		return fmt.Sprintf("cas(%s, %s, %q) -> %s", in.Key, exp, in.Value, res)
	}
	return "?"
}
