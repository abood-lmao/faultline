package check

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/anishathalye/porcupine"
)

func get(c int, key string, call, ret int64, val string, found bool) Op {
	return Op{Client: c, Kind: Get, Key: key, Call: call, Return: ret, OutValue: val, OutFound: found}
}

func put(c int, key, val string, call, ret int64) Op {
	return Op{Client: c, Kind: Put, Key: key, Value: val, Call: call, Return: ret}
}

func cas(c int, key, old, val string, call, ret int64, ok bool) Op {
	return Op{Client: c, Kind: CAS, Key: key, Old: old, Value: val, Call: call, Return: ret, OutOK: ok}
}

func del(c int, key string, call, ret int64, found bool) Op {
	return Op{Client: c, Kind: Delete, Key: key, Call: call, Return: ret, OutFound: found}
}

func TestKnownHistories(t *testing.T) {
	cases := []struct {
		name string
		ops  []Op
		want bool
	}{
		{"empty", nil, true},
		{"sequential", []Op{put(0, "x", "1", 0, 1), get(1, "x", 2, 3, "1", true)}, true},
		{"read before any write", []Op{get(0, "x", 0, 1, "", false), put(1, "x", "1", 2, 3)}, true},
		{"concurrent read may see old or new", []Op{
			put(0, "x", "1", 0, 1),
			put(0, "x", "2", 2, 10),
			get(1, "x", 3, 4, "1", true),
			get(2, "x", 5, 6, "2", true),
		}, true},
		{"stale read after write returned", []Op{
			put(0, "x", "1", 0, 1),
			put(0, "x", "2", 2, 3),
			get(1, "x", 4, 5, "1", true),
		}, false},
		{"read flips back", []Op{
			put(0, "x", "1", 0, 1),
			put(0, "x", "2", 2, 20),
			get(1, "x", 3, 4, "2", true),
			get(2, "x", 5, 6, "1", true),
		}, false},
		{"lost write", []Op{
			put(0, "x", "1", 0, 1),
			get(1, "x", 2, 3, "", false),
		}, false},
		{"two cas both succeed", []Op{
			put(0, "x", "0", 0, 1),
			cas(1, "x", "0", "a", 2, 5, true),
			cas(2, "x", "0", "b", 3, 6, true),
		}, false},
		{"cas fails correctly", []Op{
			put(0, "x", "0", 0, 1),
			cas(1, "x", "0", "a", 2, 5, true),
			cas(2, "x", "0", "b", 3, 6, false),
			get(3, "x", 7, 8, "a", true),
		}, true},
		{"delete then read", []Op{
			put(0, "x", "1", 0, 1),
			del(0, "x", 2, 3, true),
			get(1, "x", 4, 5, "", false),
			del(1, "x", 6, 7, false),
		}, true},
		{"delete reports missing key wrongly", []Op{
			put(0, "x", "1", 0, 1),
			del(1, "x", 2, 3, false),
		}, false},
		{"closed intervals overlap at equal timestamps", []Op{
			put(0, "x", "1", 0, 5),
			get(1, "x", 5, 6, "", false),
		}, true},
		{"unknown write may land later", []Op{
			{Client: 0, Kind: Put, Key: "x", Value: "1", Call: 0, Unknown: true},
			get(1, "x", 2, 3, "", false),
			get(1, "x", 4, 5, "1", true),
		}, true},
		{"unknown write may never happen", []Op{
			{Client: 0, Kind: Put, Key: "x", Value: "1", Call: 0, Unknown: true},
			get(1, "x", 2, 3, "", false),
		}, true},
		{"unknown write cannot happen before its call", []Op{
			get(1, "x", 0, 1, "1", true),
			{Client: 0, Kind: Put, Key: "x", Value: "1", Call: 2, Unknown: true},
		}, false},
		{"keys are independent", []Op{
			put(0, "x", "1", 0, 1),
			put(1, "y", "1", 0, 1),
			get(2, "x", 2, 3, "1", true),
			get(2, "y", 4, 5, "", false),
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := Check(tc.ops)
			if res.OK != tc.want {
				t.Fatalf("got %v want %v\n%s", res.OK, tc.want, res.Explain())
			}
			if !res.OK && res.Key == "" {
				t.Fatal("failure without a key")
			}
		})
	}
}

func TestExplainNamesTheKey(t *testing.T) {
	res := Check([]Op{put(0, "k", "1", 0, 1), get(1, "k", 2, 3, "2", true)})
	if res.OK || !strings.Contains(res.Explain(), `key "k"`) || len(res.Prefix) == 0 {
		t.Fatalf("%+v\n%s", res, res.Explain())
	}
}

func TestBudget(t *testing.T) {
	var ops []Op
	for i := 0; i < 24; i++ {
		ops = append(ops, put(i, "x", fmt.Sprint(i), 0, 100))
	}
	ops = append(ops, get(99, "x", 101, 102, "none", true))
	res := CheckBudget(ops, 1000)
	if res.OK || !res.Undecided {
		t.Fatalf("expected budget exhaustion, got %+v", res)
	}
}

// randomHistory runs clients against an atomic register with random
// overlap, so the history is linearizable, then optionally corrupts one
// output.
func randomHistory(rng *rand.Rand, corrupt bool) []Op {
	keys := []string{"a", "b"}
	store := map[string]string{}
	var ops []Op
	var clock int64
	type inflight struct {
		op       Op
		appliedA bool
	}
	clients := 3 + rng.IntN(3)
	open := make([]*inflight, clients)
	for steps := 0; steps < 40; steps++ {
		c := rng.IntN(clients)
		clock++
		f := open[c]
		if f == nil {
			o := Op{Client: c, Key: keys[rng.IntN(len(keys))], Call: clock}
			switch rng.IntN(4) {
			case 0:
				o.Kind = Get
			case 1:
				o.Kind = Put
				o.Value = fmt.Sprint(rng.IntN(3))
			case 2:
				o.Kind = Delete
			default:
				o.Kind = CAS
				o.Old = fmt.Sprint(rng.IntN(3))
				o.Value = fmt.Sprint(rng.IntN(3))
			}
			open[c] = &inflight{op: o}
			continue
		}
		if !f.appliedA {
			o := &f.op
			v, ok := store[o.Key]
			switch o.Kind {
			case Get:
				o.OutValue, o.OutFound = v, ok
			case Put:
				store[o.Key] = o.Value
			case Delete:
				o.OutFound = ok
				delete(store, o.Key)
			case CAS:
				if ok && v == o.Old {
					store[o.Key] = o.Value
					o.OutOK = true
				}
			}
			f.appliedA = true
			continue
		}
		f.op.Return = clock
		ops = append(ops, f.op)
		open[c] = nil
	}
	for _, f := range open {
		if f != nil && f.appliedA {
			clock++
			f.op.Return = clock
			ops = append(ops, f.op)
		}
	}
	if corrupt && len(ops) > 0 {
		i := rng.IntN(len(ops))
		switch ops[i].Kind {
		case Get:
			ops[i].OutFound = !ops[i].OutFound
			if ops[i].OutFound {
				ops[i].OutValue = fmt.Sprint(rng.IntN(3))
			}
		case Delete:
			ops[i].OutFound = !ops[i].OutFound
		case CAS:
			ops[i].OutOK = !ops[i].OutOK
		case Put:
			ops[i].Kind = Get
			ops[i].OutValue = "9"
			ops[i].OutFound = true
		}
	}
	return ops
}

var porcupineModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		var keys []string
		for _, h := range history {
			k := h.Input.(Op).Key
			if _, ok := byKey[k]; !ok {
				keys = append(keys, k)
			}
			byKey[k] = append(byKey[k], h)
		}
		var out [][]porcupine.Operation
		for _, k := range keys {
			out = append(out, byKey[k])
		}
		return out
	},
	Init: func() interface{} { return state{} },
	Step: func(s, input, _ interface{}) (bool, interface{}) {
		o := input.(Op)
		next, ok := step(s.(state), &o)
		return ok, next
	},
	Equal: func(a, b interface{}) bool { return a.(state) == b.(state) },
}

func TestAgreesWithPorcupine(t *testing.T) {
	rng := rand.New(rand.NewPCG(2026, 12))
	bad := 0
	for i := 0; i < 2000; i++ {
		ops := randomHistory(rng, i%2 == 1)
		hist := make([]porcupine.Operation, len(ops))
		for j, o := range ops {
			hist[j] = porcupine.Operation{ClientId: o.Client, Input: o, Call: o.Call, Return: o.Return}
		}
		want := porcupine.CheckOperations(porcupineModel, hist)
		got := Check(ops)
		if got.OK != want {
			t.Fatalf("history %d: ours=%v porcupine=%v\n%s", i, got.OK, want, got.Explain())
		}
		if !want {
			bad++
		}
		if i%2 == 0 && !want {
			t.Fatalf("history %d from an atomic register rejected", i)
		}
	}
	if bad < 200 {
		t.Fatalf("only %d non-linearizable histories; the generator is too gentle", bad)
	}
}
