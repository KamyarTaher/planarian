package judge

import (
	"math/rand/v2"
	"testing"
)

// possible tries every order. It is slow and plainly right, which is what the
// quick check is held against.
func possible(ops []Op) bool {
	done := make([]bool, len(ops))
	var try func(value int64, left int) bool
	try = func(value int64, left int) bool {
		if left == 0 {
			return true
		}
		// The next one must have been made before any other's answer.
		limit := int64(Never)
		for i, op := range ops {
			if !done[i] {
				limit = min(limit, op.End)
			}
		}
		for i, op := range ops {
			if done[i] || op.Start > limit {
				continue
			}
			next := value
			if op.Kind == Write {
				next = op.Value
			} else if op.Value != value {
				continue
			}
			done[i] = true
			if try(next, left-1) {
				done[i] = false
				return true
			}
			done[i] = false
		}
		// What got no answer may never have happened.
		for i, op := range ops {
			if !done[i] && op.End == Never {
				done[i] = true
				ok := try(value, left-1)
				done[i] = false
				if ok {
					return true
				}
			}
		}
		return false
	}
	return try(0, len(ops))
}

func TestTheQuickCheckAgreesWithTryingEveryOrder(t *testing.T) {
	good, bad := 0, 0
	for range 60_000 {
		n := 2 + rand.IntN(6)
		ops := make([]Op, 0, n)
		times := rand.Perm(2 * n)
		written := int64(0)
		for i := range n {
			start, end := int64(times[2*i]), int64(times[2*i+1])
			if start > end {
				start, end = end, start
			}
			if rand.IntN(2) == 0 {
				written++
				if rand.IntN(6) == 0 {
					end = Never
				}
				ops = append(ops, Op{Kind: Write, Value: written, Start: start, End: end})
			} else {
				ops = append(ops, Op{Kind: Read, Start: start, End: end})
			}
		}
		for i := range ops {
			if ops[i].Kind == Read {
				ops[i].Value = rand.Int64N(written + 1)
			}
		}
		want, got := possible(ops), checkRegister(ops)
		if want != (got == "") {
			t.Fatalf("trying every order says %v, the check says %q for\n%+v", want, got, ops)
		}
		if want {
			good++
		} else {
			bad++
		}
	}
	if good < 1000 || bad < 1000 {
		t.Fatalf("%d good and %d bad histories prove little", good, bad)
	}
	t.Logf("%d histories that can be and %d that cannot, all told apart", good, bad)
}

func TestCounterFaultsAreSeen(t *testing.T) {
	add := func(value, start, end int64) Op { return Op{Kind: Add, Value: value, Start: start, End: end} }
	for name, c := range map[string]struct {
		ops  []Op
		good bool
	}{
		"in order":              {[]Op{add(1, 0, 1), add(2, 2, 3), add(3, 4, 5)}, true},
		"together":              {[]Op{add(2, 0, 9), add(1, 0, 9), add(3, 0, 9)}, true},
		"one without an answer": {[]Op{add(1, 0, 1), add(0, 2, Never), add(3, 4, 5)}, true},
		"a sum twice":           {[]Op{add(1, 0, 1), add(2, 2, 3), add(2, 4, 5)}, false},
		"back":                  {[]Op{add(2, 0, 1), add(1, 2, 3)}, false},
		"one done twice":        {[]Op{add(1, 0, 1), add(3, 2, 3)}, false},
	} {
		if what := checkCounter(c.ops); (what == "") != c.good {
			t.Errorf("%s: %q", name, what)
		}
	}
}

func BenchmarkCheck(b *testing.B) {
	var ops []Op
	for i := range int64(200_000) {
		kind := Write
		if i%2 == 1 {
			kind = Read
		}
		ops = append(ops, Op{Key: int32(i % 100 / 2), Kind: kind, Value: i/100*100 + i%100/2*2 + 1, Start: i * 10, End: i*10 + 5})
	}
	for b.Loop() {
		if faults := Check(ops); len(faults) > 0 {
			b.Fatal(faults[0])
		}
	}
}
