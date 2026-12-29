package slots

import (
	"encoding/json"
	"math/rand/v2"
	"testing"
)

// The slots Valkey's own CLUSTER KEYSLOT gives for these keys.
func TestSlotOfAKeyIsValkeys(t *testing.T) {
	for key, want := range map[string]uint16{
		"foo": 12182, "bar": 5061, "hello": 866, "123456789": 12739, "": 0,
		"{user1000}.following": 3443, "{user1000}.followers": 3443,
		"foo{}{bar}": 8363, "foo{{bar}}zap": 4015, "foo{bar}{zap}": 5061,
	} {
		if got := Of([]byte(key)); got != want {
			t.Errorf("slot of %q is %d, want %d", key, got, want)
		}
	}
}

func TestSetWritesAndReadsItself(t *testing.T) {
	for range 200 {
		var s Set
		for range rand.IntN(40) {
			first := rand.IntN(Count)
			s = s.Or(Range(first, min(first+rand.IntN(900), Count-1)))
		}
		data, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		var again Set
		if err := json.Unmarshal(data, &again); err != nil {
			t.Fatal(err)
		}
		if again != s {
			t.Fatalf("%s came back as %s", s, again)
		}
	}
	for _, wrong := range []string{"16384", "5-3", "a", "1-", "-1"} {
		if _, err := Parse(wrong); err == nil {
			t.Errorf("%q was taken for slots", wrong)
		}
	}
}

func TestHalveCutsTheLoadInTwo(t *testing.T) {
	even := Halve(All(), nil)
	if even.Len() != Count/2 {
		t.Errorf("%d slots move with no load told, want half", even.Len())
	}
	// All load on the first 100 slots: half of it has to move.
	hot := Halve(All(), func(slot uint16) uint64 {
		if slot < 100 {
			return 1000
		}
		return 0
	})
	staying := All().Minus(hot)
	if n := staying.Len(); n < 48 || n > 52 {
		t.Errorf("%d slots stay, want about 50 of the 100 busy ones", n)
	}
	one := Range(7, 7)
	if moved := Halve(one, nil); !moved.Empty() {
		t.Error("a single slot was cut in two")
	}
	for range 100 {
		own := Range(rand.IntN(Count/2), Count/2+rand.IntN(Count/2))
		moved := Halve(own, func(slot uint16) uint64 { return uint64(slot % 7) })
		if moved.Empty() || moved.And(own) != moved || own.Minus(moved).Empty() {
			t.Fatalf("%s was cut into nothing and all, or into what it has not", own)
		}
	}
}

func TestTheHigherEpochOwnsASlot(t *testing.T) {
	m := NewMap()
	m.Know(Node{Machine: "a", Address: "10.0.0.1"})
	m.Take(Claim{All(), "a", 1})
	upper := Range(8192, 16383)
	m.Take(Claim{upper, "b", 2})
	if m.Take(Claim{All(), "a", 1}) {
		t.Error("an old claim changed the map")
	}
	if node, epoch, _ := m.Owner(9000); node.Machine != "b" || epoch != 2 {
		t.Errorf("slot 9000 is %s's since %d", node.Machine, epoch)
	}
	if got := m.Owned("a"); got != Range(0, 8191) {
		t.Errorf("a owns %s", got)
	}
}

// Shards that tell each other their maps in any order, twice or stale, end
// with the same map.
func TestMapsAgreeWhateverTheOrder(t *testing.T) {
	for range 15 {
		claims := []Claim{{All(), "m0", 1}}
		machines := 1
		for epoch := uint64(2); epoch < 6; epoch++ {
			machines++
			first := rand.IntN(Count - 1)
			claims = append(claims, Claim{Range(first, first+rand.IntN(Count-first)), string(rune('a' + machines)), epoch})
		}
		maps := []*Map{NewMap(), NewMap(), NewMap()}
		for i, m := range maps {
			for _, at := range rand.Perm(len(claims)) {
				if i == 0 || rand.IntN(2) == 0 {
					m.Take(claims[at])
				}
			}
		}
		for range 8 {
			from, to := rand.IntN(3), rand.IntN(3)
			maps[to].Merge(maps[from].Share(), "")
		}
		for i := range maps {
			for j := range maps {
				maps[j].Merge(maps[i].Share(), "")
			}
		}
		for slot := range uint16(Count) {
			a, epochA, _ := maps[0].Owner(slot)
			for _, m := range maps[1:] {
				if b, epochB, _ := m.Owner(slot); a.Machine != b.Machine || epochA != epochB {
					t.Fatalf("slot %d: %s@%d and %s@%d", slot, a.Machine, epochA, b.Machine, epochB)
				}
			}
		}
	}
}

func BenchmarkOf(b *testing.B) {
	key := []byte("user:1000:session")
	for b.Loop() {
		Of(key)
	}
}
