// Package slots has the 16384 hash slots of a Valkey cluster: which one a key
// is in, sets of them, and who owns each.
package slots

import (
	"encoding/json"
	"fmt"
	"math/bits"
	"sort"
	"strconv"
	"strings"
)

// Count is how many slots there are.
const Count = 16384

var table = func() (t [256]uint16) {
	for i := range t {
		c := uint16(i) << 8
		for range 8 {
			if c&0x8000 != 0 {
				c = c<<1 ^ 0x1021
			} else {
				c <<= 1
			}
		}
		t[i] = c
	}
	return t
}()

// Of is the slot of a key: CRC16 of the key, or of what stands between its
// first { and the next } when that is not empty.
func Of(key []byte) uint16 {
	for i, b := range key {
		if b != '{' {
			continue
		}
		for j := i + 1; j < len(key); j++ {
			if key[j] == '}' {
				if j > i+1 {
					key = key[i+1 : j]
				}
				break
			}
		}
		break
	}
	var c uint16
	for _, b := range key {
		c = c<<8 ^ table[byte(c>>8)^b]
	}
	return c & (Count - 1)
}

// Set is a set of slots.
type Set [Count / 64]uint64

// All is the set of every slot.
func All() (s Set) {
	for i := range s {
		s[i] = ^uint64(0)
	}
	return s
}

// Range is the set of the slots from the first to the last, both in it.
func Range(first, last int) (s Set) {
	for slot := first; slot <= last && slot < Count; slot++ {
		s.Add(uint16(slot))
	}
	return s
}

// Add puts a slot in the set.
func (s *Set) Add(slot uint16) { s[slot/64] |= 1 << (slot % 64) }

// Remove takes a slot out of the set.
func (s *Set) Remove(slot uint16) { s[slot/64] &^= 1 << (slot % 64) }

// Has says whether the slot is in the set.
func (s Set) Has(slot uint16) bool { return s[slot/64]>>(slot%64)&1 == 1 }

// Len is how many slots are in the set.
func (s Set) Len() (n int) {
	for _, word := range s {
		n += bits.OnesCount64(word)
	}
	return n
}

// Empty says whether no slot is in the set.
func (s Set) Empty() bool { return s == Set{} }

// And is what both sets have.
func (s Set) And(other Set) Set {
	for i := range s {
		s[i] &= other[i]
	}
	return s
}

// Minus is what the set has and the other has not.
func (s Set) Minus(other Set) Set {
	for i := range s {
		s[i] &^= other[i]
	}
	return s
}

// Or is what either set has.
func (s Set) Or(other Set) Set {
	for i := range s {
		s[i] |= other[i]
	}
	return s
}

// Each calls f with every slot of the set, in order.
func (s Set) Each(f func(slot uint16)) {
	for i, word := range s {
		for ; word != 0; word &= word - 1 {
			f(uint16(i*64 + bits.TrailingZeros64(word)))
		}
	}
}

// Span is slots that follow one another, both ends in it.
type Span struct{ First, Last uint16 }

// Spans is the set as spans, in order.
func (s Set) Spans() (spans []Span) {
	s.Each(func(slot uint16) {
		if n := len(spans); n > 0 && spans[n-1].Last+1 == slot {
			spans[n-1].Last = slot
			return
		}
		spans = append(spans, Span{slot, slot})
	})
	return spans
}

// String writes the set as Valkey does: "0-5460 9000".
func (s Set) String() string {
	var out []string
	for _, span := range s.Spans() {
		if span.First == span.Last {
			out = append(out, strconv.Itoa(int(span.First)))
		} else {
			out = append(out, fmt.Sprintf("%d-%d", span.First, span.Last))
		}
	}
	return strings.Join(out, " ")
}

// Parse reads what String writes.
func Parse(text string) (s Set, err error) {
	for _, word := range strings.FieldsFunc(text, func(r rune) bool { return r == ' ' || r == ',' }) {
		first, last, isSpan := strings.Cut(word, "-")
		if !isSpan {
			last = first
		}
		a, errA := strconv.Atoi(first)
		b, errB := strconv.Atoi(last)
		if errA != nil || errB != nil || a < 0 || b >= Count || a > b {
			return Set{}, fmt.Errorf("%q is no slot or span of slots", word)
		}
		s = s.Or(Range(a, b))
	}
	return s, nil
}

// MarshalJSON writes the set as its string.
func (s Set) MarshalJSON() ([]byte, error) { return json.Marshal(s.String()) }

// UnmarshalJSON reads the set from its string.
func (s *Set) UnmarshalJSON(data []byte) error {
	var text string
	if err := json.Unmarshal(data, &text); err != nil {
		return err
	}
	parsed, err := Parse(text)
	*s = parsed
	return err
}

// Halve picks the slots a split moves: the upper part of the set in slot
// order, cut where the load on both sides is nearest to even. Slots stay in
// long spans that way, so the map of the cluster stays small. With no load
// told, every slot counts the same.
func Halve(own Set, load func(slot uint16) uint64) Set {
	var order []uint16
	own.Each(func(slot uint16) { order = append(order, slot) })
	if len(order) < 2 {
		return Set{}
	}
	weight := make([]uint64, len(order))
	var total uint64
	for i, slot := range order {
		// One unit for the slot itself, so that quiet slots are shared out too.
		weight[i] = 1
		if load != nil {
			weight[i] += load(slot) * 64
		}
		total += weight[i]
	}
	var below uint64
	best, bestGap := len(order)/2, ^uint64(0)
	for cut := 1; cut < len(order); cut++ {
		below += weight[cut-1]
		gap := max(2*below, total) - min(2*below, total)
		if gap < bestGap {
			best, bestGap = cut, gap
		}
	}
	var moved Set
	for _, slot := range order[best:] {
		moved.Add(slot)
	}
	return moved
}

// Node is one shard's place: the Virtax machine that has it and where clients
// and the other shards reach it.
type Node struct {
	Machine string `json:"machine"`
	Shard   string `json:"shard"`
	Address string `json:"address"`
	Port    int    `json:"port"`
	// Public is where clients outside the network reach it, host:port, when it
	// has such a place.
	Public string `json:"public,omitempty"`
	Peer   int    `json:"peer"`
}

// Claim says that a machine owns slots since an epoch. A slot's epoch grows by
// one each time it is handed over, and only its owner can do that, so of two
// claims to a slot the one with the higher epoch is the later one.
type Claim struct {
	Slots   Set    `json:"slots"`
	Machine string `json:"machine"`
	Epoch   uint64 `json:"epoch"`
}

// Map is who owns each slot, as one shard knows it.
type Map struct {
	owner [Count]int32
	epoch [Count]uint64
	nodes []Node
	index map[string]int32
}

// NewMap is a map on which nobody owns anything.
func NewMap() *Map { return &Map{index: map[string]int32{}} }

// Clone is a copy that changes apart.
func (m *Map) Clone() *Map {
	c := *m
	c.nodes = append([]Node(nil), m.nodes...)
	c.index = make(map[string]int32, len(m.index))
	for machine, at := range m.index {
		c.index[machine] = at
	}
	return &c
}

// Know adds a node or changes what is known of it.
func (m *Map) Know(node Node) {
	if at, known := m.index[node.Machine]; known {
		m.nodes[at-1] = node
		return
	}
	m.nodes = append(m.nodes, node)
	m.index[node.Machine] = int32(len(m.nodes))
}

// Take puts a claim on the map wherever it is newer than what is there, and
// says whether anything changed.
func (m *Map) Take(claim Claim) (changed bool) {
	at, known := m.index[claim.Machine]
	if !known {
		m.Know(Node{Machine: claim.Machine})
		at = m.index[claim.Machine]
	}
	claim.Slots.Each(func(slot uint16) {
		if claim.Epoch > m.epoch[slot] {
			m.owner[slot], m.epoch[slot] = at, claim.Epoch
			changed = true
		}
	})
	return changed
}

// Owner is the node that owns a slot and since which epoch.
func (m *Map) Owner(slot uint16) (Node, uint64, bool) {
	at := m.owner[slot]
	if at == 0 {
		return Node{}, 0, false
	}
	return m.nodes[at-1], m.epoch[slot], true
}

// Node is what the map knows of a machine.
func (m *Map) Node(machine string) (Node, bool) {
	at, known := m.index[machine]
	if !known {
		return Node{}, false
	}
	return m.nodes[at-1], true
}

// Nodes is every node, those that own nothing too, by machine.
func (m *Map) Nodes() []Node {
	out := append([]Node(nil), m.nodes...)
	sort.Slice(out, func(i, j int) bool { return out[i].Machine < out[j].Machine })
	return out
}

// Owned is what a machine owns on this map.
func (m *Map) Owned(machine string) (s Set) {
	at, known := m.index[machine]
	if !known {
		return s
	}
	for slot, owner := range m.owner {
		if owner == at {
			s.Add(uint16(slot))
		}
	}
	return s
}

// Claims is the whole map as claims, the slots of one owner and epoch
// together.
func (m *Map) Claims() []Claim {
	type key struct {
		owner int32
		epoch uint64
	}
	sets := map[key]*Set{}
	for slot, owner := range m.owner {
		if owner == 0 {
			continue
		}
		k := key{owner, m.epoch[slot]}
		if sets[k] == nil {
			sets[k] = &Set{}
		}
		sets[k].Add(uint16(slot))
	}
	out := make([]Claim, 0, len(sets))
	for k, set := range sets {
		out = append(out, Claim{Slots: *set, Machine: m.nodes[k.owner-1].Machine, Epoch: k.epoch})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Machine != out[j].Machine {
			return out[i].Machine < out[j].Machine
		}
		return out[i].Epoch < out[j].Epoch
	})
	return out
}

// Shared is a map as shards tell it to one another.
type Shared struct {
	Nodes  []Node  `json:"nodes"`
	Claims []Claim `json:"claims"`
}

// Share is the map to tell.
func (m *Map) Share() Shared { return Shared{Nodes: m.Nodes(), Claims: m.Claims()} }

// Merge takes in what another shard told, but nothing about `self`: a machine
// knows by itself where it is and what it owns. It says whether anything
// changed.
func (m *Map) Merge(told Shared, self string) (changed bool) {
	for _, node := range told.Nodes {
		if node.Machine == self || node.Address == "" {
			continue
		}
		if known, _ := m.Node(node.Machine); known != node {
			m.Know(node)
			changed = true
		}
	}
	for _, claim := range told.Claims {
		if claim.Machine == self {
			continue
		}
		// What this machine owns now it owns until it gives it away itself.
		if m.Take(claim) {
			changed = true
		}
	}
	return changed
}
