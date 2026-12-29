package handover

import (
	"fmt"
	"strings"
	"testing"
)

// The walk takes a parent and its copy through everything that can happen to
// them: writes at any time, a capture at any time, messages that are lost, come
// twice or late, agents that end between any two steps, servers that are slow.
// In every state it reaches it checks what must hold.

const maxWrites = 2

// world is all of it at one instant.
type world struct {
	p       Parent
	pDo     Do
	pAlive  bool
	pDisk   Mark
	frozen  bool
	inside  bool // a write is in the server's queue, not answered yet
	pWrites int8 // writes the parent has done
	pAcked  int8 // of those, answered

	born    bool
	c       Child
	cDo     Do
	cAlive  bool
	cDisk   Mark
	cWrites int8 // of the parent's writes, how many the child has
	apart   bool // the child did something of its own before it owned anything
	cOwn    int8 // writes the child has done as the owner

	offer, taken, refused bool // messages on their way
	crashes               int8
}

// broken takes one of the protections away, to see that the walk notices.
type broken struct {
	joinUnfrozen, offerUnwritten, serveOffering, takeEarly, noDrain, forgetGiven, takeUnwritten,
	resumeOnSilence bool
}

type step struct {
	name string
	to   world
}

func (w world) serversOfMoving(b broken) (names []string) {
	if w.pAlive && w.parentServes(b) && !w.frozen {
		names = append(names, "parent")
	}
	if w.born && w.cAlive && w.c.Serves() {
		names = append(names, "child")
	}
	return names
}

func (w world) parentServes(b broken) bool {
	return w.p.Serves() || b.serveOffering && w.p.Step == Offering
}

// wrong is what must never be, or nothing.
func (w world) wrong(b broken) string {
	if names := w.serversOfMoving(b); len(names) > 1 {
		return "served by " + strings.Join(names, " and ")
	}
	if w.born && w.c.Step == Owner {
		if w.apart {
			return "the child owns the slots with a history of its own"
		}
		if w.cWrites < w.pAcked {
			return fmt.Sprintf("the child has %d of %d answered writes", w.cWrites, w.pAcked)
		}
	}
	if w.cOwn > 0 && w.pWrites > w.cWrites {
		return "the parent wrote after the child took over"
	}
	return ""
}

func (w world) steps(b broken) (out []step) {
	add := func(name string, change func(*world)) {
		next := w
		change(&next)
		out = append(out, step{name, next})
	}
	parentTold := func(n *world, event Event) {
		if next, do := n.p.On(event); do != Nothing {
			n.p, n.pDo = next, do
		}
	}
	childTold := func(n *world, event Event) {
		if next, do := n.c.On(event); do != Nothing {
			n.c, n.cDo = next, do
		}
	}

	// Clients. A write goes in, is done, and is answered.
	if w.pAlive && w.parentServes(b) && !w.frozen && !w.inside && w.pWrites < maxWrites {
		add("a write comes to the parent", func(n *world) { n.inside = true })
	}
	// The freeze stops the server too, so a queued write is done before or after it.
	if w.inside && !w.frozen {
		add("the parent does the write and answers", func(n *world) { n.inside = false; n.pWrites++; n.pAcked++ })
	}
	if w.born && w.cAlive && w.c.Serves() && w.cOwn < 1 {
		add("the child does a write", func(n *world) { n.cOwn++ })
	}

	// The capture.
	if w.pAlive && !w.frozen && !w.born && w.p.Step == Whole {
		add("the parent is frozen", func(n *world) { n.frozen = true })
	}
	if w.frozen {
		add("the parent is thawed", func(n *world) { n.frozen = false })
	}
	if !w.born && (w.frozen || b.joinUnfrozen || w.pAlive) {
		add("the machine is copied", func(n *world) {
			n.born, n.cAlive = true, true
			n.cWrites = w.pWrites
			// A write in the queue of an unfrozen server is done on both sides,
			// each in its own order.
			n.apart = w.inside && !w.frozen
			n.c = Join(w.frozen || b.joinUnfrozen, true)
			n.cDo = Nothing
		})
	}
	if w.born && w.cAlive && w.c.Step == Following || w.c.Step == Reaching {
		if w.cWrites < w.pWrites {
			add("a write reaches the child", func(n *world) { n.cWrites++ })
		}
	}

	// The parent's side of the split.
	if w.pAlive && w.born && !w.frozen && w.p.Step == Whole && w.p.Mark == Unmarked && w.pDo == Nothing {
		add("the operator asks for the cut", func(n *world) { parentTold(n, Cut) })
	}
	if w.pAlive {
		switch w.pDo {
		case Drain:
			if !w.inside || b.noDrain {
				add("every answer is out", func(n *world) { parentTold(n, Drained) })
			}
			add("the answers take too long", func(n *world) { parentTold(n, NotDrained) })
		case WriteGiven, WriteGone, WriteWhole:
			mark := map[Do]Mark{WriteGiven: Given, WriteGone: Gone, WriteWhole: Unmarked}[w.pDo]
			add("the parent writes "+mark.String(), func(n *world) {
				if !(b.offerUnwritten && mark == Given) {
					n.pDisk = mark
				}
				parentTold(n, Written)
			})
			add("the parent writes "+mark.String()+" and ends", func(n *world) {
				n.pDisk, n.pAlive, n.crashes = mark, false, n.crashes+1
				n.frozen = false
			})
		case Offer:
			if !w.offer {
				add("the parent offers", func(n *world) { n.offer = true })
			}
			if b.resumeOnSilence {
				add("no answer, so the parent goes on", func(n *world) { n.p, n.pDo = Parent{}, Nothing })
			}
		case Redirect:
			add("the parent sends who waits to the child", func(n *world) { parentTold(n, Released) })
		case Resume:
			add("the parent serves who waits", func(n *world) { parentTold(n, Released) })
		case Close:
			add("the parent is done", func(n *world) { n.pDo = Nothing })
		}
	}
	if w.taken && w.pAlive {
		add("taken arrives", func(n *world) { n.taken = false; parentTold(n, SaidTaken) })
		add("taken arrives twice", func(n *world) { parentTold(n, SaidTaken) })
	}
	if w.refused && w.pAlive {
		add("refused arrives", func(n *world) { n.refused = false; parentTold(n, SaidRefused) })
		add("refused arrives twice", func(n *world) { parentTold(n, SaidRefused) })
	}

	// The child's side.
	if w.offer && w.born && w.cAlive {
		add("the offer arrives", func(n *world) { n.offer = false; childTold(n, Offered) })
		add("the offer arrives twice", func(n *world) { childTold(n, Offered) })
	}
	if w.born && w.cAlive {
		switch w.cDo {
		case Reach:
			if w.cWrites == w.pWrites || b.takeEarly {
				add("the child has all writes", func(n *world) { childTold(n, Reached) })
			}
			add("the writes take too long", func(n *world) { childTold(n, NotReached) })
		case Promote:
			add("the child's server is promoted", func(n *world) { childTold(n, Promoted) })
		case WriteTaken:
			add("the child writes taken", func(n *world) {
				if !b.takeUnwritten {
					n.cDisk = Taken
				}
				childTold(n, Written)
			})
			add("the child writes taken and ends", func(n *world) {
				n.cDisk, n.cAlive, n.crashes = Taken, false, n.crashes+1
			})
		case Serve:
			add("the child says taken", func(n *world) { n.taken, n.cDo = true, Nothing })
		case SayRefused:
			add("the child says refused", func(n *world) { n.refused, n.cDo = true, Nothing })
		}
	}

	// What goes wrong around them.
	for name, message := range map[string]func(*world) *bool{
		"the offer":   func(n *world) *bool { return &n.offer },
		"the taken":   func(n *world) *bool { return &n.taken },
		"the refused": func(n *world) *bool { return &n.refused },
	} {
		probe := w
		if *message(&probe) {
			add(name+" is lost", func(n *world) { *message(n) = false })
		}
	}
	if w.crashes < 2 {
		if w.pAlive {
			add("the parent's agent ends", func(n *world) { n.pAlive, n.frozen, n.crashes = false, false, n.crashes+1 })
		}
		if w.born && w.cAlive {
			add("the child's agent ends", func(n *world) { n.cAlive, n.crashes = false, n.crashes+1 })
		}
	}
	if !w.pAlive {
		add("the parent's agent starts again", func(n *world) {
			n.pAlive = true
			disk := n.pDisk
			if b.forgetGiven && disk == Given {
				disk = Unmarked
			}
			n.p, n.pDo = RestartParent(disk)
		})
	}
	if w.born && !w.cAlive {
		add("the child's agent starts again", func(n *world) {
			n.cAlive = true
			n.c, n.cDo = RestartChild(n.cDisk)
		})
	}
	return out
}

// walk goes through every state and gives how many there are, the shortest way
// to a wrong one if there is one, and in how many the split is over.
func walk(b broken) (states int, way []string, why string, over, back int) {
	start := world{pAlive: true}
	type from struct {
		before world
		name   string
	}
	seen := map[world]from{start: {}}
	queue := []world{start}
	for len(queue) > 0 {
		w := queue[0]
		queue = queue[1:]
		if why := w.wrong(b); why != "" {
			for at := w; at != start; at = seen[at].before {
				way = append([]string{seen[at].name}, way...)
			}
			return len(seen), way, why, 0, 0
		}
		if w.p.Step == Over && w.c.Step == Owner {
			over++
		}
		if w.p.Serves() && w.c.Step == Out {
			back++
		}
		for _, next := range w.steps(b) {
			if _, known := seen[next.to]; !known {
				seen[next.to] = from{w, next.name}
				queue = append(queue, next.to)
			}
		}
	}
	return len(seen), nil, "", over, back
}

func TestNoStateHasTwoOwnersOrLosesAWrite(t *testing.T) {
	states, way, why, over, back := walk(broken{})
	if why != "" {
		t.Fatalf("%s, by this way:\n  %s", why, strings.Join(way, "\n  "))
	}
	if over == 0 || back == 0 {
		t.Fatalf("the walk finished a split in %d states and took one back in %d: it proves nothing", over, back)
	}
	t.Logf("%d states; the split is over in %d, taken back in %d", states, over, back)
}

// A split never hangs for good: from every state there is a way on to one
// where somebody serves the slots.
func TestFromEveryStateSomebodyCanServeAgain(t *testing.T) {
	start := world{pAlive: true}
	index := map[world]int{start: 0}
	order := []world{start}
	var before [][]int32
	for at := 0; at < len(order); at++ {
		for _, next := range order[at].steps(broken{}) {
			to, known := index[next.to]
			if !known {
				to = len(order)
				index[next.to] = to
				order = append(order, next.to)
			}
			for len(before) <= to {
				before = append(before, nil)
			}
			before[to] = append(before[to], int32(at))
		}
	}
	reach := make([]bool, len(order))
	var queue []int32
	for at, w := range order {
		if len(w.serversOfMoving(broken{})) > 0 {
			reach[at] = true
			queue = append(queue, int32(at))
		}
	}
	for len(queue) > 0 {
		at := queue[0]
		queue = queue[1:]
		if int(at) >= len(before) {
			continue
		}
		for _, from := range before[at] {
			if !reach[from] {
				reach[from] = true
				queue = append(queue, from)
			}
		}
	}
	for at, ok := range reach {
		if !ok {
			t.Fatalf("nobody can ever serve the slots again from %+v", order[at])
		}
	}
	t.Logf("%d states, all with a way on", len(order))
}

// Each protection is taken away in turn. The walk has to notice every time, or
// it does not look where it should.
func TestTheWalkNoticesEachMissingProtection(t *testing.T) {
	for name, b := range map[string]broken{
		"a copy of a parent that was not frozen joins":      {joinUnfrozen: true},
		"the parent offers what it has not written down":    {offerUnwritten: true},
		"the parent serves while it offers":                 {serveOffering: true},
		"the child takes over before it has every write":    {takeEarly: true},
		"the parent does not wait for answers":              {noDrain: true},
		"the parent forgets what it gave when it restarts":  {forgetGiven: true},
		"the child serves before it has written":            {takeUnwritten: true},
		"the parent goes on when the child does not answer": {resumeOnSilence: true},
	} {
		states, way, why, _, _ := walk(b)
		if why == "" {
			t.Errorf("not noticed in %d states: %s", states, name)
			continue
		}
		t.Logf("%s: %s after %d steps", name, why, len(way))
	}
}
