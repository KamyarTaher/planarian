// Package handover has the rules by which a split's two halves agree who owns
// the slots that move. There is no socket, lock or clock in it: each side is
// told what happened and says what to do next, one thing at a time. The agent
// does those things; the test walks every state the two can reach.
//
// The right to serve the moving slots is one token. The parent has it. While it
// still serves them it writes down that it may have given the token away: an
// agent that starts again and reads that asks the child before it serves one of
// those slots. Then it closes them, waits for the last answers, and offers the
// token. The child writes down that it has taken it before it serves the first
// request. So the token is with the parent, or with the child, or on its way,
// and nobody serves while it is on its way. All the writing the parent has to
// do is done before the slots close or after they are open again.
//
// A refusal is not written down. A child that has refused refuses again, and
// one that starts again refuses whatever it is offered, as it follows nobody:
// it can take the slots only in the life in which it was copied.
package handover

// Mark is what a side has written down of a split. It outlives the agent.
type Mark uint8

const (
	// Unmarked: nothing is written.
	Unmarked Mark = iota
	// Given: the parent may have given the slots away. Only the child knows.
	Given
	// Gone: the child has said that it has them.
	Gone
	// Taken: the child has them.
	Taken
)

func (m Mark) String() string {
	return [...]string{"unmarked", "given", "gone", "taken"}[m]
}

// Event is something that happened to a side.
type Event uint8

const (
	// Cut asks the parent to hand the slots over.
	Cut Event = iota
	// Drained: every request for the slots that the parent let through has
	// its answer.
	Drained
	// NotDrained: that took too long.
	NotDrained
	// Written: what was to be written is on the disk.
	Written
	// SaidTaken and SaidRefused are the child's answers to an offer.
	SaidTaken
	SaidRefused
	// NoAnswer: no answer came to an offer in time.
	NoAnswer
	// Offered: the parent offers the child the slots.
	Offered
	// Reached: the child has every write the parent had when it stopped.
	Reached
	// NotReached: that took too long.
	NotReached
	// Promoted: the child's server takes writes of its own.
	Promoted
	// Released: who waited for the slots has been let go, here or to the
	// child.
	Released
)

// Do is what a side does next.
type Do uint8

const (
	// Nothing is to be done.
	Nothing Do = iota
	// Drain: let no request for the slots through and wait for the answers of
	// those that were.
	Drain
	// WriteGiven, WriteGone, WriteTaken and WriteWhole put the mark on the
	// disk, WriteWhole by taking it off.
	WriteGiven
	WriteGone
	WriteTaken
	WriteWhole
	// Offer the slots to the child.
	Offer
	// Resume: serve the slots again, whoever waits for them first.
	Resume
	// Redirect: send whoever waits for the slots, or asks, to the child.
	Redirect
	// Reach: wait until every write of the parent's is here.
	Reach
	// Promote: follow the parent no more.
	Promote
	// Serve the slots and say so.
	Serve
	// SayRefused tells the parent that the child does not take them.
	SayRefused
	// Close: there is no more to do.
	Close
)

// Parent is the half that has the slots at first.
type Parent struct {
	Step ParentStep
	Mark Mark
}

// ParentStep is where the parent is in a split.
type ParentStep uint8

const (
	// Whole: it serves all its slots.
	Whole ParentStep = iota
	// Marking: it writes that it may give them away, and still serves them.
	Marking
	// Holding: requests for the moving slots wait.
	Holding
	// Offering: it has given them away, and asks the child until it answers.
	Offering
	// Closing: the child has them, and the parent writes that down.
	Closing
	// Over: they are the child's.
	Over
	// Lifting: the child does not have them and never will. The parent serves
	// them again, and takes its mark off.
	Lifting
	// Recovering: its agent has started again and does not know whether it had
	// offered them. It waits for whatever the agent before it had still under
	// way with the server, and then offers.
	Recovering
)

// Serves says whether the parent may serve the moving slots.
func (p Parent) Serves() bool {
	return p.Step == Whole || p.Step == Marking || p.Step == Lifting
}

// RestartParent is the parent after its agent ended and started again, with
// what it had written down.
func RestartParent(mark Mark) (Parent, Do) {
	switch mark {
	case Given:
		return Parent{Recovering, Given}, Drain
	case Gone:
		return Parent{Over, Gone}, Close
	default:
		return Parent{}, Nothing
	}
}

// On is the parent once an event has happened, and what it does next. An event
// that means nothing where the parent is changes nothing: it answers Nothing,
// and what the parent was about to do is still to be done.
func (p Parent) On(event Event) (Parent, Do) {
	switch {
	case p.Step == Whole && event == Cut:
		p.Step = Marking
		return p, WriteGiven
	case p.Step == Marking && event == Written:
		p.Step, p.Mark = Holding, Given
		return p, Drain
	case p.Step == Holding && event == Drained:
		p.Step = Offering
		return p, Offer
	case p.Step == Recovering && event == Drained:
		p.Step = Offering
		return p, Offer
	case p.Step == Recovering && event == NotDrained:
		return p, Drain
	case p.Step == Holding && event == NotDrained:
		// It has offered nothing, so nobody else can have them.
		p.Step = Lifting
		return p, Resume
	case p.Step == Offering && event == NoAnswer:
		return p, Offer
	case p.Step == Offering && event == SaidTaken:
		p.Step, p.Mark = Closing, Gone
		return p, Redirect
	case p.Step == Offering && event == SaidRefused:
		p.Step = Lifting
		return p, Resume
	case p.Step == Closing && event == Released:
		return p, WriteGone
	case p.Step == Closing && event == Written:
		p.Step = Over
		return p, Close
	case p.Step == Lifting && event == Released:
		return p, WriteWhole
	case p.Step == Lifting && event == Written:
		p.Step, p.Mark = Whole, Unmarked
		return p, Close
	}
	return p, Nothing
}

// Child is the half that gets the slots.
type Child struct {
	Step ChildStep
	Mark Mark
}

// ChildStep is where the child is in a split.
type ChildStep uint8

const (
	// Stranger: it has no part in the split, or no longer.
	Stranger ChildStep = iota
	// Following: it gets every write of the parent's.
	Following
	// Reaching: it has been offered the slots and waits for the last writes.
	Reaching
	// Promoting: its server becomes one that takes writes.
	Promoting
	// Taking: it writes that the slots are its own.
	Taking
	// Owner: it serves them.
	Owner
	// Out: it has refused them.
	Out
)

// Serves says whether the child may serve the moving slots.
func (c Child) Serves() bool { return c.Step == Owner && c.Mark == Taken }

// Join is the copy of the parent's machine as it comes to life. It follows the
// parent only if its memory says that the parent was frozen for this split
// when it was copied, and if nothing has been written since.
func Join(frozenForIt, untouched bool) Child {
	if frozenForIt && untouched {
		return Child{Step: Following}
	}
	return Child{Step: Stranger}
}

// RestartChild is the child after its agent ended and started again, with what
// it had written down. One that had written nothing cannot follow again: what
// its server did meanwhile is not known.
func RestartChild(mark Mark) (Child, Do) {
	if mark == Taken {
		return Child{Owner, Taken}, Serve
	}
	return Child{}, Nothing
}

// On is the child once an event has happened, and what it does next. As with
// the parent, Nothing calls nothing off.
func (c Child) On(event Event) (Child, Do) {
	switch {
	case event == Offered && c.Step == Owner:
		return c, Serve
	case event == Offered && c.Step == Out:
		return c, SayRefused
	case event == Offered && c.Step == Following:
		c.Step = Reaching
		return c, Reach
	case event == Offered && c.Step == Stranger:
		c.Step = Out
		return c, SayRefused
	case event == Reached && c.Step == Reaching:
		c.Step = Promoting
		return c, Promote
	case event == NotReached && c.Step == Reaching:
		c.Step = Out
		return c, SayRefused
	case event == Promoted && c.Step == Promoting:
		c.Step = Taking
		return c, WriteTaken
	case event == Written && c.Step == Taking:
		c.Step, c.Mark = Owner, Taken
		return c, Serve
	}
	return c, Nothing
}
