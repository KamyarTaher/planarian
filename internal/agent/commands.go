package agent

import (
	"bytes"
	"errors"
	"strconv"

	"planarian/internal/resp"
	"planarian/internal/slots"
	"planarian/internal/valkey"
)

// spec is what the server says of one of its commands.
type spec struct {
	first, last, step int
	movable           bool
	blocking          bool
	readonly          bool
	sub               map[string]*spec
}

// commands is every command the server has, by its name in lower case.
type commands map[string]*spec

func readCommands(conn *valkey.Conn) (commands, error) {
	value, err := conn.Do("COMMAND")
	if err != nil {
		return nil, err
	}
	all := commands{}
	for _, item := range value.Items {
		name, s := readSpec(item)
		if s != nil {
			all[name] = s
		}
	}
	if len(all) < 100 {
		return nil, errors.New("the server lists too few commands")
	}
	return all, nil
}

func readSpec(item resp.Value) (string, *spec) {
	if len(item.Items) < 6 {
		return "", nil
	}
	s := &spec{
		first: int(item.Items[3].Int),
		last:  int(item.Items[4].Int),
		step:  int(item.Items[5].Int),
	}
	for _, flag := range item.Items[2].Items {
		switch flag.Text {
		case "movablekeys":
			s.movable = true
		case "blocking":
			s.blocking = true
		case "readonly":
			s.readonly = true
		}
	}
	if len(item.Items) > 9 && len(item.Items[9].Items) > 0 {
		s.sub = map[string]*spec{}
		for _, below := range item.Items[9].Items {
			name, sub := readSpec(below)
			if _, word, ok := bytes.Cut([]byte(name), []byte("|")); ok && sub != nil {
				s.sub[string(word)] = sub
			}
		}
	}
	return item.Items[0].Text, s
}

// How many keys these take stands in a word of their own, at this place.
var counted = map[string]int{
	"eval": 2, "evalsha": 2, "eval_ro": 2, "evalsha_ro": 2, "fcall": 2, "fcall_ro": 2,
	"zunion": 1, "zinter": 1, "zdiff": 1, "sintercard": 1, "zintercard": 1, "lmpop": 1, "zmpop": 1,
	"blmpop": 2, "bzmpop": 2,
}

var errCrossSlot = errors.New("CROSSSLOT Keys in request don't hash to the same slot")

// slotOf is the slot of a command's keys, or -1 when it has none. ask is for
// the few commands whose keys only the server can tell.
func slotOf(name []byte, s *spec, c *resp.Command, ask func(*resp.Command) ([][]byte, error)) (int, error) {
	args := c.Args
	if s.sub != nil && len(args) > 1 {
		var buf [32]byte
		below := s.sub[string((&resp.Command{Args: args[1:]}).Name(buf[:0]))]
		if below == nil {
			return -1, nil
		}
		s = below
	}
	if s.movable {
		if at, ok := counted[string(name)]; ok && at < len(args) {
			n, err := strconv.Atoi(string(args[at]))
			if err != nil || n < 0 || at+1+n > len(args) {
				// The server says better than we can what is wrong with it.
				return -1, nil
			}
			return same(args[at+1 : at+1+n])
		}
		keys, err := ask(c)
		if err != nil {
			return -1, err
		}
		return same(keys)
	}
	if s.first <= 0 || s.first >= len(args) {
		return -1, nil
	}
	last := s.last
	if last < 0 {
		last += len(args)
	}
	slot := -1
	for at := s.first; at <= last && at < len(args); at += max(s.step, 1) {
		one := int(slots.Of(args[at]))
		if slot >= 0 && one != slot {
			return -1, errCrossSlot
		}
		slot = one
	}
	return slot, nil
}

func same(keys [][]byte) (int, error) {
	slot := -1
	for _, key := range keys {
		one := int(slots.Of(key))
		if slot >= 0 && one != slot {
			return -1, errCrossSlot
		}
		slot = one
	}
	return slot, nil
}

// These would change what the agent relies on: who the server follows, what it
// holds back, where it writes.
var refused = map[string]bool{
	"replicaof": true, "slaveof": true, "psync": true, "sync": true, "replconf": true, "failover": true,
	"shutdown": true, "debug": true, "swapdb": true, "module": true, "migrate": true, "restore-asking": true,
	"monitor": true, "reset": true,
}

// Of these commands, clients may use the forms that begin with one of these
// words. CLIENT TRACKING is not among them: what the server says of its own
// accord would lie with the agent until the client's next request.
var words = map[string]map[string]bool{
	"client": {
		"id": true, "info": true, "list": true, "setname": true, "getname": true, "setinfo": true, "no-evict": true,
		"no-touch": true, "capa": true, "help": true,
	},
	"config": {"get": true, "help": true},
	"acl":    {"whoami": true, "cat": true, "genpass": true, "help": true},
}
