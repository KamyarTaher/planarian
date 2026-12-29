package agent

import (
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"strings"

	"planarian/internal/resp"
	"planarian/internal/slots"
)

// nodeID is a machine's id as clients expect a node's: 40 hexadecimal digits.
func nodeID(machine string) string {
	sum := sha1.Sum([]byte(machine))
	return hex.EncodeToString(sum[:])
}

// answerCluster answers CLUSTER, so that every client of a Valkey cluster finds
// its way among the shards.
func (a *Agent) answerCluster(c *resp.Command) []byte {
	if len(c.Args) < 2 {
		return []byte("-ERR wrong number of arguments for 'cluster' command\r\n")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	type shard struct {
		node  slots.Node
		spans []slots.Span
	}
	var shards []shard
	covered := 0
	for _, node := range a.who.Nodes() {
		if owned := a.who.Owned(node.Machine); !owned.Empty() {
			shards = append(shards, shard{node, owned.Spans()})
			covered += owned.Len()
		}
	}
	bulk := func(out []byte, text string) []byte { return resp.AppendBulk(out, []byte(text)) }
	word := strings.ToLower(string(c.Args[1]))
	switch word {
	case "slots":
		var items [][]byte
		for _, s := range shards {
			for _, span := range s.spans {
				item := fmt.Appendf(nil, "*3\r\n:%d\r\n:%d\r\n*4\r\n", span.First, span.Last)
				item = bulk(item, s.node.Address)
				item = fmt.Appendf(item, ":%d\r\n", s.node.Port)
				item = bulk(item, nodeID(s.node.Machine))
				items = append(items, append(item, "*0\r\n"...))
			}
		}
		return append(fmt.Appendf(nil, "*%d\r\n", len(items)), bytes.Join(items, nil)...)
	case "shards":
		out := fmt.Appendf(nil, "*%d\r\n", len(shards))
		for _, s := range shards {
			out = append(out, "*4\r\n"...)
			out = bulk(out, "slots")
			out = fmt.Appendf(out, "*%d\r\n", 2*len(s.spans))
			for _, span := range s.spans {
				out = fmt.Appendf(out, ":%d\r\n:%d\r\n", span.First, span.Last)
			}
			out = bulk(out, "nodes")
			out = append(out, "*1\r\n*14\r\n"...)
			for _, field := range [][2]string{
				{"id", nodeID(s.node.Machine)}, {"ip", s.node.Address}, {"endpoint", s.node.Address}, {"role", "master"}, {"health", "online"},
			} {
				out = bulk(bulk(out, field[0]), field[1])
			}
			out = fmt.Appendf(bulk(out, "port"), ":%d\r\n", s.node.Port)
			out = append(bulk(out, "replication-offset"), ":0\r\n"...)
		}
		return out
	case "nodes":
		var text strings.Builder
		for _, node := range a.who.Nodes() {
			if node.Address == "" {
				continue
			}
			flags := "master"
			if node.Machine == a.self.Machine {
				flags = "myself,master"
			}
			owned := a.who.Owned(node.Machine)
			fmt.Fprintf(&text, "%s %s:%d@%d,,shard-id=%s %s - 0 0 1 connected", nodeID(node.Machine), node.Address, node.Port,
				node.Peer, nodeID("shard "+node.Machine), flags)
			for _, span := range owned.Spans() {
				if span.First == span.Last {
					fmt.Fprintf(&text, " %d", span.First)
				} else {
					fmt.Fprintf(&text, " %d-%d", span.First, span.Last)
				}
			}
			text.WriteByte('\n')
		}
		return bulk(nil, text.String())
	case "info":
		state := "ok"
		if covered < slots.Count {
			state = "fail"
		}
		return bulk(nil, fmt.Sprintf("cluster_enabled:1\r\ncluster_state:%s\r\ncluster_slots_assigned:%d\r\ncluster_slots_ok:%d\r\n"+
			"cluster_slots_pfail:0\r\ncluster_slots_fail:0\r\ncluster_known_nodes:%d\r\ncluster_size:%d\r\n",
			state, covered, covered, len(shards), len(shards)))
	case "myid":
		return bulk(nil, nodeID(a.self.Machine))
	case "myshardid":
		return bulk(nil, nodeID("shard "+a.self.Machine))
	case "keyslot":
		if len(c.Args) == 3 {
			return fmt.Appendf(nil, ":%d\r\n", slots.Of(c.Args[2]))
		}
	}
	return []byte("-ERR this CLUSTER command is not answered by a shard's agent\r\n")
}
