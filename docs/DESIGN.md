# How planarian works

A Virtax point gives you two of a machine. For a database that is a problem before it is a help: both copies believe
that they own all the data, both hold the same clients, the same half-read requests and the same file with their name in
it. planarian's work is to make two halves out of these two wholes, while clients go on writing, so that no request is
lost, done twice or answered from the wrong half.

## The parts

```
 clients                                machine of shard s1                        machine of shard s2 (a fork of s1)
 any Valkey     ─── RESP, port 6379 ──► planarian-agent ── unix socket ──► valkey   planarian-agent ──► valkey
 cluster client                         │  gate: which slots are mine      server   ▲                   server
                                        │  freeze, follow, hand over                │
                                        └── port 6390, every question with a MAC ───┘
 planarian (operator) ── Virtax control API: capture, copy disk, create from point, call guest service
```

* **`valkey-server`** is the official image, unchanged and not in cluster mode. It listens on a unix socket alone.
* **`planarian-agent`** is a Virtax guest service. It takes the clients' connections, answers `CLUSTER` like a node of a
  Valkey cluster, and sends `MOVED` for slots of other shards, so the usual cluster clients work.
* **`planarian`** is the operator's program. It keeps no state. What there is to know is in Virtax's labels and with the
  agents, so it can be killed at any point. `planarian mend` clears away what was left lying then: it removes a machine
  only once the shard that was to be split says that this split was not cut and never will be.

## A split, step by step

1. **Prepare.** The agent picks the slots to give away, so that both halves get the same load (it counts requests by
   slot). The plan stays in its memory, and that is enough: the copy will have the same memory.
2. **Freeze.** Virtax calls the guest service's `before-capture` hook. The agent holds every request back, tells the
   server `CLIENT PAUSE ... WRITE`, and notes where the server is in its history of writes.
3. **Capture.** Virtax takes the point. The copy is started from it beside the parent, where all of the memory is, or with
   `planarian split -to WORKER` on another worker, which gets the memory from the pool first.
4. **Which one am I?** Both machines go on from the same instruction. Virtax writes a page into each machine's memory
   before its processors run: the original finds one *resume* more on it, the copy another *sequence*. The agent leaves
   the freeze only through one of these two doors, so there is no moment in which a copy acts as the original. The
   original thaws and serves on.
5. **Join.** The copy drops the clients it was born with, checks that its server is exactly where it was frozen, and in the
   same transaction has it follow the parent (`MULTI`, `INFO`, `REPLICAOF`, `EXEC`). Both servers have the same
   replication id and offset, so Valkey's partial resynchronization gives the copy the writes since the capture, and
   nothing else is sent. A full copy of the data is refused.
6. **Warm up.** Each page a copy writes for the first time is a fault and a copy. As many clients as the parent had come
   and go, and the newest reads, which are in the copy's memory, are done once more. The parent still serves everything.
7. **Hand over.** The parent closes the moving slots, waits for the answers that are out, and offers the slots with the
   offset that the child has to reach. The child reaches it, stops following, writes down that the slots are its own, and
   serves. The parent sends whoever waited to the child.
8. **Tidy.** Each half deletes the keys of the other in the background, with a tenth of its server's time. Until then
   `SCAN` and `KEYS` leave them out; `DBSIZE` still counts them.

## Who owns a slot

The right to serve the moving slots is one token.

* The parent writes down that it *may* have given it away, while it still serves (one flush of the disk). An agent that
  starts again and reads that asks the child before it serves one of these slots.
* The child writes down that it has it before it serves the first request (one flush).
* A child that refuses never takes the token later, and one that starts again refuses whatever it is offered.

So the token is with the parent, with the child, or on its way, and nobody serves while it is on its way. There is no
third party that decides, and no time limit that safety rests on.

These rules are in one file without a socket, a lock or a clock,
[`internal/handover/handover.go`](../internal/handover/handover.go). The agent runs that file, and
[`walk_test.go`](../internal/handover/walk_test.go) goes through **all 1,399,440 states** that the two sides can reach
with two writes and two crashes: messages lost, doubled and late, agents ending between any two steps, the capture and
writes at any time. In each it checks that at most one side serves, that whoever takes over has every answered write,
and that from every state there is a way back to one in which somebody serves.

The walk was not decoration. It found that writing a refusal down is needless, so that step is gone. And when I moved the
parent's disk write out of the time in which the slots are closed, it found in thirteen steps how an agent that starts
again could offer the slots while the server still had a write of the agent before it. That is what the step
`Recovering` is for.

Each of eight protections is then taken away in turn, and the walk must notice: a copy that was not frozen joins, the
parent offers what it has not written down, it serves while it offers, the child takes over too early, and so on. It
notices all eight.

The walk knows one split. What a second split can do to the end of the first it cannot see; that case is in the table
below, with a test of its own.

## What goes wrong with a copied database

This is the list I wish I had had. Each line but two is a test in [`internal/agent`](../internal/agent). The second shows
only in a real capture, and there the judge's clients look for it. The last is one in
[`internal/operate`](../internal/operate).

| What happens | Why | What planarian does |
| --- | --- | --- |
| Two owners | The copy's memory and disk say it owns everything | Ownership is bound to the machine's id. A copy wakes up owning nothing |
| A request is done in both halves | Requests were in socket buffers when the machine was captured | The server is paused for writes, and the copy kills its inherited clients before it lets go |
| The histories drift apart and nobody notices | A server deletes expired keys and makes room by itself. The copy then has an offset of its own under the parent's replication id, and a partial resynchronization skips that many bytes of the parent's writes | `CLIENT PAUSE` stops both. The offset is compared in the transaction in which the server begins to follow |
| The same through a ping | A primary with a replica pings it every ten seconds through the same stream, paused or not | The same comparison |
| The pause ends by itself | It has a limit on the clock, and a copy may start long after the capture | The limit is a day, and a copy of an older point is turned away |
| Everything is copied after all | A server keeps a backlog only once it has had a replica | The agent is a replica for an instant while the data set is empty. A full copy ends the split |
| A copy made for a backup answers clients | It has the same config, name and record | It is no part of any split, so it stays closed |
| A blocked `BLPOP` sleeps on in the wrong half | The slot left while the client waited | The wait is ended, and the client is sent to the new half |
| An `EXEC` of slots that went | The commands were queued before | It is discarded and answered with `MOVED` |
| The agent restarts in the middle | | It reads its record and asks the other half |
| The server ends, and init starts another | It has its data from the disk, and nothing of what the agent had set in the first one: no backlog, so no split | The agent ends too, and begins as in every start |
| The new half is split again before the first one has heard its answer | Its record is about the next split already, and "I know of no such split" would give the slots back to the first | It keeps for ever by which split it was born |
| Somebody captures the shard while it hands slots over | A Virtax hook cannot refuse a capture. The copy would go on with the hand-over that it finds in its memory | The capture is put off for the few hundredths of a second, and what runs in a copy ends when it sees that it is one |
| A second split begins while the first one's keys are still being deleted | The clean-up works with the slots of before, and the copy has the same clean-up running in its memory | It starts over until what it worked with is still true at its end |
| There is no room for the copy | Virtax calls the start off if the worker has less memory free than the machine may take | The split ends within a second with Virtax's reason, and the shard goes on whole |

The last four came late. The lab found the fourth when it ran out of memory: the operator's program waited for a machine
that would never start. The other three had passed every test there was. They came out of reading the finished code once
more as if it were somebody else's. Each has its test now, and [`lab/broken`](../lab/broken/main.go) takes twenty-four
protections out of the program, one at a time, to see that the tests notice each.

## What the agent costs

Every request passes through the agent. One goroutine serves one client. It takes whatever that client has sent, lets it
through the gate as one batch, and passes the answers back; a client that sends one request at a time has batches of one.
The gate is one atomic counter for each slot and one pointer to a table that never changes, so passing it takes no lock.
A client that does not read its answers gets them from memory later, up to 256 MiB.

With 64 clients that send one request after another, one shard on two processors does as much behind the agent as the
same server does without it: 29,900 to 31,700 requests a second against 29,000 to 30,900, three runs each
([lines](../results/capacity.jsonl)). The server is the bottleneck there. With little to do, a request takes about 0.4 ms
instead of 0.2 ms: that is the way through one more process and back, in a virtual machine within a virtual machine.

## What it takes from Virtax

| Virtax | Used for |
| --- | --- |
| Point | the new half's memory: data set, the server's own state, the plan, the recorded requests, all from one instant, on any worker that shares the pool |
| Disk copy | the new half's append-only file and record, from the same instant |
| Guest service and its hooks | the freeze before a capture, the news of being another machine, the way in for the operator |
| The page the VMM writes at a start | knowing which of the two one is, without asking anybody |
| Network | the shards' private network, and one of its own for each rehearsal |
| Resize | giving a rehearsal one processor more |
| `CalledOff` of a machine | ending a split at once when there is no room for the copy |
| Labels | the operator's only memory |

Virtax itself is the released 0.1.26, not changed.

## Trying it first

`planarian plan` answers whether a shard needs a processor more, a split, or nothing. It has the agent record the newest
requests, takes one point, and starts copies on a network of their own. One copy plays the clients: it has the recorded
requests in its memory, as they were in the point. Another plays the shard, as it is, with one processor more, or with
only the slots that a half would have. Every trial begins from the same instant, the order is turned round from one
round to the next, and the first pass is not counted. If the rounds do not agree within 35 percent there is no advice.

## Limits

* One database (`SELECT 0`), as in a Valkey cluster before version 9.
* A shard has one machine. There are no standing replicas and no automatic failover. A Virtax worker that is lost takes
  its shards with it until it is back.
* A server that crashes loses up to a second of writes, as anywhere with `appendfsync everysec`. A split does not: it
  hands over what was answered, whether it is on the disk yet or not.
* A split needs as much free memory on the worker as the machine may take, although the two share most of it at first.
  That is Virtax's rule for every start.
* Shards are split and never merged. Memory comes back as the other half's keys are deleted, but a server's heap is not
  packed again unless its own defragmentation is on.
* A point that is kept as a backup starts as a machine that serves nothing. There is no command yet that makes a shard of
  it.
* `PUBLISH` reaches the subscribers of the same shard only. Sharded channels go with their slot: who listens to one is
  cut off as it goes, and is sent to the new shard when they come again.
* Scripts have to name their keys, as in a Valkey cluster.
* There is no password. A shard is open to whoever is on its Virtax network, and the writes since the capture cross that
  network as they are.
* What would pull the ground from under the agent is refused: `CONFIG SET`, `ACL SETUSER`, `CLIENT PAUSE`, `KILL` and
  `TRACKING`, `REPLICAOF`, `SHUTDOWN`, `DEBUG`, `MODULE`, `MIGRATE`, `MONITOR`, `SWAPDB`, `RESET`.
