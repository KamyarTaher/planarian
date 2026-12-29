# planarian

[![CI](https://github.com/KamyarTaher/planarian/actions/workflows/ci.yml/badge.svg)](https://github.com/KamyarTaher/planarian/actions/workflows/ci.yml)

**Split a running Valkey shard by forking its [Virtax](https://github.com/boxd-sh/virtax) machine. Keep both copies.**
Each serves its own part of the hash space. Clients keep reading and writing while the copy catches up.
Virtax captures memory and disks together, so the shard never has to stream the existing keys into an empty server.
Like the flatworm that gave planarian its name, one becomes two.

## Demo

**[Watch the 2 min 50 s demo on YouTube](https://www.youtube.com/watch?v=LkitnThAQ2A)**
**[Run the live demo](lab/README.md#replay-the-demo)** · [How the handover works](docs/DESIGN.md) · [Raw measurements](results/README.md)

Start with 200,000 keys and 24 clients. Click **Split the busiest shard** in `planarian watch`.
The ring divides, the request stream splits and the judge checks the answers. Then kill an agent mid-split and watch recovery.

| What we checked | Result |
| --- | --- |
| [Fault injection](results/chaos.txt) on Virtax 0.1.26 | **29/29** scored rounds passed. **503,706** requests, **0** consistency faults. 225 writes and additions had no reply. |
| [Four client libraries](results/libraries.txt), three runs with two splits each | **699,757** requests, **0** errors, **0** wrong answers |
| [Bounded handover model](internal/handover/walk_test.go), one split, two writes, two crashes | **1,399,440** reachable states explored |
| [Mutation tests](lab/broken/main.go) | **24/24** missing protections detected |
| [800,000 keys](results/bench.jsonl), median of three quiet runs per method | **2.47 s** vs **3.55 s** for Valkey atomic migration. Median maximum wait **261 ms** vs **604 ms**. |

The trade-off at 800,000 keys is a higher whole-run p99, 14.6 ms vs 2.1 ms. At 50,000 keys Valkey finishes sooner.

### One split

![How two copies of one snapshot become two halves](docs/handover.svg)

```console
$ planarian split
   0.002 s  s1 keeps 8193 slots and gives 8191 to s2
   0.878 s  the machine is captured, and its point is in the pool
   0.880 s  the copy has a disk
   1.398 s  the copy runs, and has the writes since the capture
   1.504 s  the slots are s2's; they were closed for 25.22 ms
```

Usually a fork is thrown away: you try something on the copy and keep the original. Here both are kept, and that is
the hard part. Two machines that remember the same past both believe that they own all the data, both hold the same
clients and the same half-read requests, and both have a file that says so. [docs/DESIGN.md](docs/DESIGN.md) tells how
two halves are made of these two wholes, and what goes wrong otherwise.

## What it is good for

A Valkey shard does its work on one processor. When that is full you split it, and splitting is the part people put off:
half of the keys are copied, one by one or in a stream, by the busiest server you have, while it goes on serving.

![The longest wait of any request while half of the keys move](docs/wait.svg)

That is one run of each with 800,000 keys. Here is the same move of half the slots for three sizes, with keys of 200
bytes, between Virtax machines of the same size on the same server, under the same 24 clients. Each line is the median of
three runs, with the least and the most in brackets; key by key was run once.

| Keys | | Done after, s | Longest wait, ms | p50, ms | p99, ms |
| ---: | --- | ---: | ---: | ---: | ---: |
| 50,000 | **planarian** | 1.06 (1.05 to 1.08) | 142 (118 to 150) | 0.4 | 3.9 |
| 50,000 | Valkey, atomic slot migration | 0.6 (0.54 to 0.66) | 241 (221 to 312) | 0.21 | 1.1 |
| 50,000 | Valkey, key by key | 31.51 | 40 | 0.2 | 1.8 |
| 200,000 | **planarian** | 1.45 (1.29 to 1.58) | 192 (176 to 195) | 0.4 | 6.2 |
| 200,000 | Valkey, atomic slot migration | 1.36 (1.29 to 1.4) | 349 (314 to 421) | 0.2 | 1.2 |
| 200,000 | Valkey, key by key | 34.35 | 21 | 0.21 | 1.7 |
| 800,000 | **planarian** | 2.47 (2.03 to 2.57) | 261 (236 to 274) | 0.41 | 14.6 |
| 800,000 | Valkey, atomic slot migration | 3.55 (3.3 to 3.9) | 604 (598 to 642) | 0.21 | 2.1 |
| 800,000 | Valkey, key by key | 52.94 | 7 | 0.2 | 1.7 |

* **planarian's longest wait is about half of the atomic migration's** (43 to 59%). At 200,000 keys the two are done at
  the same time, with more keys planarian is sooner, with fewer Valkey is.
* Key by key is the gentlest of the three, and by far the slowest: it goes slot by slot, so even few keys take half a
  minute.
* The price is in the last two columns. The agent stands between the clients and the server, which costs every request a
  fifth of a millisecond. And everything waits once, while Virtax captures the machine: that is the one spike in the
  picture, and what p99 shows.
* Valkey's side begins with the second machine already running and in the cluster. planarian makes it on the way.
* All of it ran in a virtual machine within a virtual machine, where page faults, and so the pause of a capture, cost more
  than on a server of your own. [results/](results/README.md) has every line, the noisy ones too.

## How do you know that nothing is lost?

planarian brings a judge. Its clients write down every request and every answer with their times, and afterwards it
checks whether one order of requests can explain the answers. It checks registers with unique writes and reads,
and counters with increments. A repeated counter value or a read that contradicts a completed write fails the check.

* **On real Virtax, with something going wrong**: 29 splits, and in each, at a moment that chance picked, the agent of one
  half was killed (20 times), the operator's program was (3), or somebody else captured the shard and started a machine
  from that (6). 503,706 judged requests, no fault. One further round had no fault injection and was excluded.
  The judge allows a write with no reply to have completed or to have had no effect. The recorded slot counts
  summed to 16,384 and no stray machines or points remained. In 14
  the shard was in two, in 15 it had gone on whole ([every round](results/chaos.txt)).
* **With the clients people use**: go-redis, valkey-go, valkey-py and redis-py used a shard that was split twice, three
  times over, with counters, lists, streams, pipelines and transactions. 699,757 requests, no error, no wrong answer
  (`lab/libraries`).
* **In the rules**: all 1,399,440 states of the bounded single-split model are walked, with messages lost, doubled and late and agents
  ending between any two steps. Never two owners, never a lost write, always a way on.
* **In the tests**: 24 protections are taken out of the program one at a time, and the tests notice all 24
  (`go run ./lab/broken`). The judge itself is held against trying every order, on 60,000 small histories.

In two additional filmed agent restarts, the original shard recovered with the full slot range each time, and the
judge found zero consistency faults. The first run had 19 unanswered requests. The second had two request errors, which
were a fault of the judge: the kill came during its last look at every key, and it did not ask again there. It does now.
[The cause, the proof and the limits of both takes](results/README.md#filmed-runs) are separate from the 29 chaos rounds.

## Should you split at all?

`planarian plan` tries it first. It takes one point of the shard while it serves, and starts copies on a network of their
own. One copy plays the clients, as the newest requests are in its memory. Another plays the shard: as it is, with a
processor more, or with half of the slots. Nothing in the cluster changes.

```console
$ planarian plan -target 100ms
s1 is listened to for 4s
a point of s1 is taken; it goes on as before
[two rounds of the three choices]

s1 now has 6509 requests a second; the question is 1.5 times that, with p99 under 100.0 ms.

CHOICE                       PROCESSORS     AT MOST /s        P99  BEARS IT
leave it as it is                     1          16449   29.26 ms  yes
give it a processor more              2          24781   14.20 ms  yes
split it                              2          32174    7.03 ms  yes

Do this: leave it as it is. It is the least that keeps all but a hundredth of the requests under 100.0 ms.
```

So this one need not be split yet, though it could do twice as much in two halves. When the rounds do not agree, the
command says that it does not know. A few minutes later the same host was busy, and it said so ([both](results/plan.txt)).

## Run it

You need a Virtax 0.1.26 cluster on x86-64, and Go 1.27.

1. `make build` makes `bin/planarian` and the agent, `bin/linux-amd64/planarian-agent`.
2. Put the agent into an image ([Containerfile](Containerfile), one program and nothing else; CI builds it and starts the
   agent in it), push it to a registry that your workers reach, and name it in `cluster.toml`. Then run
   `virtax-install up` again.

   ```toml
   [[cluster.guest_services]]
   name = "planarian"
   image = "registry.example.com/planarian/agent:1"
   command = ["/planarian-agent"]
   hooks = ["before-capture", "after-start-from-point", "after-wake"]
   keeps = "/data/planarian"
   ```

3. With `VIRTAX_API` and `VIRTAX_API_KEY` set as for `vx`:

   ```sh
   planarian up                  # the first shard, with the official Valkey image
   planarian fill -keys 200000   # something to hold
   planarian judge -time 20s &   # clients that check every answer
   planarian split               # two shards
   planarian status
   planarian down                # all of it gone
   ```

   `planarian watch` shows the same on a page at `127.0.0.1:4712`, with a button to split. `planarian split -to WORKER`
   makes the new shard on another worker, which gets its memory from the pool. A shard can also be moved while it serves,
   with `vx machine move`: both were done three times under judged clients ([results](results/two-workers.txt)).

Any client that speaks to a Valkey cluster can use the shards, from a machine on the same Virtax network:
`valkey-cli -c -h ADDRESS`.

**No cluster at hand?** [lab/](lab/README.md) makes one on any Ubuntu 26.04 with KVM, in a virtual machine that uses the
host's own `/usr`. It writes nothing to the host's system, needs 260 MB of disk, and is up in a minute. All figures here
come from it.

## Without Virtax

`make test` runs everything else, with real Valkey servers if there is a `valkey-server` on the `PATH` or in
`VALKEY_SERVER`. `make race` adds the race detector.

| Where | What |
| --- | --- |
| [`internal/handover`](internal/handover/handover.go) | the rules by which the two halves agree, without a socket or a clock, and the walk through all their states |
| [`internal/agent`](internal/agent) | what runs beside each server: the clients' way in, the freeze, the hand-over |
| [`internal/judge`](internal/judge) | the clients that write everything down, and the check |
| [`internal/operate`](internal/operate), [`internal/virtax`](internal/virtax) | what the operator's program does through Virtax's API |
| [`lab`](lab) | a Virtax cluster in a virtual machine, the measurements, the rounds in which something goes wrong |
| [`results`](results) | every line that was measured, those that were left out too |

## What is new here

Everything in this repository was written for the Virtax holiday hackathon, from 29 December 2026 on, but the API
definitions in `proto/virtax`, which are Virtax's own ([THIRD_PARTY.md](THIRD_PARTY.md)).

Machines were forked to get more of them long before: [SnowFlock](https://doi.org/10.1145/1519065.1519067) in 2009, for
workers that share nothing. Live resharding is an old subject too, and copies the data:
[Squall](https://doi.org/10.1145/2723372.2723726), and Valkey's own atomic slot migration, which planarian is measured
against. Among this hackathon's entries, [Cleave](https://github.com/VuBui6667/cleave) divides the clients of a server
whose clients share nothing, and says that a database is not for it. planarian divides the data.

## Limits

One database, no standing replicas, no automatic failover, no password, and shards are not merged again. The whole list
is at the end of [docs/DESIGN.md](docs/DESIGN.md#limits).

[MIT license](LICENSE) for planarian. Virtax API definitions and their generated bindings retain their [Apache 2.0 attribution](THIRD_PARTY.md).
