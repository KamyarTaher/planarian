# What was measured

All of it on 29 December 2026 in [the lab](../lab/README.md): Virtax 0.1.26 and Valkey 9.2.2 in a virtual machine with 6
processors and 7 GiB, on a computer with an Intel i7-11800H and Linux 7.0 that does other work too. The lab's disks and
Virtax's pool are in compressed memory.

| File | What it holds |
| --- | --- |
| `bench.jsonl` | every run of `lab/bench 3`, one line each, also those that `lab/table` leaves out because the host was busy |
| `courses/` | of the last run of planarian and of the atomic migration, the longest wait in each hundredth of a second; `lab/chart` draws two of them |
| `chaos.txt` | every round of `lab/chaos`, as it was printed |
| `libraries.txt` | three runs of `lab/libraries` |
| `plan.txt` | `planarian plan` on a quiet host, and again on a busy one |
| `short.txt` | a split for which the worker had too little memory |
| `capacity.jsonl` | one shard behind the agent and without it |
| `two-workers.txt` | three rounds of `lab/two-workers` |

In the three status tables, guest labels replace the temporary VM addresses. All measurements are unchanged.

The historical chaos script checked that the slot counts summed to 16,384. That check alone cannot detect an
overlap paired with a gap. The current script also compares the sorted slots to the entire range. The original log
is preserved. Only the 29 rounds marked `yes` count, with 225 unanswered writes and additions (`unknown`) included in
503,706. For these operations the judge considers both possible outcomes. The library tests separately check errors and
answers.

In `bench.jsonl`, `took_ms` is how long the move took, `during_ms` the longest that any request waited from its start until
a second after its end, `before_ms` the same for the second and a half before it, and `p50_us` and `p99_us` are of the
whole run of 12 seconds. Waits are counted from when a request was due, so that a slow answer is not hidden by the
requests that it kept back. `stolen_percent` is how much of the processors' time the host took away meanwhile. `faults`
is what the judge found: 0 everywhere. `errors` is 1 to 6 in three of the first runs of `valkey keys`: the judge's
clients did not follow `-ASK` yet, which only that way uses, and counted such a request as an error.

## Filmed runs

The demo starts with 200,000 keys. The judge adds its own keys. The watch page and each terminal scene
start from a fresh shard. The watch split took 1.679 s, including 25.71 ms with the moving slots closed.
The terminal used a separate run. Here are both takes of each experiment, in recording order.

| Scene | Requests recorded | Without reply | Request errors | Consistency faults | Longest wait |
| --- | ---: | ---: | ---: | ---: | ---: |
| Split 1 (shown) | 23,563 | 0 | 0 | 0 | 188.9 ms |
| Split 2 | 23,451 | 0 | 0 | 0 | 351.0 ms |
| Agent restart 1 (shown) | 23,336 | 19 | 0 | 0 | 1,145.5 ms |
| Agent restart 2 | 20,058 | 0 | 2 | 0 | 668.4 ms |

In the first split the moving slots closed for 20.28 ms. In the second they closed for 51.52 ms.
These intervals exclude the pause for capture. After each restart, `planarian mend` left one shard serving all
16,384 slots. Request errors count separately from consistency faults, and the CLI now reports the first one when the
judge finds no fault. "Without reply" counts writes and additions. A read without an answer proves nothing and is in no
count.

### The two request errors of restart 2

They were a fault of the judge, not of the shard. After the load, one of its clients reads all 1,000 keys once more and
adds one to each of 1,000 counters. This last look took a missing answer for a request error, and each of its two loops
stopped at the first one. Two was the most it could report.

1. **The kill came late.** The host was busier than in restart 1. The agent ended 11.0 s after the judge had begun, not
   7.2 s, and the load lasts 9 s.
2. **The first error** was a `GET` whose connection the kill cut.
3. **The second error** was the first `INCR`. The client dialled again at once. Linux closes a dying process's sockets
   newest first, so the agent's listener was still open: the kernel accepted the connection and then reset it. A refused
   connection would have been no error, as the client tries again until the agent is back.

The recording has counts and times but no socket errors, so this is worked out from what there is:

* By its mix of writes, reads and additions, the run holds about 400 of the last look's reads and none of its additions.
* The verdict was out 0.1 s after the kill. Virtax waits 1 s before it starts a guest service again, so no new agent had
  answered.
* `chaos.txt` shows second cuts in the lab too. In rounds 1, 15 and 20, one kill left 16 clients with 20 to 22 writes
  and additions without an answer, and each client had one connection to lose.
* The same judge and agent on Linux 6.8, in containers without Virtax, gave two errors, nothing unanswered and no fault
  in 14 of 14 rounds when the agent ended during the last look with 200 idle connections older than the judge's still to
  close. Without those the second dial was refused in 16 of 16, which left one error.

The judge now asks again, and an addition without an answer counts as it does under load. The same 14 rounds then gave
no error and a whole last look. [A test](../internal/judge/client_test.go) cuts both connections, and fails with the two
errors on the old code.

So restart 2 proves less than restart 1. Its last look stopped before the agent was back, so no answer from after the
restart was judged, and its longest wait is from before the kill. In restart 1 and in the chaos rounds the agents ended
under load, and the judge went on after they were back.

### The other scenes

The performance plot comes from the 800,000-key courses above. Its peaks of 598 ms and 274 ms come from one run
each. The README table reports medians over three quiet runs.

For the planner scene, the first attempt used a two-processor shard capped at two. Virtax rejected the
three-processor trial. The demo now reserves one extra processor at creation. With two processors and a ceiling
of three, the two trials of that option reached 12,180 and 16,637 requests per second. The planner declined to
recommend a change. To repeat that setup use `bash /lab/demo prepare` followed by `bash /lab/demo plan`.
The lab walkthrough uses `prepare plan` for a smaller one-to-two processor comparison.
