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
is preserved. Only the 29 rounds marked `yes` count, with 225 unanswered operations (`unknown`) included in 503,706.
For these operations the judge considers both possible outcomes. The library tests separately check errors and answers.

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
16,384 slots. Request errors count separately from consistency faults. We did not capture the cause of the two
errors. The CLI now reports the first request error when the judge finds no consistency fault.

The performance plot comes from the 800,000-key courses above. Its peaks of 598 ms and 274 ms come from one run
each. The README table reports medians over three quiet runs.

For the planner scene, the first attempt used a two-processor shard capped at two. Virtax rejected the
three-processor trial. The demo now reserves one extra processor at creation. With two processors and a ceiling
of three, the two trials of that option reached 12,180 and 16,637 requests per second. The planner declined to
recommend a change. To repeat that setup use `bash /lab/demo prepare` followed by `bash /lab/demo plan`.
The lab walkthrough uses `prepare plan` for a smaller one-to-two processor comparison.
