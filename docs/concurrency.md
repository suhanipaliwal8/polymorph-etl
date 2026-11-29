# Concurrency

## What runs in parallel
```
reader (main thread) --> window of batches in flight --> N workers --> ordered commit (main thread)
                                                         |               |
                                              children prefetch,         DLQ append, then
                                              translate, fold,           checkpoint,
                                              transform, MongoDB write   oldest batch first
```
- **Reader:** reads root batches with keyset pagination. This is inherently
  sequential: the next page needs the previous cursor.
- **Workers:** each worker takes a whole batch: it fetches the children of the
  batch, translates types, folds, applies the rules and writes the documents to
  MongoDB. Source queries and MongoDB writes of different batches overlap.
- **Committer:** the main thread takes results strictly in batch order, appends
  the dead letters and saves the checkpoint.

Set it with `settings.workers` (1 to 16, default 1) or `--workers N`.

## Ordered commit
Workers finish in any order, but results are consumed oldest batch first. So:

- A batch is checkpointed only when it **and every earlier batch** are fully
  written to MongoDB (the *commit frontier*). If batch 5 finishes before batch
  4, the checkpoint stays at batch 3 until batch 4 is done.
- Dead letters are appended to the file only by the main thread, in batch
  order, so the file contents always match the checkpointed offset exactly.
- Counters, dead letters and write statistics travel with their batch and are
  merged in order. There is no shared counter, so no locking is needed, and
  the final counts are the same for any number of workers.

## Backpressure
At most `2 * workers` batches are in flight (1 for `workers: 1`). When the
window is full the reader waits for the oldest batch to be committed. Memory
is therefore bounded by about `window * (memory of one batch)`; one batch is
`batch_size` root rows plus all their children. Lower `settings.batch_size` if
families are large.

`workers: 1` is strictly sequential, exactly the behaviour before this phase:
read a batch, write it, checkpoint it, then read the next.

## Same result for any worker count
The documents in MongoDB, the counts in the summary, the rejection samples and
the dead-letter entries (in order) are identical for `workers: 1` and
`workers: 16`. Only the speed differs.

## Failures
- An error in a worker (a failed MongoDB write, a source error) surfaces when
  the committer reaches that batch. Earlier batches are committed, queued
  batches are cancelled, running ones finish, and the error is raised.
- With `on_row_error: fail` the run stops at the first rejected row **in
  order**. That row is recorded in the dead-letter file. Batches after it may
  already have been written by other workers; this is harmless because writes
  are idempotent. With `workers: 1` they are never written.

## Crash safety with several workers
| Crash | MongoDB | Checkpoint | After re-run |
|---|---|---|---|
| after batch N is checkpointed, other workers were already writing N+1.. | contains N+1.. (some or all) | N | N+1.. are repeated; documents already there are reported as unchanged |
| after batch N was written and its dead letters appended, before its checkpoint | same | N-1 | the dead-letter file is cut back to the saved offset; batch N is repeated |

The checkpoint is deliberately conservative: it only ever claims what is
certainly written. MongoDB may hold more.

## Connections
The source engine gets a pool of `workers + 2` connections (not for SQLite,
which always uses its own pool). The MongoDB client is thread-safe and shares
its pool between workers.

## Choosing `workers`
Start with 4 for a remote source or target. Measure with:

```bash
python -m polymorph.demo.concurrency_benchmark --latency-ms 30
python -m polymorph.demo.concurrency_benchmark --latency-ms 0
```
The first simulates a distant database and shows a large speed-up. The second
shows that on a fast local machine the gain is small.

## Limits
- Python's GIL: type translation and transform rules run in one thread at a
  time. Threads help while waiting for databases, not for heavy calculation.
  CPU-bound transforms would need processes.
- Reading root rows stays sequential.
- Head-of-line blocking: one slow batch holds back the checkpoint (not the
  workers) until it finishes.
- Up to 16 workers.