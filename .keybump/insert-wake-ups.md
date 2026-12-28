---
bump: patch
---

## Upgrading
- The database schema and the notifications Oxbow sends are unchanged, so 1.2 nodes run alongside this release.
- Every insert in your transaction now sends its wake-up NOTIFY. Postgres commits transactions that NOTIFY one at
  a time, so many concurrent inserting transactions commit more slowly than before; putting jobs in one transaction
  with `InsertManyAsync` avoids that ([benchmarks](docs/benchmarks.md#reading-them)). Inserts without a connection,
  in Oxbow's own transactions, still coalesce their NOTIFYs.

## Fixed
- A queued job starts at once rather than sometimes waiting for the queue's poll (`FetchPollInterval`, 1 s). A
  process sent at most one wake-up per queue per fetch cooldown, decided as each job was inserted rather than as it
  committed, so a job that committed after the queue's fetch, or right after a rolled-back insert, had no wake-up of
  its own. Inserts in your transaction (passed, ambient or EF Core) now always notify, and inserts in Oxbow's own
  transactions that are held back send a trailing NOTIFY once they commit. A job still waits for the poll if its
  wake-up can't be sent: on your connection without a transaction, the insert and its NOTIFY are two commands, so a
  crash or cancellation between them ([transactional enqueue](docs/transactional-enqueue.md)); in Oxbow's own
  transaction, a trailing NOTIFY that fails, or a process that exits before sending it.
