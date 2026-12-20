---
bump: patch
---

## Upgrading
- The database schema and the notifications Oxbow sends are unchanged, so 1.2 nodes run alongside this release. A 1.2
  node still acts on a control notification's payload, so the protection below holds once every node that listens
  runs this release.

## Fixed
- A cancel, pause or resume notification no longer acts by itself. Postgres checks no permission on NOTIFY, so any role
  that could connect could cancel a running job or pause or resume a queue with one. A node now treats the
  notification only as a prompt: it reads the job's or queue's row and acts on what the row says
  (`cancel_attempted_at` for the attempt it's running; `paused_at`), so the roles that can cancel, pause or resume are
  the roles that can update those rows. A legitimate cancel, pause or resume behaves as before, normally after one indexed read.
  See [least privilege](docs/least-privilege.md).
- A cancel heard for a job mid-fetch applies only to the attempt it was requested for, so a node that later runs a
  retried attempt of that job no longer cancels it.
- A node that's shutting down keeps checking for cancels of the jobs it's draining, on notification, when its listener
  reconnects, and at the cancel poll's interval, rather than stopping its cancel poll as fetching stops.
