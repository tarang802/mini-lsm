# 1. The default sync policy is `always`

Status: accepted

## Context

A write is acknowledged when `Put` or `Delete` returns. What the caller can assume after that depends on when the write-ahead log is synced. The engine offers three policies:

- `always`: sync the log before acknowledging. Writers that arrive while a sync is in progress are grouped into the next log write and share its sync.
- `batch`: writers wait for a shared sync that runs at most once per `GroupCommitInterval` (2 ms by default). Acknowledged writes are durable, like `always`; the difference is that one sync covers more writes at the cost of up to one interval of extra latency.
- `none`: never sync on the write path. A crash can lose recently acknowledged writes. What survives is always a prefix of the acknowledged writes, because each log is synced before the next one is started and replay stops at the first bad record.

Syncing costs a device flush per write group. On a single writer that caps throughput at the device's flush rate (see `docs/results.md`, "Write throughput by sync policy").

## Decision

The zero value of `Options.SyncPolicy` is `SyncAlways`.

## Consequences

- An acknowledged write survives a process crash or power loss without the caller doing anything. The crash test (`TestCrashAtEveryWriteAndSync`) checks this at every write and sync call.
- Single-writer throughput is bound by sync latency. Concurrent writers recover most of the difference through group commit; applications that can tolerate losing a short window of writes can choose `none` explicitly, and get a prefix guarantee that `TestCrashWithSyncNoneRecoversAPrefix` checks.
- Choosing the safe default means a slow first benchmark is the most likely complaint. The README states each policy's guarantee next to the option so the trade-off is visible.
