# 3. Directory sync is part of every durable file operation

Status: accepted

## Context

Syncing a file makes its contents durable, but not its name. A newly created log or table, a rename of `CURRENT`, or a removal only becomes durable once the directory itself is synced. Skipping this is a classic way to lose data that looked committed: after a crash, the new manifest's contents may be on disk while `CURRENT` still names the old one, or a table the manifest lists may have no directory entry.

## Decision

The engine calls `FS.SyncDir` after it:

- creates a new write-ahead log, before writing to it;
- finishes a flush or compaction, before the manifest edit that references the new tables;
- writes a new manifest, before pointing `CURRENT` at it;
- renames the temporary file over `CURRENT`.

Removals are not followed by a directory sync. A removed file that reappears after a crash is unreferenced, and `Open` deletes it.

`FaultFS` models directory durability separately from file contents: creates, renames and removes reach the durable namespace only on `SyncDir`, so the crash tests fail if any of the syncs above is missing.

On Windows, `vfs.Default().SyncDir` does nothing. Go cannot open a directory with write access there, so there is no portable way to flush it. NTFS journals metadata changes and commits them on its own schedule.

## Consequences

- The crash test exercises every directory sync as a crash point, and removing any of them makes it fail.
- On Linux and macOS the default filesystem gives the full guarantee. On Windows a power loss can still lose the last rename or create; a process crash cannot, since the change is already in the OS.
