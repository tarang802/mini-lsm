# mini-lsm

An embedded key-value storage engine for Go, built the way LevelDB and RocksDB are: a write-ahead log, a skip-list memtable, immutable sorted tables (SSTables) with Bloom filters, leveled or size-tiered compaction, and a manifest that is swapped atomically. Standard library only.

It is built to survive a crash at any instruction. The test suite crashes it at every write and sync call it makes, reboots the simulated disk, and checks that no acknowledged write is lost and no deleted key comes back.

```go
db, err := lsm.Open("data", nil) // defaults: SyncAlways, leveled compaction
if err != nil {
	log.Fatal(err)
}
defer db.Close()

db.Put([]byte("apple"), []byte("red"))
v, err := db.Get([]byte("apple")) // "red"
db.Delete([]byte("apple"))
_, err = db.Get([]byte("apple")) // lsm.ErrNotFound

snap := db.Snapshot() // a consistent view; compaction keeps what it can see
defer snap.Release()

it := db.NewIterator([]byte("a"), []byte("m")) // keys in [a, m)
for it.First(); it.Valid(); it.Next() {
	fmt.Printf("%s=%s\n", it.Key(), it.Value())
}
it.Close()
```

```
go get github.com/tarang802/mini-lsm
```

Requires Go 1.22 or later.

## Durability

`Options.SyncPolicy` decides when the write-ahead log is synced, and so what an acknowledged write means:

| Policy | Acknowledged when | After a crash |
|---|---|---|
| `SyncAlways` (default) | its log record is synced. Concurrent writers share one sync. | Every acknowledged write is present. |
| `SyncBatch` | the next shared sync completes; syncs run at most once per `GroupCommitInterval` (2 ms). | Every acknowledged write is present. |
| `SyncNone` | its record is written to the log, without a sync. | The state as of some prefix of the acknowledged writes: recent writes may be lost, but nothing is reordered or partly applied. |

Under every policy the log is synced when it is retired and on `Close`. See [ADR 1](docs/adr/0001-default-fsync-policy.md) for why `SyncAlways` is the default.

## Guarantees and the tests that check them

| Guarantee | Test |
|---|---|
| Under `SyncAlways`, no acknowledged write is lost when the process crashes at any write or sync call. | `TestCrashAtEveryWriteAndSync` runs a workload of puts, deletes, flushes and compactions once per write and sync call (about 900 crash points per policy), crashing at that call, then reboots with and without unsynced data and compares the recovered contents with the acknowledged writes. |
| A log truncated or corrupted at any byte of its last record recovers exactly the complete records before it. | `internal/wal`: `TestTornTailAtEveryOffset`, `TestCorruptLastRecordAtEveryByte` |
| A corrupted SSTable block is detected. | `internal/sstable`: `TestCorruptBlockIsDetected`, `TestCorruptMetadataFailsOpen`; `TestCorruptTableIsReportedByGet` |
| Deleted keys never reappear. | `TestDeletedKeysNeverReappear` |
| Compaction does not change the logical contents. | `TestCompactionPreservesContents` |
| Iterators see a consistent snapshot. | `TestIteratorSeesConsistentSnapshot` |
| Bloom filters never produce false negatives. | `internal/bloom`: `TestNoFalseNegatives` |

On top of those:

- **Model-based test.** `TestModel` generates random sequences of put, delete, get, scan, flush, compact, snapshot, clean reopen and crash-and-reopen (crashing between calls or at a random later write or sync), and checks every result against a plain map that models the chosen sync policy. It prints the seed on failure: `go test -run TestModel -seed=N`. `-seeds` and `-ops` widen a run.
- **Write stalls.** `TestWritersStallWhenFlushFallsBehind` and `TestLevel0BacklogThrottlesWriters` check that writers are slowed and then blocked, with memory bounded, when flushing or compaction falls behind.
- **Fuzzing.** The log record, block entry, table and manifest decoders have fuzz targets, which CI runs for a fixed time on every push.
- **Disk full.** `TestDiskFull` fills the simulated disk mid-workload and checks that every acknowledged write survives.

All of this runs against `vfs.FaultFS`, an in-memory filesystem that tracks written and synced bytes separately, tracks the directory namespace as of the last directory sync, and can crash at the Nth write or sync (landing only a prefix of a torn write), crash immediately, or fail writes with "disk full".

## How it works

```
Put/Delete ─► log (append, checksum, sync per policy) ─► memtable (skip list)
                                                            │ full
                                         frozen memtable ─► flush ─► L0 table
Manifest: log of tables added and removed; CURRENT names the live manifest

Get: memtable ─► frozen memtables ─► L0 newest first ─► one table per deeper level,
     skipping tables whose key range or Bloom filter excludes the key
Compaction: merge inputs ─► write new tables ─► one manifest edit ─► delete inputs once unreferenced
```

**Write path.** A single commit goroutine collects every waiting write into a group, assigns sequence numbers, appends the group to the log in one write, syncs according to the policy, and then applies it to the memtable. When the memtable reaches `MemtableSize` it is frozen, the log is synced and a new log is started, and the frozen memtable is flushed to a level-0 table in the background.

**Read path.** Every entry carries an internal key: the user key, a sequence number and a kind (put or delete), with newer sequence numbers sorting first. A read at sequence number *s* returns the newest entry at or below *s*. Level-0 tables may overlap, so they are searched newest first; deeper levels hold non-overlapping tables, so one binary search finds the only candidate.

**Compaction.** The leveled policy compacts all of level 0 into level 1 once it holds `L0CompactionTrigger` tables, and otherwise merges one table from the level furthest over its target size into the next level. The size-tiered policy keeps every table in level 0 and merges runs of at least `TieredMinMerge` adjacent tables of similar size. Either way, inputs are merged through a heap of iterators; for each key, compaction keeps every version newer than the oldest open snapshot plus the newest version at or below it. A tombstone is dropped only when no table below the compaction can contain an older value for its key. The result is installed with one manifest edit. Readers hold a reference to the version they started on, and a table's file is deleted only once no version references it.

**Backpressure.** Frozen memtables are flushed even in the middle of a long compaction. If `MaxImmutableMemtables` memtables are still waiting, or level 0 reaches `L0StopTrigger` tables with a compaction pending, writers block; from `L0SlowdownTrigger` each write is delayed by a millisecond first.

**Recovery.** `Open` reads `CURRENT` and the manifest it names, replays every log newer than the last flush (stopping at the first invalid record and truncating the log there), flushes what it recovered to a level-0 table, writes a new manifest, and deletes every file the new manifest does not reference.

### File formats

All integers are little-endian; checksums are CRC-32C.

- **Log record:** `crc32 | length | type | sequence | key length | value length | key | value` (4, 4, 1, 8, 4, 4 bytes, then the key and value). The checksum covers everything after it.
- **Table:** data blocks of about 4 KiB ([ADR 2](docs/adr/0002-block-size.md)) holding `uvarint key length | uvarint value length | internal key | value` entries; an index block mapping each data block's first key to its offset and size; a Bloom filter block over the table's user keys; and a footer `index offset | index size | filter offset | filter size | magic | crc32`. Every block ends with its own checksum.
- **Manifest:** a log of `crc32 | length | edit` records, where an edit holds the log number, next file number, last sequence number, and tables added and removed per level. `CURRENT` names the live manifest. It is replaced by writing a temporary file, syncing it, renaming it over `CURRENT`, and syncing the directory ([ADR 3](docs/adr/0003-directory-sync.md)).

Every log record, block, manifest record and footer is verified when read; a mismatch is returned as an error wrapping `lsm.ErrCorrupt`, never skipped. The one exception is the end of the log, where a torn tail is expected after a crash and is truncated.

## Tools

```
go install github.com/tarang802/mini-lsm/cmd/lsmctl@latest
lsmctl -dir data put apple red
lsmctl -dir data get apple
lsmctl -dir data scan a m
lsmctl -dir data compact
lsmctl -dir data stats
```

`lsmbench run` runs the experiments and writes one JSON file per experiment to `results/`; `lsmbench report` turns those files into [docs/results.md](docs/results.md).

## Results

Full tables are in [docs/results.md](docs/results.md), generated from `results/*.json`. With 400,000 random puts over 100,000 keys:

| | Leveled | Size-tiered |
|---|---|---|
| Write amplification (with log / without) | 5.76 / 4.54 | 4.24 / 3.02 |
| Space amplification | 1.56 | 1.21 |
| Tables probed per Get, hit / miss | 3.17 / 3.65 | 2.87 / 3.00 |

Measured Bloom false-positive rates track (1 - e^(-k/b))^k within a few percent up to 15 bits per key. On Windows a single writer under `SyncAlways` manages about 130 writes/s, because each write waits for a sync; eight concurrent writers share syncs and `SyncBatch` groups about 8 writes per sync. Timings were taken on Windows, where the timer resolution makes sub-microsecond p50 latencies read as 0.

## Not included

A block cache, compression, transactions, replication, a network server, and concurrent compaction: one background goroutine runs flushes and compactions in turn.

## Layout

| Path | Contents |
|---|---|
| `*.go` | The engine: open and recovery, write path, reads, iterators, snapshots, compaction, versions |
| `vfs/` | The filesystem interface, the OS implementation, and `FaultFS` |
| `internal/wal` | Log record encoding, writer and replay |
| `internal/memtable` | Skip list |
| `internal/sstable` | Table writer and reader |
| `internal/bloom` | Bloom filters |
| `internal/manifest` | Version edits and the manifest log |
| `internal/iter` | Iterator interface and merging iterator |
| `cmd/lsmctl`, `cmd/lsmbench` | Command-line tools |
| `docs/adr` | Design decisions |

## License

MIT
