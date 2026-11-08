# 2. The default data block size is 4 KiB

Status: accepted

## Context

Tables are split into data blocks, each with its own checksum, and the index holds one entry per block. A point lookup that passes the Bloom filter reads exactly one block. There is no block cache, so every lookup pays for the full block it reads, checksum included.

- Smaller blocks make each lookup read and checksum less data, but enlarge the index (which is held in memory for every open table) and add a 4-byte checksum and an index entry per block.
- Larger blocks shrink the index and suit range scans, which read blocks sequentially, but every point lookup reads and checksums more bytes than it needs.

4 KiB is also the page size of most filesystems and operating systems, so reading a block touches about one or two pages (blocks are not page-aligned).

## Decision

`sstable.DefaultBlockSize` and the default `Options.BlockSize` are 4096 bytes. A block is cut once its entries reach that size, so blocks are slightly larger than 4 KiB plus the checksum.

## Consequences

- With 16-byte keys and 100-byte values a block holds about 33 entries, and the index costs roughly 30 bytes per block, under 1% of table size.
- A point lookup reads one block of about 4 KiB, matching the measured blocks-per-Get of about 1 in `docs/results.md`.
- Workloads dominated by range scans, or with large values, may want a larger block; the option is per database. Changing it does not affect existing tables, because each table's index records every block's offset and size.
