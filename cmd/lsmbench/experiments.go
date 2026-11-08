package main

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	lsm "github.com/tarang802/mini-lsm"
	"github.com/tarang802/mini-lsm/internal/bloom"
	"github.com/tarang802/mini-lsm/vfs"
)

// Env records where a result came from.
type Env struct {
	GoVersion string
	OS, Arch  string
	CPUs      int
	Date      string
	Scale     float64
}

type ReadAmp struct {
	Gets             int
	FilesPerGet      float64 // tables whose key range covered the key
	BloomSkipsPerGet float64 // of those, how many the filter answered
	BlocksPerGet     float64 // data blocks read
}

type LevelRow struct {
	Level, Files int
	Bytes        int64
}

type PolicyAmp struct {
	Policy                                           string
	UserBytes, WALBytes, FlushBytes, CompactionBytes int64
	ManifestBytes, TableBytes, LogicalBytes          int64
	Flushes, Compactions                             int64
	WriteAmp, WriteAmpExclWAL, SpaceAmp              float64
	Levels                                           []LevelRow
	Hit, Miss                                        ReadAmp
}

type AmplificationResult struct {
	Env      Env
	Workload string
	Policies []PolicyAmp
}

type BloomRow struct {
	BitsPerKey, Probes int
	Measured, Theory   float64
}

type BloomResult struct {
	Env           Env
	Keys, Lookups int
	Rows          []BloomRow
}

type Dist struct {
	Ops                  int
	MeanUs, P50Us, P99Us float64
}

type LatencyResult struct {
	Env       Env
	Keys      int
	RangeKeys int
	Point     Dist
	Range     Dist
}

type RecoveryRow struct {
	WALBytes int64
	Records  int
	OpenMs   float64
	MBPerSec float64
}

type RecoveryResult struct {
	Env  Env
	Rows []RecoveryRow
}

type ThroughputRow struct {
	Policy         string
	Writers        int
	Writes         int
	OpsPerSec      float64
	WritesPerGroup float64
}

type ThroughputResult struct {
	Env  Env
	Rows []ThroughputRow
}

type experiment struct {
	name string
	run  func(env Env) (any, error)
}

var experiments = []experiment{
	{"amplification", runAmplification},
	{"bloom", runBloom},
	{"latency", runLatency},
	{"recovery", runRecovery},
	{"throughput", runThroughput},
}

func experimentNames() []string {
	var names []string
	for _, e := range experiments {
		names = append(names, e.name)
	}
	return names
}

func runExperiments(out, list string, scale float64) error {
	want := map[string]bool{}
	for _, n := range strings.Split(list, ",") {
		want[strings.TrimSpace(n)] = true
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	env := Env{
		GoVersion: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH,
		CPUs: runtime.NumCPU(), Date: time.Now().UTC().Format("2006-01-02"), Scale: scale,
	}
	ran := 0
	for _, e := range experiments {
		if !want["all"] && !want[e.name] {
			continue
		}
		fmt.Fprintf(os.Stderr, "running %s...\n", e.name)
		start := time.Now()
		res, err := e.run(env)
		if err != nil {
			return fmt.Errorf("%s: %w", e.name, err)
		}
		b, _ := json.MarshalIndent(res, "", "  ")
		if err := os.WriteFile(filepath.Join(out, e.name+".json"), append(b, '\n'), 0o644); err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "  done in %s\n", time.Since(start).Round(time.Millisecond))
		ran++
	}
	if ran == 0 {
		return fmt.Errorf("no experiment matches %q", list)
	}
	return nil
}

func scaled(env Env, n int) int { return max(int(float64(n)*env.Scale), 1) }

func benchKey(i int) []byte { return []byte(fmt.Sprintf("key%013d", i)) }

func benchValue(rnd *rand.Rand, n int) []byte {
	v := make([]byte, n)
	for i := range v {
		v[i] = byte('a' + rnd.IntN(26))
	}
	return v
}

// runAmplification writes the same random workload under each compaction
// policy and measures write, space and read amplification. It runs on the
// in-memory FaultFS: amplification is counted by the engine, so the
// filesystem only affects speed.
func runAmplification(env Env) (any, error) {
	writes, keys := scaled(env, 400000), scaled(env, 100000)
	const valueLen = 100
	res := AmplificationResult{
		Env:      env,
		Workload: fmt.Sprintf("%d random puts over %d keys, 16-byte keys, %d-byte values, SyncNone", writes, keys, valueLen),
	}
	for _, policy := range []lsm.CompactionPolicy{lsm.Leveled, lsm.SizeTiered} {
		db, err := lsm.Open("db", &lsm.Options{
			FS: vfs.NewFaultFS(), SyncPolicy: lsm.SyncNone, Compaction: policy,
			MemtableSize: 1 << 20, TargetFileSize: 1 << 20, LevelBaseBytes: 4 << 20,
		})
		if err != nil {
			return nil, err
		}
		rnd := rand.New(rand.NewPCG(1, 2))
		written := map[int]bool{}
		for i := 0; i < writes; i++ {
			k := rnd.IntN(keys)
			written[k] = true
			if err := db.Put(benchKey(k), benchValue(rnd, valueLen)); err != nil {
				return nil, err
			}
		}
		if err := db.Flush(); err != nil {
			return nil, err
		}
		// Measure both policies at rest, after compaction has caught up.
		if err := db.WaitIdle(); err != nil {
			return nil, err
		}
		s := db.Stats()
		var logical int64
		it := db.NewIterator(nil, nil)
		for it.First(); it.Valid(); it.Next() {
			logical += int64(len(it.Key()) + len(it.Value()))
		}
		if err := it.Close(); err != nil {
			return nil, err
		}
		p := PolicyAmp{
			Policy: policy.String(), UserBytes: s.UserBytes, WALBytes: s.WALBytes, FlushBytes: s.FlushBytes,
			CompactionBytes: s.CompactionBytesWritten, ManifestBytes: s.ManifestBytes,
			TableBytes: s.TableBytes(), LogicalBytes: logical, Flushes: s.Flushes, Compactions: s.Compactions,
			WriteAmp:        s.WriteAmplification(),
			WriteAmpExclWAL: float64(s.FlushBytes+s.CompactionBytesWritten+s.ManifestBytes) / float64(s.UserBytes),
			SpaceAmp:        float64(s.TableBytes()) / float64(logical),
		}
		for level, l := range s.Levels {
			if l.Files > 0 {
				p.Levels = append(p.Levels, LevelRow{level, l.Files, l.Bytes})
			}
		}
		lookups := scaled(env, 20000)
		measure := func(hit bool) (ReadAmp, error) {
			before := db.Stats()
			for i := 0; i < lookups; i++ {
				var key []byte
				if hit {
					k := rnd.IntN(keys)
					for !written[k] {
						k = rnd.IntN(keys)
					}
					key = benchKey(k)
				} else {
					key = []byte(fmt.Sprintf("key%013d~", rnd.IntN(keys))) // sorts between real keys
				}
				if _, err := db.Get(key); (err == nil) != hit {
					return ReadAmp{}, fmt.Errorf("get %q: hit=%v err=%v", key, hit, err)
				}
			}
			after := db.Stats()
			n := float64(lookups)
			return ReadAmp{
				Gets:             lookups,
				FilesPerGet:      float64(after.FilesProbed-before.FilesProbed) / n,
				BloomSkipsPerGet: float64(after.BloomSkips-before.BloomSkips) / n,
				BlocksPerGet:     float64(after.BlocksRead-before.BlocksRead) / n,
			}, nil
		}
		if p.Hit, err = measure(true); err != nil {
			return nil, err
		}
		if p.Miss, err = measure(false); err != nil {
			return nil, err
		}
		if err := db.Close(); err != nil {
			return nil, err
		}
		res.Policies = append(res.Policies, p)
	}
	return res, nil
}

// runBloom measures the false-positive rate of filters over a fixed key set
// at each bits-per-key setting and compares it with (1 - e^(-k/b))^k.
func runBloom(env Env) (any, error) {
	keys, lookups := scaled(env, 100000), scaled(env, 200000)
	res := BloomResult{Env: env, Keys: keys, Lookups: lookups}
	hashes := make([]uint64, keys)
	for i := range hashes {
		hashes[i] = bloom.Hash(benchKey(i))
	}
	for bpk := 1; bpk <= 20; bpk++ {
		f := bloom.Build(hashes, bpk)
		fp := 0
		for i := 0; i < lookups; i++ {
			if bloom.MayContain(f, benchKey(keys+i)) {
				fp++
			}
		}
		res.Rows = append(res.Rows, BloomRow{
			BitsPerKey: bpk, Probes: bloom.Probes(bpk),
			Measured: float64(fp) / float64(lookups), Theory: bloom.TheoreticalFPR(bpk),
		})
	}
	return res, nil
}

func dist(samples []time.Duration) Dist {
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	var sum time.Duration
	for _, s := range samples {
		sum += s
	}
	us := func(d time.Duration) float64 { return float64(d) / float64(time.Microsecond) }
	return Dist{
		Ops:    len(samples),
		MeanUs: us(sum) / float64(len(samples)),
		P50Us:  us(samples[len(samples)/2]),
		P99Us:  us(samples[len(samples)*99/100]),
	}
}

// runLatency loads a database on the real filesystem and times point reads
// against range scans.
func runLatency(env Env) (any, error) {
	dir, err := os.MkdirTemp("", "lsmbench-latency-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	keys, rangeKeys := scaled(env, 200000), 100
	db, err := lsm.Open(dir, &lsm.Options{SyncPolicy: lsm.SyncNone, MemtableSize: 1 << 20})
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rnd := rand.New(rand.NewPCG(3, 4))
	for _, i := range rnd.Perm(keys) {
		if err := db.Put(benchKey(i), benchValue(rnd, 100)); err != nil {
			return nil, err
		}
	}
	if err := db.Flush(); err != nil {
		return nil, err
	}
	if err := db.WaitIdle(); err != nil {
		return nil, err
	}
	res := LatencyResult{Env: env, Keys: keys, RangeKeys: rangeKeys}
	var point []time.Duration
	for i := 0; i < scaled(env, 20000); i++ {
		k := benchKey(rnd.IntN(keys))
		start := time.Now()
		if _, err := db.Get(k); err != nil {
			return nil, err
		}
		point = append(point, time.Since(start))
	}
	res.Point = dist(point)
	var scans []time.Duration
	for i := 0; i < scaled(env, 2000); i++ {
		start := time.Now()
		it := db.NewIterator(benchKey(rnd.IntN(keys-rangeKeys)), nil)
		n := 0
		for it.First(); it.Valid() && n < rangeKeys; it.Next() {
			n++
		}
		if err := it.Close(); err != nil {
			return nil, err
		}
		scans = append(scans, time.Since(start))
	}
	res.Range = dist(scans)
	return res, nil
}

// runRecovery writes logs of increasing size without flushing, closes the
// database, and times the Open that replays them.
func runRecovery(env Env) (any, error) {
	res := RecoveryResult{Env: env}
	for _, mb := range []int{1, 4, 16, 64} {
		target := int64(float64(mb<<20) * env.Scale)
		var times []time.Duration
		var row RecoveryRow
		for rep := 0; rep < 3; rep++ {
			dir, err := os.MkdirTemp("", "lsmbench-recovery-")
			if err != nil {
				return nil, err
			}
			opts := &lsm.Options{SyncPolicy: lsm.SyncNone, MemtableSize: 4 * (target + 1<<20)}
			db, err := lsm.Open(dir, opts)
			if err != nil {
				return nil, err
			}
			rnd := rand.New(rand.NewPCG(5, uint64(rep)))
			n := 0
			for db.Stats().WALBytes < target {
				if err := db.Put(benchKey(n), benchValue(rnd, 1000)); err != nil {
					return nil, err
				}
				n++
			}
			row.WALBytes, row.Records = db.Stats().WALBytes, n
			if err := db.Close(); err != nil {
				return nil, err
			}
			start := time.Now()
			db, err = lsm.Open(dir, opts)
			if err != nil {
				return nil, err
			}
			times = append(times, time.Since(start))
			db.Close()
			os.RemoveAll(dir)
		}
		sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
		median := times[len(times)/2]
		row.OpenMs = float64(median) / float64(time.Millisecond)
		row.MBPerSec = float64(row.WALBytes) / (1 << 20) / median.Seconds()
		res.Rows = append(res.Rows, row)
	}
	return res, nil
}

// runThroughput measures write throughput on the real filesystem under each
// sync policy, with one writer and with several.
func runThroughput(env Env) (any, error) {
	res := ThroughputResult{Env: env}
	for _, policy := range []lsm.SyncPolicy{lsm.SyncAlways, lsm.SyncBatch, lsm.SyncNone} {
		for _, writers := range []int{1, 8} {
			total := scaled(env, 2000)
			if policy == lsm.SyncNone {
				total = scaled(env, 100000)
			}
			dir, err := os.MkdirTemp("", "lsmbench-throughput-")
			if err != nil {
				return nil, err
			}
			db, err := lsm.Open(dir, &lsm.Options{SyncPolicy: policy})
			if err != nil {
				return nil, err
			}
			per := total / writers
			var wg sync.WaitGroup
			errs := make(chan error, writers)
			start := time.Now()
			for w := 0; w < writers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					rnd := rand.New(rand.NewPCG(uint64(w), 9))
					for i := 0; i < per; i++ {
						if err := db.Put(benchKey(w*per+i), benchValue(rnd, 100)); err != nil {
							errs <- err
							return
						}
					}
				}()
			}
			wg.Wait()
			elapsed := time.Since(start)
			close(errs)
			if err := <-errs; err != nil {
				return nil, err
			}
			s := db.Stats()
			db.Close()
			os.RemoveAll(dir)
			res.Rows = append(res.Rows, ThroughputRow{
				Policy: policy.String(), Writers: writers, Writes: per * writers,
				OpsPerSec:      float64(per*writers) / elapsed.Seconds(),
				WritesPerGroup: float64(per*writers) / float64(s.WriteGroups),
			})
		}
	}
	return res, nil
}
