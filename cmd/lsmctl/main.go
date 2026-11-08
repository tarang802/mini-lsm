// Command lsmctl reads and writes a mini-lsm database from the shell.
//
//	lsmctl -dir DIR put KEY VALUE
//	lsmctl -dir DIR get KEY
//	lsmctl -dir DIR delete KEY
//	lsmctl -dir DIR scan [LOWER [UPPER]]
//	lsmctl -dir DIR compact
//	lsmctl -dir DIR stats
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"text/tabwriter"

	lsm "github.com/tarang802/mini-lsm"
)

func main() {
	dir := flag.String("dir", "lsmdata", "database directory")
	compaction := flag.String("compaction", "leveled", "compaction policy: leveled or tiered")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: lsmctl [-dir DIR] [-compaction leveled|tiered] put|get|delete|scan|compact|stats [args]")
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() == 0 {
		flag.Usage()
		os.Exit(2)
	}
	opts := &lsm.Options{}
	switch *compaction {
	case "leveled":
	case "tiered", "size-tiered":
		opts.Compaction = lsm.SizeTiered
	default:
		fatal(fmt.Errorf("unknown compaction policy %q", *compaction))
	}
	db, err := lsm.Open(*dir, opts)
	if err != nil {
		fatal(err)
	}
	err = run(db, flag.Arg(0), flag.Args()[1:])
	if cerr := db.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		fatal(err)
	}
}

func run(db *lsm.DB, cmd string, args []string) error {
	need := func(n int) error {
		if len(args) != n {
			return fmt.Errorf("%s takes %d argument(s)", cmd, n)
		}
		return nil
	}
	switch cmd {
	case "put":
		if err := need(2); err != nil {
			return err
		}
		return db.Put([]byte(args[0]), []byte(args[1]))
	case "get":
		if err := need(1); err != nil {
			return err
		}
		v, err := db.Get([]byte(args[0]))
		if errors.Is(err, lsm.ErrNotFound) {
			return fmt.Errorf("%q not found", args[0])
		}
		if err != nil {
			return err
		}
		fmt.Printf("%s\n", v)
	case "delete":
		if err := need(1); err != nil {
			return err
		}
		return db.Delete([]byte(args[0]))
	case "scan":
		if len(args) > 2 {
			return errors.New("scan takes at most 2 arguments")
		}
		var lower, upper []byte
		if len(args) > 0 {
			lower = []byte(args[0])
		}
		if len(args) > 1 {
			upper = []byte(args[1])
		}
		it := db.NewIterator(lower, upper)
		for it.First(); it.Valid(); it.Next() {
			fmt.Printf("%s\t%s\n", it.Key(), it.Value())
		}
		return it.Close()
	case "compact":
		if err := need(0); err != nil {
			return err
		}
		return db.Compact()
	case "stats":
		if err := need(0); err != nil {
			return err
		}
		printStats(db.Stats())
	default:
		return fmt.Errorf("unknown command %q", cmd)
	}
	return nil
}

func printStats(s lsm.Stats) {
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(w, "level\ttables\tbytes\t")
	for i, l := range s.Levels {
		if l.Files > 0 {
			fmt.Fprintf(w, "L%d\t%d\t%d\t\n", i, l.Files, l.Bytes)
		}
	}
	w.Flush()
	fmt.Printf("table bytes: %d\n", s.TableBytes())
	fmt.Printf("memtable bytes: %d\n", s.MemtableBytes)
	fmt.Println("(write and read counters cover this process only)")
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "lsmctl:", err)
	os.Exit(1)
}
