// Command lsmbench runs the engine's experiments and turns their results
// into a report.
//
//	lsmbench run [-out results] [-exp all] [-scale 1]
//	lsmbench report [-in results] [-out docs/results.md]
//
// run writes one JSON file per experiment; report reads them back, so the
// report is always generated from recorded results.
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "run":
		fs := flag.NewFlagSet("run", flag.ExitOnError)
		out := fs.String("out", "results", "directory for result files")
		exps := fs.String("exp", "all", "comma-separated experiments: "+strings.Join(experimentNames(), ","))
		scale := fs.Float64("scale", 1, "multiplier for operation counts")
		fs.Parse(os.Args[2:])
		if err := runExperiments(*out, *exps, *scale); err != nil {
			fatal(err)
		}
	case "report":
		fs := flag.NewFlagSet("report", flag.ExitOnError)
		in := fs.String("in", "results", "directory holding result files")
		out := fs.String("out", "docs/results.md", "report to write")
		fs.Parse(os.Args[2:])
		if err := writeReport(*in, *out); err != nil {
			fatal(err)
		}
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: lsmbench run [-out DIR] [-exp LIST] [-scale N] | lsmbench report [-in DIR] [-out FILE]")
	os.Exit(2)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "lsmbench:", err)
	os.Exit(1)
}
