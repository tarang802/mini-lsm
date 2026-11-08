package lsm

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
)

type fileType int

const (
	typeUnknown fileType = iota
	typeLog
	typeTable
	typeManifest
	typeCurrent
	typeTemp
)

func logName(dir string, num uint64) string { return filepath.Join(dir, fmt.Sprintf("%06d.log", num)) }
func tableName(dir string, num uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.sst", num))
}
func tempName(dir string, num uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.dbtmp", num))
}
func currentName(dir string) string { return filepath.Join(dir, "CURRENT") }

func manifestBase(num uint64) string { return fmt.Sprintf("MANIFEST-%06d", num) }

// parseName classifies a base file name found in the database directory.
func parseName(name string) (fileType, uint64) {
	if name == "CURRENT" {
		return typeCurrent, 0
	}
	if rest, ok := strings.CutPrefix(name, "MANIFEST-"); ok {
		if n, err := strconv.ParseUint(rest, 10, 64); err == nil {
			return typeManifest, n
		}
		return typeUnknown, 0
	}
	stem, ext, ok := strings.Cut(name, ".")
	if !ok {
		return typeUnknown, 0
	}
	n, err := strconv.ParseUint(stem, 10, 64)
	if err != nil {
		return typeUnknown, 0
	}
	switch ext {
	case "log":
		return typeLog, n
	case "sst":
		return typeTable, n
	case "dbtmp":
		return typeTemp, n
	}
	return typeUnknown, 0
}
