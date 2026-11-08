// Package bloom implements the Bloom filters stored in each table.
//
// A filter is a bit array followed by one byte holding the number of probes
// k. Probe positions come from double hashing, g_i = h1 + i*h2, over a 64-bit
// hash of the user key.
package bloom

import "math"

const maxProbes = 30

// Hash returns the 64-bit hash a filter uses for key. It is FNV-1a followed
// by the SplitMix64 finalizer, which spreads FNV's weak low bits.
func Hash(key []byte) uint64 {
	h := uint64(14695981039346656037)
	for _, b := range key {
		h ^= uint64(b)
		h *= 1099511628211
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

// Probes returns the number of hash functions that minimises the false
// positive rate for a filter with the given bits per key: round(b * ln 2).
func Probes(bitsPerKey int) int {
	k := int(math.Round(float64(bitsPerKey) * math.Ln2))
	return min(max(k, 1), maxProbes)
}

// Build returns a filter over the given key hashes. It returns nil if
// bitsPerKey is not positive; a nil filter matches every key.
func Build(hashes []uint64, bitsPerKey int) []byte {
	if bitsPerKey <= 0 {
		return nil
	}
	nbits := max(len(hashes)*bitsPerKey, 64)
	nbytes := (nbits + 7) / 8
	nbits = nbytes * 8
	k := Probes(bitsPerKey)
	f := make([]byte, nbytes+1)
	f[nbytes] = byte(k)
	for _, h := range hashes {
		h1, h2 := uint32(h), uint32(h>>32)|1
		for i := 0; i < k; i++ {
			bit := (h1 + uint32(i)*h2) % uint32(nbits)
			f[bit/8] |= 1 << (bit % 8)
		}
	}
	return f
}

// MayContain reports whether key may be in the set the filter was built
// from. It never returns false for a key that was added.
func MayContain(filter, key []byte) bool { return MayContainHash(filter, Hash(key)) }

// MayContainHash is MayContain for a precomputed Hash.
func MayContainHash(filter []byte, h uint64) bool {
	if len(filter) < 2 {
		return true
	}
	k := int(filter[len(filter)-1])
	if k < 1 || k > maxProbes {
		return true // written by an unknown encoder: never exclude a key
	}
	nbits := uint32(len(filter)-1) * 8
	h1, h2 := uint32(h), uint32(h>>32)|1
	for i := 0; i < k; i++ {
		bit := (h1 + uint32(i)*h2) % nbits
		if filter[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
	}
	return true
}

// TheoreticalFPR returns the expected false positive rate of a filter with
// the given bits per key: (1 - e^(-k/b))^k.
func TheoreticalFPR(bitsPerKey int) float64 {
	k := float64(Probes(bitsPerKey))
	return math.Pow(1-math.Exp(-k/float64(bitsPerKey)), k)
}
