package shared

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// maxGPUWords and maxGPUName bound word matching, so a long name or filter can
// only match exactly and each name costs a bounded number of lookups.
// maxGPUCache bounds the names a GPUFilter remembers.
const (
	maxGPUWords = 16
	maxGPUName  = 256
	maxGPUCache = 64
)

// GPUFilter selects runners by a discovery request's gpu values. It remembers
// results by GPU name, so make one per request and use it from one goroutine.
type GPUFilter struct {
	// exact holds each value folded as strings.EqualFold folds it, and words
	// holds each value's folded words joined by single spaces. most is the
	// largest number of words in one value. So the cost of matching a name does
	// not depend on the number of values.
	exact, words map[string]bool
	most         int
	cache        map[string]bool
}

// NewGPUFilter returns a filter for a request's gpu values. A filter without
// values selects no runners; a request without a gpu filter uses a nil one.
func NewGPUFilter(values []string) *GPUFilter {
	f := &GPUFilter{exact: map[string]bool{}, words: map[string]bool{}}
	for _, value := range values {
		value = strings.TrimSpace(value)
		f.exact[string(fold(nil, value))] = true
		if key, n := gpuKey(nil, value); n > 0 {
			f.words[string(key)] = true
			f.most = max(f.most, n)
		}
	}
	return f
}

// Selects reports whether a runner that advertises the GPU name passes the
// filter. A nil filter selects every runner. Spaces around names and values
// are ignored.
//
// A value selects the same name in any case, or a name that contains the
// value's words in order and next to each other, ignoring case and
// punctuation. So "H100" selects "NVIDIA H100 80GB HBM3" but not "GH100" or
// "A100". An empty value selects runners without a GPU name.
func (f *GPUFilter) Selects(name string) bool {
	if f == nil {
		return true
	}
	name = strings.TrimSpace(name)
	if match, ok := f.cache[name]; ok {
		return match
	}
	match := f.matches(name)
	if f.cache == nil {
		f.cache = map[string]bool{}
	}
	if len(f.cache) < maxGPUCache {
		f.cache[name] = match
	}
	return match
}

func (f *GPUFilter) matches(name string) bool {
	// Folding never lengthens valid UTF-8, so a valid name of up to maxGPUName
	// bytes and its key fit in buf, and matching it allocates nothing. Invalid
	// bytes fold to U+FFFD and may allocate.
	var buf [maxGPUName]byte
	if f.exact[string(fold(buf[:0], name))] {
		return true
	}
	if len(f.words) == 0 {
		return false
	}
	key, n := gpuKey(buf[:0], name)
	if n == 0 {
		return false
	}
	// Look up every run of consecutive words in the name.
	var starts, ends [maxGPUWords]int
	word := 0
	for i := range len(key) {
		if key[i] == ' ' {
			ends[word] = i
			word++
			starts[word] = i + 1
		}
	}
	ends[word] = len(key)
	for i := range n {
		for j := i; j < min(i+f.most, n); j++ {
			if f.words[string(key[starts[i]:ends[j]])] {
				return true
			}
		}
	}
	return false
}

// gpuKey appends a GPU name's words, its runs of letters and digits, to key,
// folded as strings.EqualFold folds them and joined by single spaces. It returns
// the key and the number of words. So "NVIDIA A100-SXM4-80GB" and "nvidia a100
// sxm4 80gb" have the same key. It returns no words for a name without any, or
// one too long to match by words. The key is never longer than the name.
func gpuKey(key []byte, name string) ([]byte, int) {
	if len(name) > maxGPUName {
		return nil, 0
	}
	n, inWord := 0, false
	for _, r := range name {
		// Classify before folding: some letters fold to non-letters, such as iota to U+0345.
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			inWord = false
			continue
		}
		if !inWord {
			if n == maxGPUWords {
				return nil, 0
			}
			if n > 0 {
				key = append(key, ' ')
			}
			n++
			inWord = true
		}
		key = utf8.AppendRune(key, foldRune(r))
	}
	return key, n
}

// fold appends s to dst with each rune folded by foldRune, so two strings are
// equal under strings.EqualFold exactly when their folds are equal.
func fold(dst []byte, s string) []byte {
	for _, r := range s {
		dst = utf8.AppendRune(dst, foldRune(r))
	}
	return dst
}

// foldRune maps a rune to the smallest rune that strings.EqualFold treats as equal.
func foldRune(r rune) rune {
	least := r
	for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
		least = min(least, f)
	}
	return least
}
