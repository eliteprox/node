package shared

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGPUFilterMatchesDriverNames(t *testing.T) {
	// Only the limits stop these from matching by words.
	many := make([]string, 4000)
	for i := range many {
		many[i] = strings.Repeat("a ", i%maxGPUWords) + "b"
	}
	require.False(t, NewGPUFilter(many).Selects(strings.Repeat("a ", 2000)+"b"))
	require.False(t, NewGPUFilter([]string{"H100 " + strings.Repeat("x", maxGPUName)}).Selects("NVIDIA H100"))
	// The longest filter sets the run limit, but any filter can match.
	require.True(t, NewGPUFilter([]string{"a b c d e", "hbm3"}).Selects("NVIDIA H100 80GB HBM3"))

	for _, test := range []struct {
		name, filter string
		match        bool
	}{
		{"NVIDIA H100 80GB HBM3", "H100", true},
		{"NVIDIA H100 80GB HBM3", "nvidia h100 80gb hbm3", true},
		{"NVIDIA H100 80GB HBM3", "H100 80GB", true},
		{"NVIDIA A100-SXM4-80GB", "A100", true},
		{"NVIDIA A100-SXM4-80GB", "a100 sxm4", true},
		{"NVIDIA GeForce RTX 4090", "RTX 4090", true},
		{"NVIDIA GeForce RTX 4090", "GeForce RTX 4090", true},
		{"NVIDIA GeForce RTX 3060 Ti", "RTX 3060", true},
		{"NVIDIA A100-SXM4-40GB MIG 1g.5gb", "mig 1g 5gb", true},
		{"NVIDIA RTX A6000", "A6000", true},
		{"Tesla T4", "T4", true},
		{"H100", "h100", true},
		{"", "", true},
		{"NVIDIA A100-SXM4-80GB", "A10", false},
		{"NVIDIA L40S", "L4", false},
		{"NVIDIA H100 80GB HBM3", "H100 PCIe", false},
		{"NVIDIA H100 80GB HBM3", "80GB H100", false},
		{"NVIDIA H100", "H100 80GB", false},
		{"NVIDIA GH200 480GB", "H200", false},
		{"NVIDIA H100", "", false},
		{"NVIDIA H100", " - ", false},
		{"", "H100", false},
		{"NVIDIA GeForce RTX 4090", "RTX4090", false},
		{"NVIDIA H100 80GB HBM3", "80", false},
		{"NVIDIA H100 ΣΑΣ", "h100 σας", true},
		{"İ100", "i100", false},
		{"Tesla K80", "\u212a80", true},
		{strings.Repeat("a ", maxGPUWords-1) + "H100", "H100", true},
		{"H100 " + strings.Repeat("x", maxGPUName-5), "H100", true},
		{"H100 " + strings.Repeat("x", maxGPUName), "h100 " + strings.Repeat("X", maxGPUName), true},
		{strings.Repeat("a ", 16) + "H100", "H100", false},
		{"H100 " + strings.Repeat("x", maxGPUName), "H100", false},
		{"H100", "H100 " + strings.Repeat("a ", maxGPUWords), false},
	} {
		require.Equal(t, test.match, NewGPUFilter([]string{test.filter}).Selects(test.name), "%q matching %q", test.filter, test.name)
	}
}

func TestGPUFilterSelectsTrimmedNames(t *testing.T) {
	var none *GPUFilter
	require.True(t, none.Selects("NVIDIA H100"))
	require.True(t, none.Selects(""))
	require.False(t, NewGPUFilter(nil).Selects(""))
	require.False(t, NewGPUFilter([]string{}).Selects("NVIDIA H100"))
	require.True(t, NewGPUFilter([]string{"h100"}).Selects(" H100\t"))
	require.True(t, NewGPUFilter([]string{" h100 "}).Selects("H100"))
	require.True(t, NewGPUFilter([]string{"H100"}).Selects(" NVIDIA H100 80GB HBM3 "))
	require.True(t, NewGPUFilter([]string{""}).Selects("  "))
	require.True(t, NewGPUFilter([]string{" "}).Selects(""))
	require.False(t, NewGPUFilter([]string{""}).Selects(" H100 "))
	// Values that differ only in case or spaces fold to one entry.
	require.Len(t, NewGPUFilter([]string{"H100", " h100 ", "h100"}).exact, 1)
}

func TestGPUFoldMatchesEqualFold(t *testing.T) {
	samples := []string{"", "h100", "H100", "k80", "\u212a80", "K80", "σας", "ΣΑΣ", "ςας", "i100", "I100", "İ100", "ı100",
		"ß", "ẞ", "SS", "\xff", "\xfe", "\ufffd", "a\xffb", "A\ufffdB", "ǅ", "ǆ", "Ǆ"}
	for _, a := range samples {
		for _, b := range samples {
			require.Equal(t, strings.EqualFold(a, b), string(fold(nil, a)) == string(fold(nil, b)), "%q and %q", a, b)
		}
	}
}

func TestGPUFilterRemembersNames(t *testing.T) {
	f := NewGPUFilter([]string{"H100"})
	for range 2 {
		require.True(t, f.Selects("NVIDIA H100 80GB HBM3"))
		require.True(t, f.Selects(" NVIDIA H100 80GB HBM3"))
		require.False(t, f.Selects("NVIDIA L40S"))
	}
	require.Equal(t, map[string]bool{"NVIDIA H100 80GB HBM3": true, "NVIDIA L40S": false}, f.cache)
	// Matching allocates nothing, whether or not the name is remembered.
	require.Zero(t, testing.AllocsPerRun(100, func() { f.Selects("NVIDIA L40S") }))
	for i := len(f.cache); i < maxGPUCache; i++ {
		f.Selects(fmt.Sprint("filler ", i))
	}
	require.Len(t, f.cache, maxGPUCache)
	require.Zero(t, testing.AllocsPerRun(100, func() { f.Selects("NVIDIA GeForce RTX 4090") }))
	long := strings.Repeat("x", maxGPUName)
	require.Zero(t, testing.AllocsPerRun(100, func() { f.Selects(long) }))
	// Past the limit, names are matched without being remembered.
	for i := range maxGPUCache {
		require.True(t, f.Selects(fmt.Sprint("NVIDIA H100 ", i)))
		require.False(t, f.Selects(fmt.Sprint("NVIDIA A100 ", i)))
	}
	require.Len(t, f.cache, maxGPUCache)
	require.NotContains(t, f.cache, "NVIDIA GeForce RTX 4090")
}
