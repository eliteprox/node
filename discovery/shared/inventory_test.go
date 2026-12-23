package shared

import (
	"fmt"
	"math"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStaticEndpointQuery(t *testing.T) {
	configured := &url.URL{
		Scheme: "https", Host: "catalog.example", Path: "/inventory", ForceQuery: true, RawQuery: "orchestrator=one",
	}
	endpoint, err := StaticEndpoint(configured)
	require.NoError(t, err)
	require.Equal(t, "https://catalog.example/inventory?orchestrator=one", endpoint.String())
	configured.RawQuery += "\t"
	_, err = StaticEndpoint(configured)
	require.ErrorContains(t, err, "control character")
}

type record struct {
	URL      string `json:"url"`
	App      string `json:"app"`
	Observed string `json:"observed_at"`
	Capacity int    `json:"capacity"`
}

func (r record) DiscoveryIdentity() (string, string, string) { return r.URL, r.App, r.Observed }
func candidate(stamp string) string {
	return fmt.Sprintf(`{"url":"https://runner.example/app","app":"test","observed_at":%q}`, stamp)
}
func envelope(records string) string {
	return `[{"address":"https://orch.example","runners":[` + records + `]}]`
}

func TestDecodeValidation(t *testing.T) {
	now := time.Date(2026, 10, 22, 18, 0, 0, 0, time.UTC)
	valid := candidate(now.Format(time.RFC3339Nano))
	for _, test := range []struct {
		name, body string
		count      int
		failed     bool
	}{
		{"empty", "[]", 0, false}, {"omitted", `[{"address":"https://orch.example"}]`, 0, false},
		{"node metadata only", `[{"nodes":[]}]`, 0, false},
		{"node metadata and runners", `[{"nodes":[]},` + strings.TrimPrefix(envelope(valid), "["), 1, false},
		{"invalid node metadata", `[{"nodes":{}}]`, 0, true},
		{"metadata cannot hide invalid runners", `[{"nodes":[]},` + strings.TrimPrefix(envelope(`{}`), "["), 0, true},
		{"mixed", envelope(valid + `,null,{"url":9},` + candidate("broken")), 1, false},
		{"all invalid", envelope(candidate("broken") + `,{}`), 0, true},
		{"missing timestamp", envelope(`{"url":"https://r.example","app":"test"}`), 0, true},
		{"wrong timestamp type", envelope(`{"url":"https://r.example","app":"test","observed_at":123}`), 0, true},
		{"bad address", strings.ReplaceAll(envelope(valid), "https://orch.example", "file:///bad"), 0, true},
		{"address with query", strings.ReplaceAll(envelope(valid), "https://orch.example", "https://orch.example?orchestrator=test"), 0, true},
		{"wrong runner list", `[{"address":"https://orch.example","runners":{}}]`, 0, true},
		{"trailing JSON", envelope(valid) + `[]`, 0, true}, {"null", "null", 0, true},
		{"before skew", envelope(candidate(now.Add(ClockSkew - time.Nanosecond).Format(time.RFC3339Nano))), 1, false},
		{"at skew", envelope(candidate(now.Add(ClockSkew).Format(time.RFC3339Nano))), 1, false},
		{"after skew", envelope(candidate(now.Add(ClockSkew + time.Nanosecond).Format(time.RFC3339Nano))), 0, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			entries, err := Decode[record]([]byte(test.body), now)
			if test.failed {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			count := 0
			for _, entry := range entries {
				count += len(entry.Runners)
			}
			require.Equal(t, test.count, count)
		})
	}
	_, err := Read(strings.NewReader(strings.Repeat(" ", MaxBody+1)), 0)
	require.Error(t, err)
}

func TestReadLimit(t *testing.T) {
	body := strings.Repeat(" ", 64)
	data, err := Read(strings.NewReader(body), 64)
	require.NoError(t, err)
	require.Len(t, data, 64)
	_, err = Read(strings.NewReader(body), 63)
	require.ErrorContains(t, err, "63 bytes")
	// Zero applies the default MaxBody.
	data, err = Read(strings.NewReader(body), 0)
	require.NoError(t, err)
	require.Len(t, data, len(body))
	// The largest limit reads the whole body rather than overflowing.
	data, err = Read(strings.NewReader(body), math.MaxInt)
	require.NoError(t, err)
	require.Len(t, data, len(body))
}

func TestDecodeOrchestrator(t *testing.T) {
	const recipient = "0x1111111111111111111111111111111111111111"
	now := time.Date(2026, 10, 22, 18, 0, 0, 0, time.UTC)
	for _, test := range []struct{ name, value, want string }{
		{"valid address", `"` + recipient + `"`, recipient},
		{"short address", `"0x1111"`, ""},
		{"non-string address", `1234`, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := fmt.Sprintf(`[{"address":"https://orch.example","orchestrator":%s,"runners":[%s]}]`, test.value, candidate(now.Format(time.RFC3339Nano)))
			entries, err := Decode[record]([]byte(body), now)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			require.Len(t, entries[0].Runners, 1)
			require.Equal(t, test.want, entries[0].Orchestrator)
		})
	}
}

func TestMergePreservesFreshestWholeRecord(t *testing.T) {
	old := record{"https://r.example", "old", "2026-01-01T00:00:00Z", 4}
	newest := record{old.URL, "new", "2026-01-01T02:00:00.123+01:00", 1}
	tie := newest
	tie.App = "tie"
	const recipient = "0x1111111111111111111111111111111111111111"
	entries := []Entry[record]{
		{Address: "https://a.example", Runners: []record{old}},
		{Address: "https://b.example", Runners: []record{newest}},
		{Address: "https://a.example", Orchestrator: recipient, Runners: []record{tie, {"https://other.example", "other", old.Observed, 2}}},
		{Address: "https://a.example", Orchestrator: "0x2222222222222222222222222222222222222222", Runners: []record{{"https://third.example", "third", old.Observed, 3}}},
	}
	merged := Merge(entries)
	require.Len(t, merged, 2)
	require.Equal(t, "https://a.example", merged[0].Address)
	require.Equal(t, recipient, merged[0].Orchestrator)
	require.Empty(t, merged[1].Orchestrator)
	require.Len(t, merged[0].Runners, 2)
	require.Equal(t, "https://other.example", merged[0].Runners[0].URL)
	require.Equal(t, []record{newest}, merged[1].Runners)
	// A second forwarding step preserves the original text and ownership.
	require.Equal(t, merged, Merge(merged))
}

func TestMergeRecipientFollowsNewestRunner(t *testing.T) {
	const address = "https://orch.example"
	const oldRecipient = "0x1111111111111111111111111111111111111111"
	const newRecipient = "0x2222222222222222222222222222222222222222"
	old := record{"https://r.example", "test", "2026-01-01T00:00:00Z", 1}
	fresh := record{old.URL, old.App, "2026-01-01T01:00:00Z", 1}
	other := record{"https://other.example", old.App, old.Observed, 1}
	for _, test := range []struct {
		name, recipient string
		oldRunners      []record
	}{
		{"recipient changes", newRecipient, []record{old}},
		{"new inventory omits recipient", "", []record{old, other}},
		{"older runner also wins", newRecipient, []record{old, other}},
	} {
		t.Run(test.name, func(t *testing.T) {
			merged := Merge([]Entry[record]{
				{Address: address, Orchestrator: oldRecipient, Runners: test.oldRunners},
				{Address: address, Orchestrator: test.recipient, Runners: []record{fresh}},
			})
			require.Len(t, merged, 1)
			require.Contains(t, merged[0].Runners, fresh)
			require.Equal(t, test.recipient, merged[0].Orchestrator)
		})
	}
}

func TestHasQueryKey(t *testing.T) {
	for _, test := range []struct {
		query string
		has   bool
	}{
		{"gpu=H100", true},
		{"gpu", true},
		{"app=x&gpu=%ZZ", true},
		{"gp%75=%ZZ", true},
		{"gpu=H100;x", true},
		{"app=x;gpu=H100", true},
		{"app=x&&;gpu", true},
		{"", false},
		{"gpus=H100", false},
		{"app=gpu", false},
		{"other=gpu=%ZZ", false},
		{"g%ZZpu=H100", false},
	} {
		require.Equal(t, test.has, HasQueryKey(test.query, "gpu"), test.query)
	}
}
