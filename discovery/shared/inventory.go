package shared

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"strings"
	"time"

	"github.com/livepeer/node/destination"
	"github.com/livepeer/node/eth"
)

// MaxBody is the default discovery response size limit, in bytes. A service
// may raise or lower it per deployment; see Collector.MaxBody.
const MaxBody = 3 << 20
const ClockSkew = 30 * time.Second

// Runner exposes the fields used to validate and compare an inventory record.
type Runner interface {
	DiscoveryIdentity() (url, app, observed string)
}

type Entry[R Runner] struct {
	Address      string `json:"address"`
	Orchestrator string `json:"orchestrator,omitempty"`
	Runners      []R    `json:"runners"`
}

// ValidateURL checks the orchestrator address in a discovery response.
func ValidateURL(u *url.URL) error {
	if ValidateEndpointURL(u) != nil || u.RawQuery != "" {
		return errors.New("discovery URL must be absolute HTTP(S) without credentials, query or fragment")
	}
	return nil
}

// ValidateEndpointURL checks the URL used to fetch a discovery response.
func ValidateEndpointURL(u *url.URL) error {
	if destination.ValidateURL(u) != nil || u.User != nil || u.Fragment != "" || u.ForceQuery && u.RawQuery == "" {
		return errors.New("discovery URL must be absolute HTTP(S) without credentials, an empty query, or a fragment")
	}
	if strings.ContainsFunc(u.RawQuery, func(r rune) bool { return r <= ' ' || r == '\x7f' }) {
		return errors.New("discovery URL query contains an unescaped space or control character")
	}
	return nil
}

// StaticEndpoint adds /discovery to a base URL if needed.
func StaticEndpoint(u *url.URL) (*url.URL, error) {
	if err := ValidateEndpointURL(u); err != nil {
		return nil, err
	}
	endpoint := u.Clone()
	if endpoint.RawQuery == "" {
		endpoint.RawPath = strings.TrimRight(endpoint.EscapedPath(), "/") + "/discovery"
		endpoint.Path, _ = url.PathUnescape(endpoint.RawPath)
	}
	return endpoint, nil
}

// HasQueryKey reports whether a raw URL query has a pair named key, including
// a pair that url.ParseQuery drops as malformed. A filter supplied only with
// malformed values must still filter. ParseQuery drops a whole pair that
// contains ';', so a key after a ';' counts too.
func HasQueryKey(rawQuery, key string) bool {
	for part := range strings.FieldsFuncSeq(rawQuery, func(r rune) bool { return r == '&' || r == ';' }) {
		name, _, _ := strings.Cut(part, "=")
		if name, err := url.QueryUnescape(name); err == nil && name == key {
			return true
		}
	}
	return false
}

// Read drains a discovery response, refusing one larger than maxBytes. A
// nonpositive maxBytes applies the default MaxBody. The error names the limit
// that refused the response.
func Read(body io.Reader, maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = MaxBody
	}
	// Read one byte past the limit to detect an oversized response, unless the
	// limit is already the largest readable size.
	readLimit := int64(maxBytes)
	if readLimit < math.MaxInt64 {
		readLimit++
	}
	data, err := io.ReadAll(io.LimitReader(body, readLimit))
	if err != nil || len(data) > maxBytes {
		return nil, fmt.Errorf("discovery response unreadable or exceeds %d bytes", maxBytes)
	}
	return data, nil
}

// Decode ignores source metadata and isolates runner errors from envelope errors.
// Empty inventories succeed; advertised runners with no valid candidates fail.
func Decode[R Runner](data []byte, now time.Time) ([]Entry[R], error) {
	var wire []struct {
		Address      string            `json:"address"`
		Orchestrator json.RawMessage   `json:"orchestrator"`
		Runners      []json.RawMessage `json:"runners"`
		Nodes        json.RawMessage   `json:"nodes"`
	}
	if err := json.Unmarshal(data, &wire); err != nil || wire == nil {
		return nil, errors.New("discovery response must be an array of entries")
	}
	result := make([]Entry[R], 0, len(wire))
	candidates, accepted := 0, 0
	metadata := false
	for _, entry := range wire {
		candidates += len(entry.Runners)
		if entry.Address == "" && len(entry.Runners) == 0 && len(entry.Nodes) > 0 {
			var nodes []json.RawMessage
			if json.Unmarshal(entry.Nodes, &nodes) == nil && nodes != nil {
				metadata = true
				continue
			}
		}
		address, err := url.Parse(entry.Address)
		if err != nil || ValidateURL(address) != nil {
			continue
		}
		var recipient, orchestrator string
		if entry.Orchestrator != nil && json.Unmarshal(entry.Orchestrator, &recipient) == nil && eth.ValidAddress(recipient) {
			orchestrator = recipient
		}
		out := Entry[R]{Address: strings.TrimSuffix(entry.Address, "#"), Orchestrator: orchestrator, Runners: make([]R, 0, len(entry.Runners))}
		for _, raw := range entry.Runners {
			var runner R
			if json.Unmarshal(raw, &runner) != nil {
				continue
			}
			endpoint, app, stamp := runner.DiscoveryIdentity()
			if _, err := destination.ParseURL(endpoint); err != nil || app == "" {
				continue
			}
			if r, ok := any(runner).(interface{ DiscoveryOpenAPIURL() string }); ok {
				if link := r.DiscoveryOpenAPIURL(); link != "" {
					if _, err := destination.ParseURL(link); err != nil {
						continue
					}
				}
			}
			observed, err := time.Parse(time.RFC3339Nano, stamp)
			if err != nil || observed.After(now.Add(ClockSkew)) {
				continue
			}
			out.Runners = append(out.Runners, runner)
			accepted++
		}
		result = append(result, out)
	}
	if candidates > 0 && accepted == 0 {
		return nil, errors.New("discovery inventory has no valid runners")
	}
	if len(wire) > 0 && len(result) == 0 && !metadata {
		return nil, errors.New("discovery inventory has no valid addresses")
	}
	return result, nil
}

// Merge chooses whole records by original observation time, breaking ties by
// input order. It retains empty groups, letting each caller control presentation.
func Merge[R Runner](entries []Entry[R]) []Entry[R] {
	type winner struct {
		entry, runner int
		observed      time.Time
	}
	winners := make(map[string]winner)
	for i, entry := range entries {
		for j, runner := range entry.Runners {
			endpoint, _, stamp := runner.DiscoveryIdentity()
			observed, _ := time.Parse(time.RFC3339Nano, stamp)
			prior, exists := winners[endpoint]
			if !exists || observed.After(prior.observed) {
				winners[endpoint] = winner{i, j, observed}
			}
		}
	}
	result := make([]Entry[R], 0, len(entries))
	groups := make(map[string]int)
	latestObserved := make(map[int]time.Time)
	for i, entry := range entries {
		group, exists := groups[entry.Address]
		if !exists {
			group = len(result)
			groups[entry.Address] = group
			result = append(result, Entry[R]{Address: entry.Address, Runners: []R{}})
		}
		for j, runner := range entry.Runners {
			endpoint, _, _ := runner.DiscoveryIdentity()
			win := winners[endpoint]
			if win.entry == i && win.runner == j {
				if len(result[group].Runners) == 0 || win.observed.After(latestObserved[group]) {
					latestObserved[group], result[group].Orchestrator = win.observed, entry.Orchestrator
				}
				result[group].Runners = append(result[group].Runners, runner)
			}
		}
	}
	return result
}
