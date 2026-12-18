package wire

import (
	"errors"
	"fmt"
	"math/big"
	"net/url"
	"regexp"
	"strings"
)

const (
	PayerMetadataHeader = "Livepeer-Payer-Metadata"
	maxBytes            = 520
	maxPairSize         = 64
	ticketEVKey         = "tev"
	batchEVKey          = "bev"
)

// PayerEVLimits holds the optional per-ticket and per-batch EV ceilings in wei.
type PayerEVLimits struct {
	TicketEV, BatchEV *big.Rat
}

// EncodePayerMetadata rounds the limits down to whole wei and encodes them as form data.
func EncodePayerMetadata(limits PayerEVLimits) string {
	var pairs []string
	for _, entry := range []struct {
		key string
		ev  *big.Rat
	}{{ticketEVKey, limits.TicketEV}, {batchEVKey, limits.BatchEV}} {
		if entry.ev == nil {
			continue
		}
		wei := new(big.Int).Quo(entry.ev.Num(), entry.ev.Denom())
		pair := entry.key + "=" + wei.String()
		if len(pair) <= maxPairSize {
			pairs = append(pairs, pair)
		}
	}
	return strings.Join(pairs, "&")
}

// ParsePayerMetadata validates a single, present metadata header value.
func ParsePayerMetadata(raw string) (PayerEVLimits, error) {
	if len(raw) == 0 || len(raw) > maxBytes {
		return PayerEVLimits{}, fmt.Errorf("must contain between 1 and %d bytes", maxBytes)
	}
	for pair := range strings.SplitSeq(raw, "&") {
		if len(pair) > maxPairSize {
			return PayerEVLimits{}, fmt.Errorf("each form pair must fit in %d bytes", maxPairSize)
		}
		if strings.IndexByte(pair, '=') < 1 {
			return PayerEVLimits{}, errors.New("must contain form key-value pairs")
		}
	}
	values, err := url.ParseQuery(raw)
	if err != nil {
		return PayerEVLimits{}, errors.New("must use valid form encoding")
	}
	ticketEV, err := parseEV(values[ticketEVKey], ticketEVKey)
	if err != nil {
		return PayerEVLimits{}, err
	}
	batchEV, err := parseEV(values[batchEVKey], batchEVKey)
	if err != nil {
		return PayerEVLimits{}, err
	}
	return PayerEVLimits{TicketEV: ticketEV, BatchEV: batchEV}, nil
}

var positiveWei = regexp.MustCompile(`^[1-9][0-9]*$`)

func parseEV(values []string, key string) (*big.Rat, error) {
	if len(values) == 0 {
		return nil, nil
	}
	if len(values) != 1 || !positiveWei.MatchString(values[0]) {
		return nil, fmt.Errorf("%s must be a single positive integer in wei", key)
	}
	ev, _ := new(big.Rat).SetString(values[0])
	return ev, nil
}
