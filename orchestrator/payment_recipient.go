package orchestrator

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"math/big"

	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/livepeer/node/pm"
	"github.com/livepeer/node/pm/wire"
)

// Ported from go-livepeer/pm/recipient.go at bd645a09266833fb859053445d9ac85846330756.
// Originally by Yondon Fu, with parameter authentication by Nico Vergauwen:
// 3159761196f5cafca93cdd6b6b40bead5e4ce80c and 5933bc2cfd57a54799d355aa7c78aa1094074c42.
// The HMAC encodes fixed-width fields followed by the manifest.
// A tokens session appends both rates so the pair cannot be swapped
// without changing the ticket commitment. A zero token price leaves the
// seconds and fixed encoding unchanged.
func (e *PaymentEngine) recipientRand(manifest string, payer ethcommon.Address, params pm.TicketParams, price wire.PriceInfo, tokens wire.TokenPrice) *big.Int {
	h := hmac.New(sha256.New, e.secret[:])
	msg := append([]byte("livepeer/node/payment-recipient/v1"), payer[:]...)
	msg = append(msg, params.Recipient[:]...)
	var field [32]byte
	for _, value := range [...]*big.Int{params.Seed, params.FaceValue, params.WinProb, params.ExpirationBlock} {
		msg = append(msg, value.FillBytes(field[:])...)
	}
	msg = binary.BigEndian.AppendUint64(msg, uint64(price.PricePerUnit))
	msg = binary.BigEndian.AppendUint64(msg, uint64(price.UnitsPerPrice))
	msg = append(msg, params.ExpirationParams.AuxData()...)
	msg = append(msg, manifest...)
	if !tokens.IsZero() {
		var rates [16]byte
		binary.BigEndian.PutUint64(rates[:8], uint64(tokens.InputWeiPerToken))
		binary.BigEndian.PutUint64(rates[8:], uint64(tokens.OutputWeiPerToken))
		msg = append(msg, rates[:]...)
	}
	h.Write(msg)
	return new(big.Int).SetBytes(h.Sum(nil))
}

// Ported from go-livepeer/core/orchestrator.go's AuthToken. Its key is independent
// of the PM recipient secret and remains in memory for this engine's lifetime.
// Originally by Yondon Fu (fae55ea07c327ddd4bac1c3b5ab4d35c375a4772).
func (e *PaymentEngine) authToken(sessionID string, expiration int64) wire.AuthToken {
	h := hmac.New(sha256.New, e.authSecret[:])
	msg := append([]byte(sessionID), new(big.Int).SetInt64(expiration).Bytes()...)
	h.Write(msg)
	return wire.AuthToken{Token: h.Sum(nil), SessionID: sessionID, Expiration: expiration}
}
