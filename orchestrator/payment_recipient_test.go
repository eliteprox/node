package orchestrator

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts"
	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/livepeer/node/eth"
	"github.com/livepeer/node/internal/observability"
	"github.com/livepeer/node/internal/test"
	"github.com/livepeer/node/pm"
	"github.com/livepeer/node/pm/wire"
	"github.com/livepeer/node/redemption"
	"github.com/stretchr/testify/require"
)

func TestRecipientCommitmentKnownAnswer(t *testing.T) {
	e := &PaymentEngine{}
	for i := range e.secret {
		e.secret[i] = byte(i)
	}
	params := pm.TicketParams{
		Recipient: ethcommon.HexToAddress("0x1234"), Seed: big.NewInt(258), FaceValue: big.NewInt(10),
		WinProb: new(big.Int).Rsh(maxWinProb, 1), ExpirationBlock: big.NewInt(90),
		ExpirationParams: &pm.TicketExpirationParams{CreationRound: 5, CreationRoundBlockHash: ethcommon.HexToHash("0x1234")},
	}
	payer := ethcommon.HexToAddress("0x1234567890123456789012345678901234567890")
	price := wire.PriceInfo{PricePerUnit: 6, UnitsPerPrice: 14}
	random := e.recipientRand("manifest", payer, params, price)
	raw := ethcommon.LeftPadBytes(random.Bytes(), 32)
	// Calculated independently with Python hmac and PyCryptodome Keccak.
	require.Equal(t, "09b5c0d38cf39b4791de8666bf52809d168b5ac2b3f7615612f03c24df440250", hex.EncodeToString(raw))
	require.Equal(t, "0xe9409c0e4b55e6d06b3fe306175da0091cf1e784794a3b551847c119a9befeea", crypto.Keccak256Hash(raw).Hex())
	require.NotEqual(t, random, e.recipientRand("another-manifest", payer, params, price))
}

type recipientTestChain struct {
	block, roundStart      int64
	round, roundLength     int64
	validity               int64
	active                 bool
	snapshotErr, activeErr error
	funds                  func(context.Context, pm.PayerFunds) (pm.PayerFunds, error)
	priorRoundHash         func(int64) (ethcommon.Hash, error)
	onActiveCheck          func()
}

func (c *recipientTestChain) Snapshot(context.Context) (pm.ChainSnapshot, error) {
	round := big.NewInt(c.round)
	return pm.ChainSnapshot{Block: big.NewInt(c.block), Round: round, CurrentRound: big.NewInt(c.round), CurrentRoundStartBlock: big.NewInt(c.roundStart), RoundLength: big.NewInt(c.roundLength), TicketValidityPeriod: big.NewInt(c.validity), RoundHash: ethcommon.BigToHash(round)}, c.snapshotErr
}
func (c *recipientTestChain) IsActiveAt(context.Context, ethcommon.Address, pm.ChainSnapshot) (bool, error) {
	if c.onActiveCheck != nil {
		c.onActiveCheck()
	}
	return c.active, c.activeErr
}
func (c *recipientTestChain) RoundHashAt(_ context.Context, round int64, _ pm.ChainSnapshot) (ethcommon.Hash, error) {
	if c.priorRoundHash != nil {
		return c.priorRoundHash(round)
	}
	return ethcommon.BigToHash(big.NewInt(round)), nil
}
func (c *recipientTestChain) PayerFunds(ctx context.Context, _, _ ethcommon.Address) (pm.PayerFunds, error) {
	snapshot, err := c.Snapshot(ctx)
	funds := pm.PayerFunds{Snapshot: snapshot, Deposit: big.NewInt(1000000000), Reserve: big.NewInt(1000000000), WithdrawRound: new(big.Int)}
	if c.funds != nil {
		return c.funds(ctx, funds)
	}
	return funds, err
}

func newRecipientTestEngine(t *testing.T) (*PaymentEngine, *recipientTestChain, *ecdsa.PrivateKey, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "payments.sqlite")
	store, err := OpenRedeemerDB(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	chain := &recipientTestChain{active: true, block: 50, round: 5, roundLength: 1000, validity: 3}
	e, err := NewPaymentEngine(store, chain, ethcommon.HexToAddress("0x1234"), big.NewInt(10), new(big.Int).Sub(maxWinProb, big.NewInt(1)))
	require.NoError(t, err)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	return e, chain, key, path
}

func issueRecipientParams(t *testing.T, e *PaymentEngine, key *ecdsa.PrivateKey) wire.OrchestratorInfo {
	t.Helper()
	return issueRecipientParamsForManifest(t, e, key, "session")
}

func issueRecipientParamsForManifest(t *testing.T, e *PaymentEngine, key *ecdsa.PrivateKey, manifest string) wire.OrchestratorInfo {
	t.Helper()
	challenge, err := e.MakeChallenge(t.Context(), "runner", manifest, crypto.PubkeyToAddress(key.PublicKey), 9, "fixed", "https://orch.example")
	require.NoError(t, err)
	encoded, err := base64.StdEncoding.DecodeString(challenge.PaymentParams)
	require.NoError(t, err)
	info, err := wire.DecodeOrchestratorInfo(encoded)
	require.NoError(t, err)
	return info
}

func recipientPayment(t *testing.T, key *ecdsa.PrivateKey, info wire.OrchestratorInfo, nonces ...uint32) (wire.Payment, wire.SegData) {
	t.Helper()
	payer := crypto.PubkeyToAddress(key.PublicKey)
	p := info.TicketParams
	params := pm.TicketParams{Recipient: ethcommon.BytesToAddress(p.Recipient), FaceValue: new(big.Int).SetBytes(p.FaceValue), WinProb: new(big.Int).SetBytes(p.WinProb), RecipientRandHash: ethcommon.BytesToHash(p.RecipientRandHash), ExpirationBlock: new(big.Int).SetBytes(p.ExpirationBlock)}
	expiration := &pm.TicketExpirationParams{CreationRound: p.Expiration.CreationRound, CreationRoundBlockHash: ethcommon.BytesToHash(p.Expiration.CreationRoundBlockHash)}
	sign := func(msg []byte) []byte {
		sig, err := crypto.Sign(accounts.TextHash(msg), key)
		require.NoError(t, err)
		sig[64] += 27
		return sig
	}
	payment := wire.Payment{PayerAddress: payer.Bytes(), TicketParams: p, Expiration: p.Expiration, ExpectedPrice: info.Price}
	for _, nonce := range nonces {
		ticket := pm.NewTicket(&params, expiration, payer, nonce)
		payment.PayerParams = append(payment.PayerParams, wire.TicketPayerParams{TicketNonce: nonce, Sig: sign(ticket.Hash().Bytes())})
	}
	hash := crypto.Keccak256(nil)
	flatten := append([]byte(info.Auth.SessionID), make([]byte, 32)...)
	flatten = append(flatten, hash...)
	segment := wire.SegData{ManifestID: []byte(info.Auth.SessionID), Hash: hash, Signature: sign(crypto.Keccak256(flatten)), Auth: info.Auth}
	return payment, segment
}

func receiveRecipientPayment(t *testing.T, e *PaymentEngine, key *ecdsa.PrivateKey, info wire.OrchestratorInfo, nonces ...uint32) error {
	t.Helper()
	payment, segment := recipientPayment(t, key, info, nonces...)
	_, _, err := e.Receive(t.Context(), "runner", info.Auth.SessionID, base64.StdEncoding.EncodeToString(wire.EncodePayment(payment)), base64.StdEncoding.EncodeToString(wire.EncodeSegData(segment)))
	return err
}

func requireReplayNonces(t *testing.T, e *PaymentEngine, info wire.OrchestratorInfo, nonces ...uint32) {
	t.Helper()
	var expected ticketNonceBitmap
	for _, nonce := range nonces {
		require.True(t, expected.add(nonce))
	}
	record := e.replayRecords[ethcommon.BytesToHash(info.TicketParams.RecipientRandHash)]
	require.NotNil(t, record)
	require.Equal(t, expected, record.nonces)
}

// Seed the cache at capacity without signing and storing thousands of receipts.
func fillReplayCache(t *testing.T, e *PaymentEngine, payer ethcommon.Address, expiry *big.Int, count int) {
	t.Helper()
	var batch ticketNonceBitmap
	require.True(t, batch.add(1))
	e.mu.Lock()
	defer e.mu.Unlock()
	start := len(e.replayRecords) + 1
	for i := range count {
		hash := ethcommon.BigToHash(big.NewInt(int64(start + i)))
		e.rememberPaymentNoncesLocked(payer, hash, expiry, &batch)
	}
}

func TestRecipientHMACExpirationCopies(t *testing.T) {
	e, _, key, _ := newRecipientTestEngine(t)
	info := issueRecipientParams(t, e, key)
	for _, copies := range []string{"both", "top-level", "nested"} {
		t.Run(copies, func(t *testing.T) {
			payment := wire.Payment{PayerAddress: crypto.PubkeyToAddress(key.PublicKey).Bytes(), TicketParams: info.TicketParams, Expiration: info.TicketParams.Expiration, ExpectedPrice: info.Price}
			if copies == "top-level" {
				// go-livepeer omits the nested copy.
				payment.TicketParams.Expiration = wire.ExpirationParams{}
			} else if copies == "nested" {
				payment.Expiration = wire.ExpirationParams{}
			}
			payment, err := wire.DecodePayment(wire.EncodePayment(payment))
			require.NoError(t, err)
			params, _, err := e.authenticatePayment(payment, info.Auth)
			require.NoError(t, err)
			require.Equal(t, info.TicketParams.Expiration.CreationRound, params.ExpirationParams.CreationRound)
			require.Equal(t, info.TicketParams.Expiration.CreationRoundBlockHash, params.ExpirationParams.CreationRoundBlockHash.Bytes())
			if copies != "nested" {
				payment.Expiration.CreationRound++
			}
			if copies != "top-level" {
				payment.TicketParams.Expiration.CreationRound++
			}
			_, _, err = e.authenticatePayment(payment, info.Auth)
			require.ErrorIs(t, err, ErrInvalidPayment, "the selected expiration must be bound by the HMAC")
		})
	}
}

func TestRecipientHMACRejectsTamperedParameters(t *testing.T) {
	e, _, key, _ := newRecipientTestEngine(t)
	original := issueRecipientParams(t, e, key)
	for name, mutate := range map[string]func(*wire.Payment, *wire.AuthToken){
		"payer":             func(p *wire.Payment, _ *wire.AuthToken) { p.PayerAddress[0] ^= 1 },
		"recipient":         func(p *wire.Payment, _ *wire.AuthToken) { p.TicketParams.Recipient[0] ^= 1 },
		"seed":              func(p *wire.Payment, _ *wire.AuthToken) { p.TicketParams.Seed[0] ^= 1 },
		"face value":        func(p *wire.Payment, _ *wire.AuthToken) { p.TicketParams.FaceValue = big.NewInt(11).Bytes() },
		"win probability":   func(p *wire.Payment, _ *wire.AuthToken) { p.TicketParams.WinProb = big.NewInt(100).Bytes() },
		"expiry block":      func(p *wire.Payment, _ *wire.AuthToken) { p.TicketParams.ExpirationBlock = big.NewInt(91).Bytes() },
		"price numerator":   func(p *wire.Payment, _ *wire.AuthToken) { p.ExpectedPrice.PricePerUnit++ },
		"price denominator": func(p *wire.Payment, _ *wire.AuthToken) { p.ExpectedPrice.UnitsPerPrice++ },
		"no expiration": func(p *wire.Payment, _ *wire.AuthToken) {
			p.Expiration = wire.ExpirationParams{}
			p.TicketParams.Expiration = wire.ExpirationParams{}
		},
		"top round missing": func(p *wire.Payment, _ *wire.AuthToken) { p.Expiration.CreationRound = 0 },
		"top hash missing":  func(p *wire.Payment, _ *wire.AuthToken) { p.Expiration.CreationRoundBlockHash = nil },
		"split expiration": func(p *wire.Payment, _ *wire.AuthToken) {
			p.Expiration.CreationRoundBlockHash = nil
			p.TicketParams.Expiration.CreationRound = 0
		},
		"round conflict": func(p *wire.Payment, _ *wire.AuthToken) { p.TicketParams.Expiration.CreationRound++ },
		"hash conflict": func(p *wire.Payment, _ *wire.AuthToken) {
			p.TicketParams.Expiration.CreationRoundBlockHash = ethcommon.HexToHash("0x4321").Bytes()
		},
		"round omitted": func(p *wire.Payment, _ *wire.AuthToken) { p.TicketParams.Expiration.CreationRound = 0 },
		"hash omitted":  func(p *wire.Payment, _ *wire.AuthToken) { p.TicketParams.Expiration.CreationRoundBlockHash = nil },
		"round": func(p *wire.Payment, _ *wire.AuthToken) {
			p.Expiration.CreationRound++
			p.TicketParams.Expiration.CreationRound++
		},
		"round hash": func(p *wire.Payment, _ *wire.AuthToken) {
			p.Expiration.CreationRoundBlockHash = ethcommon.HexToHash("0x4321").Bytes()
			p.TicketParams.Expiration = p.Expiration
		},
		"commitment":   func(p *wire.Payment, _ *wire.AuthToken) { p.TicketParams.RecipientRandHash[0] ^= 1 },
		"auth token":   func(_ *wire.Payment, a *wire.AuthToken) { a.Token[0] ^= 1 },
		"auth expiry":  func(_ *wire.Payment, a *wire.AuthToken) { a.Expiration++ },
		"auth session": func(_ *wire.Payment, a *wire.AuthToken) { a.SessionID += "-forged" },
	} {
		t.Run(name, func(t *testing.T) {
			info, err := wire.DecodeOrchestratorInfo(wire.EncodeOrchestratorInfo(original))
			require.NoError(t, err)
			p := wire.Payment{PayerAddress: crypto.PubkeyToAddress(key.PublicKey).Bytes(), TicketParams: info.TicketParams, Expiration: info.TicketParams.Expiration, ExpectedPrice: info.Price}
			_, _, err = e.authenticatePayment(p, info.Auth)
			require.NoError(t, err)
			mutate(&p, &info.Auth)
			_, _, err = e.authenticatePayment(p, info.Auth)
			require.ErrorIs(t, err, ErrInvalidPayment)
		})
	}
}

func TestRecipientRejectsUnissuedTermsWithoutCredit(t *testing.T) {
	for _, field := range []string{"face value and win probability", "expiry block", "manifest"} {
		t.Run(field, func(t *testing.T) {
			e, _, key, _ := newRecipientTestEngine(t)
			info := issueRecipientParams(t, e, key)
			payer := crypto.PubkeyToAddress(key.PublicKey)
			payment, segment := recipientPayment(t, key, info, 1)
			switch field {
			case "face value and win probability":
				payment.TicketParams.FaceValue = big.NewInt(11).Bytes()
				payment.TicketParams.WinProb = big.NewInt(100).Bytes()
			case "expiry block":
				payment.TicketParams.ExpirationBlock = big.NewInt(89).Bytes()
			case "manifest":
				_, err := e.MakeChallenge(t.Context(), "runner", "another-session", payer, 9, "fixed", "https://orch.example")
				require.NoError(t, err)
				other, err := e.ChallengeInfo("another-session")
				require.NoError(t, err)
				payment.TicketParams = other.TicketParams
				_, _, err = e.authenticatePayment(payment, segment.Auth)
				require.ErrorIs(t, err, ErrInvalidPayment)
			}
			_, credit, err := e.Receive(t.Context(), "runner", info.Auth.SessionID,
				base64.StdEncoding.EncodeToString(wire.EncodePayment(payment)), base64.StdEncoding.EncodeToString(wire.EncodeSegData(segment)))
			require.ErrorIs(t, err, ErrInvalidPayment)
			require.Nil(t, credit)
			requireNoRecipientCredit(t, e, payer)
			require.NoError(t, receiveRecipientPayment(t, e, key, info, 1))
		})
	}
}

func TestRecipientRequiresConfiguredFaceValueAndWinProb(t *testing.T) {
	e, _, key, _ := newRecipientTestEngine(t)
	info := issueRecipientParams(t, e, key)
	payment, segment := recipientPayment(t, key, info, 1)
	_, _, err := e.authenticatePayment(payment, segment.Auth)
	require.NoError(t, err)
	faceValue, winProb := e.faceValue, e.winProb
	for _, tt := range []struct {
		name               string
		faceValue, winProb *big.Int
	}{
		{"face value", big.NewInt(11), winProb},
		{"win probability", faceValue, big.NewInt(100)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e.faceValue, e.winProb = tt.faceValue, tt.winProb
			_, _, err := e.authenticatePayment(payment, segment.Auth)
			require.ErrorIs(t, err, ErrInvalidPayment)
		})
	}
}

func TestRecipientAuthenticatesNumericWireValues(t *testing.T) {
	e, _, key, _ := newRecipientTestEngine(t)
	info := issueRecipientParams(t, e, key)
	payment, segment := recipientPayment(t, key, info, 1)
	p := &payment.TicketParams
	p.FaceValue = append([]byte{0}, p.FaceValue...)
	p.ExpirationBlock = append([]byte{0}, p.ExpirationBlock...)
	_, _, err := e.authenticatePayment(payment, segment.Auth)
	require.NoError(t, err)
	p.FaceValue = ethcommon.LeftPadBytes(p.FaceValue, 33)
	_, _, err = e.authenticatePayment(payment, segment.Auth)
	require.ErrorIs(t, err, ErrInvalidPayment)
}

func TestRecipientRequiresFullChallengeLifetime(t *testing.T) {
	e, chain, key, _ := newRecipientTestEngine(t)
	chain.block, chain.roundLength, chain.validity = 49, 90, 1
	info := issueRecipientParams(t, e, key)
	require.Equal(t, big.NewInt(89).Bytes(), info.TicketParams.ExpirationBlock)
	require.NoError(t, receiveRecipientPayment(t, e, key, info, 1))
	chain.block++
	payer := crypto.PubkeyToAddress(key.PublicKey)
	_, err := e.MakeChallenge(t.Context(), "runner", "new-session", payer, 9, "fixed", "https://orch.example")
	require.ErrorIs(t, err, errPaymentChallengeUnavailable)
	_, err = e.ChallengeInfo("new-session")
	require.ErrorIs(t, err, ErrMissingChallenge)
	chain.block--
	_, err = e.RefreshChallenge(t.Context(), "session", payer, "https://orch.example")
	require.ErrorIs(t, err, errPaymentChallengeUnavailable, "an older snapshot would shorten the lifetime")
	cached, err := e.ChallengeInfo("session")
	require.NoError(t, err)
	require.Equal(t, info, cached)
}

func TestRecipientRechecksRedemptionEligibility(t *testing.T) {
	for name, update := range map[string]func(*pm.ChainSnapshot){
		"earlier deadline": func(snapshot *pm.ChainSnapshot) {
			snapshot.RoundLength, snapshot.TicketValidityPeriod = big.NewInt(90), big.NewInt(1)
		},
		"same round with a new hash": func(snapshot *pm.ChainSnapshot) {
			snapshot.RoundHash = ethcommon.HexToHash("0x5678")
		},
	} {
		t.Run(name, func(t *testing.T) {
			e, chain, key, _ := newRecipientTestEngine(t)
			info := issueRecipientParams(t, e, key)
			chain.funds = func(_ context.Context, funds pm.PayerFunds) (pm.PayerFunds, error) {
				update(&funds.Snapshot)
				return funds, nil
			}
			require.ErrorIs(t, receiveRecipientPayment(t, e, key, info, 1), ErrInvalidPayment)
			requireNoRecipientCredit(t, e, crypto.PubkeyToAddress(key.PublicKey))
			chain.funds = nil
			require.NoError(t, receiveRecipientPayment(t, e, key, info, 1))
		})
	}
}

func TestRecipientRechecksObservationsAfterPayerFunds(t *testing.T) {
	for _, tt := range []struct {
		name                     string
		l1Block, executionBlock  int64
		latestError, oldestError error
	}{
		{"expired", 90, 0, pm.ErrPayerUnavailable, ErrInvalidPayment},
		{"new direct head", 50, 101, ErrInvalidPayment, eth.ErrObservationUnavailable},
		{"conflicting direct head", 50, 100, eth.ErrObservationUnavailable, eth.ErrObservationUnavailable},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e, chain, key, _ := newRecipientTestEngine(t)
			info := issueRecipientParams(t, e, key)
			if tt.executionBlock != 0 {
				chain.funds = func(_ context.Context, funds pm.PayerFunds) (pm.PayerFunds, error) {
					funds.Snapshot.Number, funds.Snapshot.BlockHash = big.NewInt(100), ethcommon.HexToHash("0x100")
					return funds, nil
				}
			}
			chain.onActiveCheck = func() {
				chain.onActiveCheck = nil
				chain.funds = func(_ context.Context, funds pm.PayerFunds) (pm.PayerFunds, error) {
					funds.Snapshot.Block = big.NewInt(tt.l1Block)
					if tt.executionBlock == 0 {
						funds.Deposit = big.NewInt(1)
					} else {
						funds.Snapshot.Number, funds.Snapshot.BlockHash = big.NewInt(tt.executionBlock), ethcommon.HexToHash("0x101")
						funds.Snapshot.RoundLength, funds.Snapshot.TicketValidityPeriod = big.NewInt(90), big.NewInt(1)
					}
					return funds, nil
				}
				require.ErrorIs(t, receiveRecipientPayment(t, e, key, info, 1), tt.latestError)
			}
			require.ErrorIs(t, receiveRecipientPayment(t, e, key, info, 1), tt.oldestError)
			requireNoRecipientCredit(t, e, crypto.PubkeyToAddress(key.PublicKey))
		})
	}
}

func TestReceiptRequiresCanonicalPriorRoundHash(t *testing.T) {
	e, chain, key, _ := newRecipientTestEngine(t)
	info := issueRecipientParams(t, e, key)
	payer := crypto.PubkeyToAddress(key.PublicKey)
	chain.block, chain.round = 51, 6
	chain.priorRoundHash = func(round int64) (ethcommon.Hash, error) {
		require.EqualValues(t, 5, round)
		return ethcommon.HexToHash("0x8"), nil
	}
	require.ErrorIs(t, receiveRecipientPayment(t, e, key, info, 1), ErrInvalidPayment)
	requireNoRecipientCredit(t, e, payer)
	chain.priorRoundHash = func(int64) (ethcommon.Hash, error) {
		return ethcommon.Hash{}, eth.ErrObservationUnavailable
	}
	require.ErrorIs(t, receiveRecipientPayment(t, e, key, info, 1), eth.ErrObservationUnavailable)
	requireNoRecipientCredit(t, e, payer)
	chain.priorRoundHash = nil
	require.NoError(t, receiveRecipientPayment(t, e, key, info, 1))
}

func TestFailedAdaptiveRefreshObservesExpiry(t *testing.T) {
	legacy, chain, key, _ := newRecipientTestEngine(t)
	sizing := TicketSizing{PayerPolicy: pm.DefaultPayerPolicy(), MeteredTicketSeconds: 3}
	e, err := NewAdaptivePaymentEngine(legacy.store, chain, legacy.recipient, legacy.faceValue, sizing)
	require.NoError(t, err)
	info := issueRecipientParams(t, e, key)
	payer := crypto.PubkeyToAddress(key.PublicKey)
	chain.onActiveCheck = func() {
		chain.onActiveCheck = nil
		chain.block = new(big.Int).SetBytes(info.TicketParams.ExpirationBlock).Int64()
		chain.funds = func(_ context.Context, funds pm.PayerFunds) (pm.PayerFunds, error) {
			funds.Deposit.SetInt64(0)
			return funds, nil
		}
		_, err := e.RefreshChallenge(t.Context(), info.Auth.SessionID, payer, "https://orch.example")
		require.ErrorIs(t, err, pm.ErrPayerUnavailable)
	}
	require.ErrorIs(t, receiveRecipientPayment(t, e, key, info, 1), ErrInvalidPayment)
	requireNoRecipientCredit(t, e, payer)
}

func TestRejectedDirectObservationsKeepReplayGuards(t *testing.T) {
	e, chain, key, _ := newRecipientTestEngine(t)
	info := issueRecipientParams(t, e, key)
	require.NoError(t, receiveRecipientPayment(t, e, key, info, 1))
	head, err := chain.Snapshot(t.Context())
	require.NoError(t, err)
	head.Number, head.BlockHash = big.NewInt(100), ethcommon.HexToHash("0x100")
	require.NoError(t, e.observeSnapshot(head))

	rejected := head
	rejected.Block = big.NewInt(90)
	rejected.Number, rejected.BlockHash = big.NewInt(101), ethcommon.Hash{}
	require.ErrorIs(t, e.observeSnapshot(rejected), eth.ErrObservationUnavailable)
	require.NoError(t, e.observeSnapshot(head), "an unpinned observation cannot supersede the accepted head")
	rejected.Number, rejected.BlockHash = big.NewInt(99), ethcommon.HexToHash("0x99")
	require.ErrorIs(t, e.observeSnapshot(rejected), eth.ErrObservationUnavailable)
	rejected.Number = head.Number
	require.ErrorIs(t, e.observeSnapshot(rejected), eth.ErrObservationUnavailable)
	require.ErrorIs(t, e.observeSnapshot(head), eth.ErrObservationUnavailable, "the competing hashes disqualify both heads")
	require.Equal(t, big.NewInt(50), e.lastSeenBlock)
	require.Equal(t, head.Number, e.lastDirectBlock)
	requireReplayNonces(t, e, info, 1)
}

func requireNoRecipientCredit(t *testing.T, e *PaymentEngine, payer ethcommon.Address) {
	t.Helper()
	balance, err := e.Balance("session")
	require.NoError(t, err)
	require.Zero(t, balance.Sign())
	count, err := e.store.WinningTicketCount(payer)
	require.NoError(t, err)
	require.Zero(t, count)
	require.Empty(t, e.replayRecords)
	require.Empty(t, e.replayCountByPayer)
}

func TestPaymentExpiryWindow(t *testing.T) {
	observed, deadline := big.NewInt(50), big.NewInt(100)
	require.False(t, paymentExpiryInWindow(big.NewInt(50), observed, deadline))
	require.True(t, paymentExpiryInWindow(big.NewInt(51), observed, deadline))
	require.True(t, paymentExpiryInWindow(big.NewInt(90), observed, deadline))
	require.False(t, paymentExpiryInWindow(big.NewInt(91), observed, deadline))
	require.False(t, paymentExpiryInWindow(big.NewInt(90), observed, big.NewInt(90)))
}

func TestRecipientNonceBitmapRejectsReplaysBeforeChainReads(t *testing.T) {
	e, chain, key, _ := newRecipientTestEngine(t)
	info := issueRecipientParams(t, e, key)
	var calls int
	chain.funds = func(_ context.Context, funds pm.PayerFunds) (pm.PayerFunds, error) {
		calls++
		return funds, nil
	}
	for _, nonces := range [][]uint32{{0}, {600}, {7, 8, 7}} {
		require.ErrorIs(t, receiveRecipientPayment(t, e, key, info, nonces...), ErrInvalidPayment)
	}
	require.Zero(t, calls)
	requireNoRecipientCredit(t, e, crypto.PubkeyToAddress(key.PublicKey))

	require.NoError(t, receiveRecipientPayment(t, e, key, info, 599, 8))
	require.NoError(t, receiveRecipientPayment(t, e, key, info, 1, 7))
	require.ErrorIs(t, receiveRecipientPayment(t, e, key, info, 599, 2), ErrInvalidPayment)
	require.Equal(t, 2, calls, "a replay must bypass the chain read")
	require.NoError(t, receiveRecipientPayment(t, e, key, info, 2), "a mixed replay must leave the fresh nonce usable")
	requireReplayNonces(t, e, info, 1, 2, 7, 8, 599)
}

func TestRecipientPayerReplayCapacityAcrossQuotes(t *testing.T) {
	e, chain, key, _ := newRecipientTestEngine(t)
	payer := crypto.PubkeyToAddress(key.PublicKey)
	old := issueRecipientParams(t, e, key)
	require.NoError(t, receiveRecipientPayment(t, e, key, old, 1))
	oldExpiry := new(big.Int).SetBytes(old.TicketParams.ExpirationBlock)
	fillReplayCache(t, e, payer, oldExpiry, maxPaymentReplayRecordsPerPayer-2)

	chain.block++
	newer := issueRecipientParamsForManifest(t, e, key, "second-session")
	require.NoError(t, receiveRecipientPayment(t, e, key, newer, 1))
	_, err := e.RefreshChallenge(t.Context(), old.Auth.SessionID, payer, "https://orch.example")
	require.NoError(t, err)
	refreshed, err := e.ChallengeInfo(old.Auth.SessionID)
	require.NoError(t, err)
	otherSession := issueRecipientParamsForManifest(t, e, key, "third-session")
	require.ErrorIs(t, receiveRecipientPayment(t, e, key, refreshed, 1), errPayerReplayCapacity)
	require.ErrorIs(t, receiveRecipientPayment(t, e, key, otherSession, 1), errPayerReplayCapacity)
	require.NoError(t, receiveRecipientPayment(t, e, key, old, 2))
	requireReplayNonces(t, e, old, 1, 2)
	require.Equal(t, maxPaymentReplayRecordsPerPayer, e.replayCountByPayer[payer])

	otherKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	otherPayer := issueRecipientParamsForManifest(t, e, otherKey, "other-payer")
	require.NoError(t, receiveRecipientPayment(t, e, otherKey, otherPayer, 1))

	chain.block = oldExpiry.Int64()
	require.NoError(t, receiveRecipientPayment(t, e, key, refreshed, 1), "the receipt's chain observation should free expired capacity")
	require.Len(t, e.replayRecords, 3)
	require.Len(t, e.replayByExpiry, 1)
	require.Equal(t, 2, e.replayCountByPayer[payer])
	require.ErrorIs(t, receiveRecipientPayment(t, e, key, newer, 1), ErrInvalidPayment)
	chain.block--
	require.ErrorIs(t, receiveRecipientPayment(t, e, key, old, 3), ErrInvalidPayment)
	requireReplayNonces(t, e, refreshed, 1)
	requireReplayNonces(t, e, otherPayer, 1)
}

func TestRecipientConcurrentReceiptsAtPayerReplayCapacity(t *testing.T) {
	for _, tc := range []struct {
		name         string
		sameQuote    bool
		wantAccepted int
	}{
		{name: "distinct quotes", wantAccepted: 1},
		{name: "disjoint batches on one quote", sameQuote: true, wantAccepted: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, chain, key, _ := newRecipientTestEngine(t)
			payer := crypto.PubkeyToAddress(key.PublicKey)
			first := issueRecipientParams(t, e, key)
			second := first
			if !tc.sameQuote {
				second = issueRecipientParamsForManifest(t, e, key, "second-session")
			}
			fillReplayCache(t, e, payer, new(big.Int).SetBytes(first.TicketParams.ExpirationBlock), maxPaymentReplayRecordsPerPayer-1)

			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			checkedCapacity := make(chan struct{})
			chain.onActiveCheck = func() {
				select {
				case checkedCapacity <- struct{}{}:
				case <-checkedCapacity:
				case <-ctx.Done():
				}
			}
			results := make(chan error, 2)
			for i, info := range []wire.OrchestratorInfo{first, second} {
				payment, segment := recipientPayment(t, key, info, uint32(i+1))
				paymentHeader := base64.StdEncoding.EncodeToString(wire.EncodePayment(payment))
				segmentHeader := base64.StdEncoding.EncodeToString(wire.EncodeSegData(segment))
				go func() {
					_, _, err := e.Receive(ctx, "runner", info.Auth.SessionID, paymentHeader, segmentHeader)
					results <- err
				}()
			}
			var accepted int
			for range 2 {
				if err := <-results; err == nil {
					accepted++
				} else {
					require.ErrorIs(t, err, errPayerReplayCapacity)
				}
			}
			require.NoError(t, ctx.Err(), "both receipts should pass the initial capacity check")
			require.Equal(t, tc.wantAccepted, accepted)
			require.Len(t, e.replayRecords, maxPaymentReplayRecordsPerPayer)
			require.Equal(t, maxPaymentReplayRecordsPerPayer, e.replayCountByPayer[payer])
			if tc.sameQuote {
				requireReplayNonces(t, e, first, 1, 2)
				balance, err := e.Balance(first.Auth.SessionID)
				require.NoError(t, err)
				expected := new(big.Rat).SetFrac(new(big.Int).Mul(e.faceValue, e.winProb), maxWinProb)
				require.Zero(t, balance.Cmp(expected.Mul(expected, big.NewRat(2, 1))))
			}
		})
	}
}

func TestRecipientBatchReplayAndExpiry(t *testing.T) {
	e, chain, key, _ := newRecipientTestEngine(t)
	e.metrics = observability.New("orchestrator")
	chain.roundLength = 80
	info := issueRecipientParams(t, e, key)
	require.NoError(t, receiveRecipientPayment(t, e, key, info, 1))
	balance, err := e.Balance("session")
	require.NoError(t, err)
	balance.SetInt64(-1)
	before, err := e.Balance("session")
	require.NoError(t, err)
	require.Positive(t, before.Sign(), "callers must not mutate accounting state")
	challenges := test.MetricSum(t, e.metrics.Registry, "payment_operations_total", map[string]string{"operation": "challenge"})
	olderPayment, olderSegment := recipientPayment(t, key, info, 2)
	paymentHeader := base64.StdEncoding.EncodeToString(wire.EncodePayment(olderPayment))
	segmentHeader := base64.StdEncoding.EncodeToString(wire.EncodeSegData(olderSegment))
	chain.block, chain.roundStart, chain.round = 80, 80, 6
	_, err = e.RefreshChallenge(t.Context(), "session", crypto.PubkeyToAddress(key.PublicKey), "https://orch.example")
	require.NoError(t, err)
	require.Equal(t, challenges, test.MetricSum(t, e.metrics.Registry, "payment_operations_total", map[string]string{"operation": "challenge"}))
	require.EqualValues(t, 1, test.MetricSum(t, e.metrics.Registry, "payment_operations_total", map[string]string{"operation": "refresh", "outcome": "success"}))
	require.EqualValues(t, 1, test.MetricSum(t, e.metrics.Registry, "payment_operation_duration_seconds", map[string]string{"operation": "refresh"}))
	require.Equal(t, challenges, test.MetricSum(t, e.metrics.Registry, "payment_operation_duration_seconds", map[string]string{"operation": "challenge"}))
	// A newer valid auth token cannot reset nonce tracking for old PM params.
	info.Auth = e.authToken("session", time.Now().Add(2*time.Hour).Unix())
	require.ErrorIs(t, receiveRecipientPayment(t, e, key, info, 1), ErrInvalidPayment)
	after, err := e.Balance("session")
	require.NoError(t, err)
	require.Equal(t, before.RatString(), after.RatString(), "replay cannot add credit")
	_, _, err = e.Receive(t.Context(), "runner", "session", paymentHeader, segmentHeader)
	require.NoError(t, err, "unexpired payments signed before refresh still authenticate")
	_, _, err = e.Receive(t.Context(), "runner", "session", paymentHeader, segmentHeader)
	require.ErrorIs(t, err, ErrInvalidPayment)
	chain.block = 90
	require.NoError(t, e.PruneControlState(t.Context()))
	require.Empty(t, e.replayRecords)
	require.Empty(t, e.replayCountByPayer)
	require.Empty(t, e.replayByExpiry)
	chain.block = 89
	require.ErrorIs(t, receiveRecipientPayment(t, e, key, info, 1), ErrInvalidPayment, "a backward observation cannot revive pruned replay state")
	chain.block = 90
	newInfo := issueRecipientParams(t, e, key)
	require.NoError(t, receiveRecipientPayment(t, e, key, newInfo, 1))
	require.EqualValues(t, 3, test.MetricSum(t, e.metrics.Registry, "payment_tickets_total", map[string]string{"kind": "accepted"}))
	require.EqualValues(t, 3, test.MetricSum(t, e.metrics.Registry, "payment_operations_total", map[string]string{"operation": "receive", "outcome": "success"}))
}

func TestRecipientRestartRotatesSecretsAndPreservesWinningTickets(t *testing.T) {
	e, chain, key, path := newRecipientTestEngine(t)
	info := issueRecipientParams(t, e, key)
	require.NoError(t, receiveRecipientPayment(t, e, key, info, 1))
	winner, err := e.store.SelectEarliestWinningTicket(crypto.PubkeyToAddress(key.PublicKey), 0)
	require.NoError(t, err)
	require.NotNil(t, winner)
	require.NoError(t, e.store.Close())
	store, err := OpenRedeemerDB(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	restarted, err := NewPaymentEngine(store, chain, e.recipient, e.faceValue, e.winProb)
	require.NoError(t, err)
	_, err = restarted.ChallengeInfo("session")
	require.ErrorIs(t, err, ErrMissingChallenge)
	fresh := issueRecipientParams(t, restarted, key)
	// Even a current auth token cannot authenticate the prior recipient's params.
	previousAuth := info.Auth
	info.Auth = fresh.Auth
	require.ErrorIs(t, receiveRecipientPayment(t, restarted, key, info, 1), ErrInvalidPayment)
	retained, err := store.SelectEarliestWinningTicket(crypto.PubkeyToAddress(key.PublicKey), 0)
	require.NoError(t, err)
	require.Equal(t, winner, retained)
	// Conversely, current PM params cannot reuse the previous auth token.
	fresh.Auth = previousAuth
	require.ErrorIs(t, receiveRecipientPayment(t, restarted, key, fresh, 1), ErrInvalidPayment)
	fresh.Auth = info.Auth
	require.NoError(t, receiveRecipientPayment(t, restarted, key, fresh, 1))
}

func TestRecipientConcurrentReplay(t *testing.T) {
	e, _, key, _ := newRecipientTestEngine(t)
	e.metrics = observability.New("orchestrator")
	info := issueRecipientParams(t, e, key)
	payment, segment := recipientPayment(t, key, info, 1, 2)
	paymentHeader := base64.StdEncoding.EncodeToString(wire.EncodePayment(payment))
	segmentHeader := base64.StdEncoding.EncodeToString(wire.EncodeSegData(segment))
	start := make(chan struct{})
	results := make(chan error, 32)
	for range cap(results) {
		go func() {
			<-start
			_, _, err := e.Receive(t.Context(), "runner", "session", paymentHeader, segmentHeader)
			results <- err
		}()
	}
	close(start)
	accepted := 0
	for range cap(results) {
		if err := <-results; err == nil {
			accepted++
		} else {
			require.ErrorIs(t, err, ErrInvalidPayment)
		}
	}
	require.Equal(t, 1, accepted)
	require.EqualValues(t, 2, test.MetricSum(t, e.metrics.Registry, "payment_tickets_total", map[string]string{"kind": "accepted"}))
	require.EqualValues(t, 2, test.MetricSum(t, e.metrics.Registry, "payment_tickets_total", map[string]string{"kind": "winning"}))
	require.Positive(t, test.MetricSum(t, e.metrics.Registry, "payment_credit_eth_total", nil))
	requireReplayNonces(t, e, info, 1, 2)
	count, err := e.store.WinningTicketCount(crypto.PubkeyToAddress(key.PublicKey))
	require.NoError(t, err)
	require.Equal(t, 2, count)
	balance, err := e.Balance("session")
	require.NoError(t, err)
	expected := new(big.Rat).Mul(new(big.Rat).SetFrac(e.faceValue, maxWinProb), new(big.Rat).SetInt(e.winProb))
	expected.Mul(expected, big.NewRat(2, 1))
	require.Zero(t, balance.Cmp(expected), "concurrent replays must credit the batch once")
}

func TestInactiveOrchestratorDoesNotIssuePaidChallenge(t *testing.T) {
	e, chain, key, _ := newRecipientTestEngine(t)
	info := issueRecipientParams(t, e, key)
	chain.block = 90
	chain.active = false
	payer := crypto.PubkeyToAddress(key.PublicKey)
	_, err := e.MakeChallenge(t.Context(), "runner", "new-session", payer, 9, "fixed", "https://orch.example")
	require.ErrorContains(t, err, "not active")
	_, err = e.ChallengeInfo("new-session")
	require.ErrorIs(t, err, ErrMissingChallenge)
	chain.block, chain.active = 89, true
	require.ErrorIs(t, receiveRecipientPayment(t, e, key, info, 1), ErrInvalidPayment, "the activity refusal still observed expiry")
	requireNoRecipientCredit(t, e, payer)
}

func TestRecipientRejectsParametersOnceRedemptionPrepared(t *testing.T) {
	e, _, key, _ := newRecipientTestEngine(t)
	info := issueRecipientParams(t, e, key)
	require.NoError(t, receiveRecipientPayment(t, e, key, info, 1))
	before, err := e.Balance("session")
	require.NoError(t, err)
	ticket, err := e.store.SelectEarliestWinningTicket(crypto.PubkeyToAddress(key.PublicKey), 0)
	require.NoError(t, err)
	require.NotNil(t, ticket)
	// A redemption may reveal the randomness even when this recipient's chain
	// observation still precedes parameter expiry.
	require.NoError(t, e.store.RecordPrepared(t.Context(), ticket, eth.SignedTransaction{Hash: ethcommon.HexToHash("0x1234"), Raw: []byte{1}, From: e.recipient, Nonce: 1}))
	require.ErrorIs(t, receiveRecipientPayment(t, e, key, info, 2), ErrInvalidPayment)
	after, err := e.Balance("session")
	require.NoError(t, err)
	require.Equal(t, before.RatString(), after.RatString())
}

func TestRecipientStorageFailureDoesNotPublishCreditOrConsumeNonces(t *testing.T) {
	e, _, key, _ := newRecipientTestEngine(t)
	e.metrics = observability.New("orchestrator")
	info := issueRecipientParams(t, e, key)
	_, err := e.store.db.Exec(`CREATE TRIGGER reject_second_ticket BEFORE INSERT ON winning_tickets
		WHEN NEW.ticket_nonce=2 BEGIN SELECT RAISE(ABORT, 'storage failure'); END`)
	require.NoError(t, err)
	require.ErrorContains(t, receiveRecipientPayment(t, e, key, info, 1, 2), "storage failure")
	require.EqualValues(t, 1, test.MetricSum(t, e.metrics.Registry, "payment_operations_total", map[string]string{"operation": "receive", "outcome": "error"}))
	require.Zero(t, test.MetricSum(t, e.metrics.Registry, "payment_operations_total", map[string]string{"operation": "receive", "outcome": "success"}))
	payer := crypto.PubkeyToAddress(key.PublicKey)
	requireNoRecipientCredit(t, e, payer)
	require.Zero(t, test.MetricSum(t, e.metrics.Registry, "payment_tickets_total", nil))
	require.Zero(t, test.MetricSum(t, e.metrics.Registry, "payment_credit_eth_total", nil))
	_, err = e.store.db.Exec(`DROP TRIGGER reject_second_ticket`)
	require.NoError(t, err)
	require.NoError(t, receiveRecipientPayment(t, e, key, info, 1, 2), "storage failure must leave both nonces retryable")
	count, err := e.store.WinningTicketCount(payer)
	require.NoError(t, err)
	require.Equal(t, 2, count)
}

func TestPaidFailureOutcomes(t *testing.T) {
	for _, cause := range []string{
		"funding", "withdrawal", "face_value", "liability", "capacity", "payer replay capacity", "queue capacity", "rpc", "storage",
		"cancelled", "unhashed segment", "tampered hash", "challenge snapshot",
		"challenge active", "challenge cancelled", "challenge timeout", "challenge capacity",
	} {
		t.Run(cause, func(t *testing.T) {
			e, chain, key, _ := newRecipientTestEngine(t)
			registry, server := reviewServer(t, "http://127.0.0.1:1")
			defer server.Close()
			registry.SetWeiPerUSD(big.NewRat(1, 1))
			require.NoError(t, registry.AddStatic(StaticRunner{ID: "runner", App: "model", Mode: "single-shot", RunnerURL: "http://127.0.0.1:1", Capacity: 1, PriceInfo: priceInfo{Price: "9", Currency: "usd", Unit: "fixed"}}))
			server.SetPayment(e)
			info := issueRecipientParams(t, e, key)
			nonces := []uint32{1}
			operation, outcome, appOutcome := "receive", "rejected", "rejected"
			var replayExpiry *big.Int
			switch cause {
			case "capacity":
				require.NoError(t, receiveRecipientPayment(t, e, key, info, 1))
				replayExpiry = new(big.Int).SetBytes(info.TicketParams.ExpirationBlock)
				for remaining := maxPaymentReplayRecords - 1; remaining > 0; {
					count := min(remaining, maxPaymentReplayRecordsPerPayer)
					payer := ethcommon.BigToAddress(big.NewInt(int64(remaining)))
					fillReplayCache(t, e, payer, replayExpiry, count)
					remaining -= count
				}
				require.NoError(t, receiveRecipientPayment(t, e, key, info, 2), "an existing record can accept fresh nonces at global capacity")
				chain.block++
				info = issueRecipientParams(t, e, key)
				outcome, appOutcome = "capacity", "capacity"
			case "payer replay capacity":
				payer := crypto.PubkeyToAddress(key.PublicKey)
				replayExpiry = new(big.Int).SetBytes(info.TicketParams.ExpirationBlock)
				fillReplayCache(t, e, payer, replayExpiry, maxPaymentReplayRecordsPerPayer)
				chain.block++
				info = issueRecipientParams(t, e, key)
				outcome, appOutcome = "payer_replay_capacity", "capacity"
			case "queue capacity":
				require.NoError(t, e.store.Bind(t.Context(), redemption.Binding{ChainID: "1", Controller: ethcommon.HexToAddress("0x1000"), Role: "orchestrator", Destination: "chain"}, redemption.Limits{Pending: 1, PerRecipient: 1}, nil))
				nonces = []uint32{1, 2}
				outcome, appOutcome = "capacity", "capacity"
			case "rpc", "storage":
				outcome, appOutcome = "error", "error"
			case "cancelled":
				outcome, appOutcome = "cancelled", "client_cancelled"
			case "challenge capacity":
				for n := range 100000 {
					e.sessions[strconv.Itoa(n)] = nil
				}
				operation, outcome, appOutcome = "challenge", "capacity", "capacity"
			case "challenge snapshot":
				chain.snapshotErr = syscall.ECONNREFUSED
				operation, outcome, appOutcome = "challenge", "connection_refused", "error"
			case "challenge active":
				chain.activeErr = errors.New("RPC unavailable")
				operation, outcome, appOutcome = "challenge", "error", "error"
			case "challenge cancelled":
				chain.snapshotErr = context.Canceled
				operation, outcome, appOutcome = "challenge", "cancelled", "client_cancelled"
			case "challenge timeout":
				chain.snapshotErr = context.DeadlineExceeded
				operation, outcome, appOutcome = "challenge", "timeout", "error"
			case "liability":
				require.NoError(t, receiveRecipientPayment(t, e, key, info, 1))
				nonces = []uint32{2, 3}
			}
			chain.funds = func(ctx context.Context, funds pm.PayerFunds) (pm.PayerFunds, error) {
				switch cause {
				case "funding":
					funds.Reserve.SetInt64(0)
				case "withdrawal":
					funds.WithdrawRound.Set(funds.Snapshot.Round)
				case "face_value":
					funds.Deposit.SetInt64(1)
				case "liability":
					funds.Deposit.SetInt64(10)
					funds.Reserve.SetInt64(10)
				case "rpc":
					return pm.PayerFunds{}, errors.New("RPC unavailable")
				case "cancelled":
					return pm.PayerFunds{}, ctx.Err()
				}
				return funds, nil
			}
			if cause == "storage" {
				_, err := e.store.db.Exec(`CREATE TRIGGER reject_ticket BEFORE INSERT ON winning_tickets BEGIN SELECT RAISE(ABORT,'storage failure'); END`)
				require.NoError(t, err)
			}
			status := 400
			if cause == "capacity" || cause == "queue capacity" {
				status = 503
			}
			if cause == "payer replay capacity" {
				status = 429
			}
			request := httptest.NewRequest("POST", "/apps/runner/app", nil)
			if operation == "receive" {
				payment, segment := recipientPayment(t, key, info, nonces...)
				if replayExpiry != nil {
					payment.PayerParams[0].Sig = make([]byte, 65)
				}
				if cause == "unhashed segment" {
					flatten := append(append([]byte(info.Auth.SessionID), make([]byte, 32)...), segment.Hash...)
					signature, err := crypto.Sign(accounts.TextHash(flatten), key)
					require.NoError(t, err)
					signature[64] += 27
					segment.Signature, status = signature, 403
				} else if cause == "tampered hash" {
					segment.Hash[0] ^= 1
					status = 403
				}
				request.Header.Set("Livepeer-Payment", base64.StdEncoding.EncodeToString(wire.EncodePayment(payment)))
				request.Header.Set("Livepeer-Segment", base64.StdEncoding.EncodeToString(wire.EncodeSegData(segment)))
			} else {
				status = 502
				request.Header.Set("Livepeer-Payer-Address", crypto.PubkeyToAddress(key.PublicKey).Hex())
			}
			if cause == "cancelled" {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				request = request.WithContext(ctx)
			}
			response := httptest.NewRecorder()
			beforeDuration := test.MetricSum(t, e.metrics.Registry, "payment_operation_duration_seconds", map[string]string{"operation": operation})
			server.ServeHTTP(response, request)
			require.Equal(t, status, response.Code, response.Body.String())
			require.EqualValues(t, 1, test.MetricSum(t, e.metrics.Registry, "payment_operations_total", map[string]string{"operation": operation, "outcome": outcome}))
			require.Equal(t, beforeDuration+1, test.MetricSum(t, e.metrics.Registry, "payment_operation_duration_seconds", map[string]string{"operation": operation}))
			require.EqualValues(t, 1, test.MetricSum(t, e.metrics.Registry, "app_calls_total", map[string]string{"outcome": appOutcome}))
			require.Zero(t, test.MetricSum(t, e.metrics.Registry, "upstream_requests_total", nil))
			if replayExpiry != nil {
				chain.block = replayExpiry.Int64()
				require.NoError(t, receiveRecipientPayment(t, e, key, info, nonces...), "a valid payment can retry after records expire")
				require.Len(t, e.replayRecords, 1)
				require.Len(t, e.replayCountByPayer, 1)
			}
			if cause == "queue capacity" {
				require.Empty(t, e.replayRecords)
				binding, err := e.store.Binding(t.Context())
				require.NoError(t, err)
				require.NoError(t, e.store.Bind(t.Context(), binding, redemption.Limits{Pending: 2, PerRecipient: 2}, nil))
				require.NoError(t, receiveRecipientPayment(t, e, key, info, nonces...), "overload leaves the receipt retryable")
			}
		})
	}

}

func TestAdaptiveChallengeAndRefreshFundingFailures(t *testing.T) {
	for _, tc := range []struct {
		name   string
		funds  func(pm.PayerFunds) (pm.PayerFunds, error)
		status int
	}{
		{"payer RPC", func(pm.PayerFunds) (pm.PayerFunds, error) {
			return pm.PayerFunds{}, errors.New("RPC unavailable")
		}, http.StatusBadGateway},
		{"empty deposit", func(funds pm.PayerFunds) (pm.PayerFunds, error) {
			funds.Deposit.SetInt64(0)
			return funds, nil
		}, http.StatusBadRequest},
		{"unlocking funds", func(funds pm.PayerFunds) (pm.PayerFunds, error) {
			funds.WithdrawRound.Add(funds.Snapshot.Round, big.NewInt(1))
			return funds, nil
		}, http.StatusBadRequest},
		{"funds committed to a pending win", func(funds pm.PayerFunds) (pm.PayerFunds, error) {
			funds.Deposit.SetInt64(3)
			funds.Reserve.SetInt64(12)
			return funds, nil
		}, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			legacy, chain, key, _ := newRecipientTestEngine(t)
			require.NoError(t, receiveRecipientPayment(t, legacy, key, issueRecipientParams(t, legacy, key), 1))
			sizing := TicketSizing{PayerPolicy: pm.DefaultPayerPolicy(), MeteredTicketSeconds: 3}
			engine, err := NewAdaptivePaymentEngine(legacy.store, chain, legacy.recipient, big.NewInt(100), sizing)
			require.NoError(t, err)
			registry, server := reviewServer(t, "http://127.0.0.1:1")
			defer server.Close()
			registry.SetWeiPerUSD(big.NewRat(1, 1))
			require.NoError(t, registry.AddStatic(StaticRunner{ID: "runner", App: "model", Mode: "single-shot", RunnerURL: "http://127.0.0.1:1", Capacity: 1, PriceInfo: priceInfo{Price: "9", Currency: "usd", Unit: "fixed"}}))
			server.SetPayment(engine)
			payer := crypto.PubkeyToAddress(key.PublicKey).Hex()
			requestChallenge := func() *httptest.ResponseRecorder {
				request := httptest.NewRequest(http.MethodPost, "/apps/runner/app", nil)
				request.Header.Set("Livepeer-Payer-Address", payer)
				response := httptest.NewRecorder()
				server.ServeHTTP(response, request)
				return response
			}
			response := requestChallenge()
			require.Equal(t, http.StatusPaymentRequired, response.Code, response.Body.String())
			var original Challenge
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &original))

			chain.funds = func(_ context.Context, funds pm.PayerFunds) (pm.PayerFunds, error) { return tc.funds(funds) }
			response = requestChallenge()
			require.Equal(t, tc.status, response.Code, response.Body.String())
			require.Len(t, engine.sessions, 1, "a failed challenge must leave the session map unchanged")
			refresh := mustJSON(t, map[string]string{"sender": payer, "manifest_id": original.ManifestID})
			response = httptest.NewRecorder()
			server.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/refresh-payment", bytes.NewReader(refresh)))
			require.Equal(t, tc.status, response.Code, response.Body.String())
			current, err := engine.ChallengeForManifest("runner", original.ManifestID, registry.service)
			require.NoError(t, err)
			require.Equal(t, original, current)
		})
	}
}

func TestQuoteAccountsForOtherRecipientLiability(t *testing.T) {
	legacy, chain, key, _ := newRecipientTestEngine(t)
	info := issueRecipientParams(t, legacy, key)
	var nonces []uint32
	for nonce := uint32(1); nonce <= 16; nonce++ {
		nonces = append(nonces, nonce)
	}
	require.NoError(t, receiveRecipientPayment(t, legacy, key, info, nonces...))

	chain.funds = func(_ context.Context, funds pm.PayerFunds) (pm.PayerFunds, error) {
		funds.Deposit.SetInt64(100)
		funds.Reserve.SetInt64(100)
		return funds, nil
	}
	sizing := TicketSizing{PayerPolicy: pm.DefaultPayerPolicy(), MeteredTicketSeconds: 3}
	engine, err := NewAdaptivePaymentEngine(legacy.store, chain, ethcommon.HexToAddress("0x5678"), big.NewInt(100), sizing)
	require.NoError(t, err)
	quote := issueRecipientParams(t, engine, key)
	require.Equal(t, big.NewInt(40).Bytes(), quote.TicketParams.FaceValue)
	chain.funds = nil
	_, err = engine.RefreshChallenge(t.Context(), quote.Auth.SessionID, crypto.PubkeyToAddress(key.PublicKey), "https://orch.example")
	require.NoError(t, err)
	refreshed, err := engine.ChallengeInfo(quote.Auth.SessionID)
	require.NoError(t, err)
	require.NotEqual(t, quote.TicketParams.FaceValue, refreshed.TicketParams.FaceValue)
	require.NoError(t, receiveRecipientPayment(t, engine, key, quote, 1))
}

func TestLiveChargeObservesOnlyDebitAttempts(t *testing.T) {
	e, _, key, _ := newRecipientTestEngine(t)
	e.metrics = observability.New("orchestrator")
	_, err := e.MakeChallenge(t.Context(), "runner", "session", crypto.PubkeyToAddress(key.PublicKey), 9, "seconds", "https://orch.example")
	require.NoError(t, err)
	e.sessions["session"].balance.SetInt64(18)
	now := time.Now()
	require.NoError(t, e.Charge(t.Context(), "session", now))
	for range 3 {
		require.NoError(t, e.Charge(t.Context(), "session", now.Add(100*time.Millisecond)))
	}
	require.Zero(t, test.MetricSum(t, e.metrics.Registry, "payment_operations_total", map[string]string{"operation": "charge"}))
	require.NoError(t, e.Charge(t.Context(), "session", now.Add(time.Second)))
	require.ErrorIs(t, e.Charge(t.Context(), "session", now.Add(3*time.Second)), ErrInsufficientBalance)
	require.EqualValues(t, 1, test.MetricSum(t, e.metrics.Registry, "payment_operations_total", map[string]string{"operation": "charge", "outcome": "success"}))
	require.EqualValues(t, 1, test.MetricSum(t, e.metrics.Registry, "payment_operations_total", map[string]string{"operation": "charge", "outcome": "insufficient_balance"}))
}

// Warm admission and refusal cases adapt Mike Zupper's PR #1
// orchestrator/chainview_test.go at bbe126e5eddbf59f9cc9f94d3c37703215c26850.
// Copyright (c) 2017 Livepeer; MIT notice in LICENSE.
func TestPaymentsAndReadinessUseObservedRecipient(t *testing.T) {
	e, _, key, _ := newRecipientTestEngine(t)
	f, chain, _ := newObservedPaymentChain(t, e.recipient)
	e.chain = chain
	registry := NewRegistry("", "https://orch.example", time.Second, time.Minute)
	ready := &paidReadiness{storage: true, completed: time.Now(), workerCompleted: time.Now(), observer: chain.Observer}
	f.Reset()
	info := issueRecipientParams(t, e, key)
	require.NoError(t, receiveRecipientPayment(t, e, key, info, 1))
	require.True(t, ready.ready(registry), "current local activity overrides an older unavailable dependency check")
	require.Zero(t, f.Stats().Calls["BondingManager.isActiveTranscoder"], "warm challenge, receipt, and readiness activity must be local")
	before, err := e.Balance("session")
	require.NoError(t, err)
	ready.chain, ready.active = true, true // Simulate the preceding periodic check.
	f.Update(func(s *test.ChainState) {
		s.Parent, s.Hash = s.Hash, ethcommon.HexToHash("0xfeed")
		s.Number++
		s.L1Block++
		s.Timestamp = uint64(time.Now().Unix())
		s.Fail = "BondingManager.isActiveTranscoder"
	})
	require.Eventually(t, func() bool {
		snapshot, err := chain.Snapshot(t.Context())
		return err == nil && snapshot.Block.Int64() == 51
	}, 7*time.Second, 10*time.Millisecond)
	f.Reset()
	require.False(t, ready.ready(registry), "readiness must refuse between periodic checks")
	require.Error(t, receiveRecipientPayment(t, e, key, info, 2))
	after, err := e.Balance("session")
	require.NoError(t, err)
	require.Equal(t, before.RatString(), after.RatString())
	requireReplayNonces(t, e, info, 1)
	require.Zero(t, f.Stats().Calls["BondingManager.isActiveTranscoder"], "unknown state must refuse without a request-triggered retry")
}

func TestAdaptiveReceiptChecksActualBatchAndConsumesOverflowNonces(t *testing.T) {
	legacy, chain, _, _ := newRecipientTestEngine(t)
	e, err := NewAdaptivePaymentEngine(legacy.store, chain, legacy.recipient, big.NewInt(214), TicketSizing{
		PayerPolicy: pm.DefaultPayerPolicy(), MeteredTicketSeconds: 3,
	})
	require.NoError(t, err)
	e.metrics = observability.New("orchestrator")
	e.secret = [32]byte{37}
	key, err := crypto.ToECDSA(ethcommon.LeftPadBytes([]byte{7}, 32))
	require.NoError(t, err)
	payer := crypto.PubkeyToAddress(key.PublicKey)

	// Fix the quote's seed so the selected winning nonces are reproducible.
	info := issueRecipientParams(t, e, key)
	payment, _ := recipientPayment(t, key, info)
	params, _, err := e.authenticatePayment(payment, info.Auth)
	require.NoError(t, err)
	params.Seed.SetInt64(1)
	random := e.recipientRand("session", payer, params, info.Price)
	info.TicketParams.Seed = params.Seed.Bytes()
	info.TicketParams.RecipientRandHash = crypto.Keccak256(ethcommon.LeftPadBytes(random.Bytes(), 32))

	var winners, losers []uint32
	validator := pm.NewValidator(pm.DefaultSigVerifier{})
	for nonce := uint32(1); nonce < 600 && (len(winners) < 3 || len(losers) < 10); nonce++ {
		payment, _ := recipientPayment(t, key, info, nonce)
		if validator.IsWinningTicket(pm.NewTicket(&params, params.ExpirationParams, payer, nonce), payment.PayerParams[0].Sig, random) {
			winners = append(winners, nonce)
		} else {
			losers = append(losers, nonce)
		}
	}
	require.GreaterOrEqual(t, len(winners), 3)
	require.GreaterOrEqual(t, len(losers), 10)

	server := &Server{payment: e}
	submit := func(nonces ...uint32) int {
		payment, segment := recipientPayment(t, key, info, nonces...)
		req := httptest.NewRequest(http.MethodPost, "/", nil)
		req.Header.Set("Livepeer-Payment", base64.StdEncoding.EncodeToString(wire.EncodePayment(payment)))
		req.Header.Set("Livepeer-Segment", base64.StdEncoding.EncodeToString(wire.EncodeSegData(segment)))
		w := httptest.NewRecorder()
		_, ok := server.paidReceipt(w, req, "runner", priceInfo{Price: "9", Currency: "wei", Unit: "fixed"})
		if ok {
			return http.StatusOK
		}
		return w.Code
	}

	deposit, reserve := int64(1_000_000), int64(213)
	chain.funds = func(_ context.Context, funds pm.PayerFunds) (pm.PayerFunds, error) {
		funds.Deposit.SetInt64(deposit)
		funds.Reserve.SetInt64(reserve)
		return funds, nil
	}
	require.Equal(t, http.StatusBadRequest, submit(losers[0]))
	reserve = 0
	require.Equal(t, http.StatusBadRequest, submit(losers[0]))
	deposit = 0
	require.Equal(t, http.StatusBadRequest, submit(losers[0]))
	deposit, reserve = 1_000_000, 428

	// A larger batch fails the risk limits even when all tickets lose.
	require.Equal(t, http.StatusBadRequest, submit(losers[:10]...))
	requireNoRecipientCredit(t, e, payer)

	// The five-ticket batch passes the risk check, but only two wins are funded.
	require.Equal(t, http.StatusBadRequest, submit(append(winners[:3:3], losers[:2]...)...))
	balance, err := e.Balance("session")
	require.NoError(t, err)
	require.Zero(t, balance.Sign())
	count, err := e.store.WinningTicketCount(payer)
	require.NoError(t, err)
	require.Zero(t, count)
	requireReplayNonces(t, e, info, append(winners[:3:3], losers[:2]...)...)
	require.EqualValues(t, 3, test.MetricSum(t, e.metrics.Registry, "payment_collateral_rejections_total", map[string]string{"reason": "batch_risk"}))
	require.EqualValues(t, 1, test.MetricSum(t, e.metrics.Registry, "payment_collateral_rejections_total", map[string]string{"reason": "winning_payout"}))

	reserve = 10_000
	require.Equal(t, http.StatusForbidden, submit(winners[0], losers[2]))
	require.Equal(t, http.StatusForbidden, submit(losers[0], losers[2]))
	require.Equal(t, http.StatusOK, submit(losers[2]))
}

func TestQuoteAndReceiptHonorInFlightDepositThreshold(t *testing.T) {
	legacy, chain, key, _ := newRecipientTestEngine(t)
	ctx := t.Context()
	payer := crypto.PubkeyToAddress(key.PublicKey)
	legacy.faceValue.SetInt64(760)
	require.NoError(t, receiveRecipientPayment(t, legacy, key, issueRecipientParams(t, legacy, key), 1))
	pending, err := legacy.store.SelectEarliestWinningTicket(payer, 0)
	require.NoError(t, err)
	require.NotNil(t, pending)
	require.NoError(t, legacy.store.RecordPrepared(ctx, pending, eth.SignedTransaction{Hash: ethcommon.HexToHash("0x123"), Raw: []byte{1}}))

	deposit := int64(2280)
	chain.funds = func(_ context.Context, funds pm.PayerFunds) (pm.PayerFunds, error) {
		funds.Deposit.SetInt64(deposit)
		funds.Reserve.SetInt64(1250)
		return funds, nil
	}
	policy := pm.DefaultPayerPolicy()
	policy.DepositMultiplier = 2 // The reserve exception uses the full deposit.
	engine, err := NewAdaptivePaymentEngine(legacy.store, chain, legacy.recipient, big.NewInt(760), TicketSizing{
		PayerPolicy: policy, MeteredTicketSeconds: 3,
	})
	require.NoError(t, err)
	quote := issueRecipientParams(t, engine, key)
	require.Equal(t, big.NewInt(760).Bytes(), quote.TicketParams.FaceValue)

	deposit--
	_, face, _, err := engine.quoteTicket(ctx, payer, 9, "fixed", engine.sizing)
	require.NoError(t, err)
	require.Equal(t, big.NewInt(490), face)
	require.ErrorIs(t, receiveRecipientPayment(t, engine, key, quote, 1), pm.ErrPayerUnavailable)

	deposit++
	require.NoError(t, receiveRecipientPayment(t, engine, key, quote, 1))
}
