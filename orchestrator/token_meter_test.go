package orchestrator

import (
	"context"
	"io"
	"math/big"
	"net/http"
	"strings"
	"testing"
	"time"

	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/livepeer/node/pm"
	"github.com/livepeer/node/pm/wire"
	"github.com/stretchr/testify/require"
)

func tokenSession(balance int64, input, output int64) *PaymentEngine {
	e := &PaymentEngine{sessions: map[string]*paymentSession{
		"manifest": {
			unit:    "tokens",
			appID:   "runner",
			tokens:  wire.TokenPrice{InputWeiPerToken: input, OutputWeiPerToken: output},
			balance: big.NewRat(balance, 1),
			price:   wire.PriceInfo{PricePerUnit: 1, UnitsPerPrice: 1},
		},
	}}
	e.credit.L = &e.mu
	return e
}

func TestChargeTokensDebitsEachRate(t *testing.T) {
	e := tokenSession(100, 2, 5)
	require.NoError(t, e.ChargeTokens("manifest", 3, 4))
	meter, err := e.TokenMeter("manifest")
	require.NoError(t, err)
	require.Equal(t, "74", meter.BalanceWei)
	require.Equal(t, int64(3), meter.InputTokens)
	require.Equal(t, int64(4), meter.OutputTokens)
	require.Equal(t, "0", meter.WaitingWei)
	err = e.ChargeTokens("manifest", 0, 20)
	require.ErrorIs(t, err, ErrInsufficientBalance)
	meter, err = e.TokenMeter("manifest")
	require.NoError(t, err)
	require.Equal(t, "74", meter.BalanceWei)
	require.Equal(t, "26", meter.WaitingWei)
}

func TestTokenPriceChangeBreaksReceipt(t *testing.T) {
	e, _, key, _ := newRecipientTestEngine(t)
	_, err := e.makeChallenge(t.Context(), "runner", "session", crypto.PubkeyToAddress(key.PublicKey), 1, "tokens", wire.TokenPrice{InputWeiPerToken: 3, OutputWeiPerToken: 7}, "https://orch.example", nil)
	require.NoError(t, err)
	info, err := e.ChallengeInfo("session")
	require.NoError(t, err)
	require.Equal(t, int64(7), info.TokenPrice.OutputWeiPerToken)
	require.NoError(t, receiveRecipientPayment(t, e, key, info, 1))
	changed := info
	changed.TokenPrice.OutputWeiPerToken = 8
	require.Error(t, receiveRecipientPayment(t, e, key, changed, 2))
}

func TestTokenHMACChangesTheCommitment(t *testing.T) {
	e, _, key, _ := newRecipientTestEngine(t)
	_, err := e.makeChallenge(t.Context(), "runner", "session", crypto.PubkeyToAddress(key.PublicKey), 1, "fixed", wire.TokenPrice{}, "https://orch.example", nil)
	require.NoError(t, err)
	fixed, err := e.ChallengeInfo("session")
	require.NoError(t, err)
	delete(e.sessions, "session")
	_, err = e.makeChallenge(t.Context(), "runner", "session", crypto.PubkeyToAddress(key.PublicKey), 1, "tokens", wire.TokenPrice{InputWeiPerToken: 3, OutputWeiPerToken: 7}, "https://orch.example", nil)
	require.NoError(t, err)
	tokens, err := e.ChallengeInfo("session")
	require.NoError(t, err)
	require.NotEqual(t, fixed.TicketParams.RecipientRandHash, tokens.TicketParams.RecipientRandHash)
	tampered := tokens
	tampered.TokenPrice.InputWeiPerToken = 4
	payment, _ := recipientPayment(t, key, tampered, 1)
	_, _, err = e.authenticatePayment(payment, tokens.Auth)
	require.Error(t, err)
}

func TestMeterPausesUntilCreditArrives(t *testing.T) {
	e := tokenSession(9, 2, 5)
	upstream, _ := io.Pipe()
	body := &meteringBody{meter: &tokenMeter{engine: e, manifest: "manifest"}, grace: time.Second, upstream: io.NopCloser(strings.NewReader("data: {\"usage\":{\"prompt_tokens\":2,\"completion_tokens\":1}}\n\ndata: {\"usage\":{\"prompt_tokens\":2,\"completion_tokens\":3}}\n\n"))}
	defer upstream.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 64)
		_, err := body.Read(buf)
		require.NoError(t, err)
		_, err = body.Read(buf)
		require.NoError(t, err)
	}()
	time.Sleep(30 * time.Millisecond)
	e.mu.Lock()
	e.sessions["manifest"].balance.Add(e.sessions["manifest"].balance, big.NewRat(20, 1))
	e.sessions["manifest"].generation++
	e.credit.Broadcast()
	e.mu.Unlock()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("meter did not resume after credit")
	}
	meter, err := e.TokenMeter("manifest")
	require.NoError(t, err)
	require.Equal(t, int64(2), meter.InputTokens)
	require.Equal(t, int64(3), meter.OutputTokens)
}

// tokenSession builds its engine by hand, so only a constructed engine shows
// whether production can wait for credit.
func TestConstructedEnginesWaitForCredit(t *testing.T) {
	for _, tt := range []struct {
		name  string
		build func(*testing.T, *PaymentEngine, *recipientTestChain) *PaymentEngine
	}{
		{"fixed odds", func(_ *testing.T, fixed *PaymentEngine, _ *recipientTestChain) *PaymentEngine { return fixed }},
		{"adaptive", func(t *testing.T, fixed *PaymentEngine, chain *recipientTestChain) *PaymentEngine {
			e, err := NewAdaptivePaymentEngine(fixed.store, chain, fixed.recipient, big.NewInt(1_400_000_000_000_000), TicketSizing{
				PayerPolicy: pm.DefaultPayerPolicy(), MeteredTicketSeconds: 3,
			})
			require.NoError(t, err)
			return e
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fixed, chain, key, _ := newRecipientTestEngine(t)
			chain.funds = func(_ context.Context, funds pm.PayerFunds) (pm.PayerFunds, error) {
				funds.Deposit, funds.Reserve = big.NewInt(40_000_000_000_000_000), big.NewInt(2_900_000_000_000_000)
				return funds, nil
			}
			e := tt.build(t, fixed, chain)
			_, err := e.makeChallenge(t.Context(), "runner", "session", crypto.PubkeyToAddress(key.PublicKey), 1, "tokens", wire.TokenPrice{InputWeiPerToken: 3, OutputWeiPerToken: 7}, "https://orch.example", nil)
			require.NoError(t, err)
			info, err := e.ChallengeInfo("session")
			require.NoError(t, err)

			unpaid, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer cancel()
			seen, err := e.WaitForCredit(unpaid, "session", 0)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Zero(t, seen)

			credited := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_, err := e.WaitForCredit(ctx, "session", seen)
				credited <- err
			}()
			require.NoError(t, receiveRecipientPayment(t, e, key, info, 1))
			require.NoError(t, <-credited)
		})
	}
}

func TestMeterFailsClosedWithoutUsage(t *testing.T) {
	e := tokenSession(100, 1, 1)
	body := &meteringBody{meter: &tokenMeter{engine: e, manifest: "manifest"}, grace: time.Millisecond, upstream: io.NopCloser(strings.NewReader("data: {\"choices\":[]}\n\n"))}
	buf := make([]byte, 256)
	n, err := body.Read(buf)
	require.NoError(t, err)
	require.Contains(t, string(buf[:n]), "did not report token usage")
	meter, meterErr := e.TokenMeter("manifest")
	require.NoError(t, meterErr)
	require.Equal(t, "100", meter.BalanceWei)
}

func TestConcurrentTokenSessions(t *testing.T) {
	e := tokenSession(1000, 1, 1)
	e.sessions["other"] = &paymentSession{unit: "tokens", appID: "runner", tokens: wire.TokenPrice{InputWeiPerToken: 1, OutputWeiPerToken: 1}, balance: big.NewRat(1000, 1), price: wire.PriceInfo{PricePerUnit: 1, UnitsPerPrice: 1}}
	errCh := make(chan error, 2)
	charge := func(manifest string) {
		errCh <- e.ChargeTokens(manifest, 10, 10)
	}
	go charge("manifest")
	go charge("other")
	require.NoError(t, <-errCh)
	require.NoError(t, <-errCh)
	first, err := e.TokenMeter("manifest")
	require.NoError(t, err)
	second, err := e.TokenMeter("other")
	require.NoError(t, err)
	require.Equal(t, "980", first.BalanceWei)
	require.Equal(t, "980", second.BalanceWei)
}

func TestPrepareTokenStreamRequiresStreaming(t *testing.T) {
	req, err := http.NewRequest(http.MethodPost, "https://runner.example/v1/chat/completions", strings.NewReader(`{"stream":false}`))
	require.NoError(t, err)
	err = prepareTokenStream(req)
	require.Error(t, err)
	req, err = http.NewRequest(http.MethodPost, "https://runner.example/v1/chat/completions", strings.NewReader(`{"stream":true}`))
	require.NoError(t, err)
	require.NoError(t, prepareTokenStream(req))
	raw, err := io.ReadAll(req.Body)
	require.NoError(t, err)
	require.Contains(t, string(raw), `"include_usage":true`)
	require.Contains(t, string(raw), `"continuous_usage_stats":true`)
}

func TestTokenChallengeRejectsAZeroRate(t *testing.T) {
	e := tokenSession(1, 1, 1)
	_, err := e.makeChallenge(context.Background(), "runner", "session", ethcommon.HexToAddress("0x1"), 1, "tokens", wire.TokenPrice{}, "https://orch.example", nil)
	require.Error(t, err)
}
