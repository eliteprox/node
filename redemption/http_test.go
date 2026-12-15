package redemption

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/accounts"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/livepeer/node/destination"
	"github.com/livepeer/node/eth"
	"github.com/livepeer/node/pm"
	"github.com/stretchr/testify/require"
)

func winningTicket(t *testing.T, id int64) (*pm.SignedTicket, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	random := big.NewInt(id)
	ticket := &pm.SignedTicket{Ticket: &pm.Ticket{PayerAddress: crypto.PubkeyToAddress(key.PublicKey), Recipient: common.HexToAddress("0x5678"), FaceValue: big.NewInt(1e12), WinProb: new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1)), TicketNonce: uint32(id), RecipientRandHash: crypto.Keccak256Hash(common.LeftPadBytes(random.Bytes(), 32)), CreationRound: 1, CreationRoundBlockHash: common.HexToHash("0x1"), ParamsExpirationBlock: big.NewInt(10)}, RecipientRand: random}
	signTicket(t, ticket, key)
	return ticket, key
}

func signTicket(t *testing.T, ticket *pm.SignedTicket, key *ecdsa.PrivateKey) {
	t.Helper()
	sig, err := crypto.Sign(accounts.TextHash(ticket.Hash().Bytes()), key)
	require.NoError(t, err)
	sig[64] += 27
	ticket.Sig = sig
}

func boundStore(t *testing.T, role, target string, limits Limits) (*RedeemerDB, Binding) {
	t.Helper()
	s, err := OpenRedeemerDB(filepath.Join(t.TempDir(), "tickets.sqlite"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	b := Binding{ChainID: "1", Controller: common.HexToAddress("0x1000"), Role: role, Destination: target}
	require.NoError(t, s.Bind(t.Context(), b, limits, nil))
	return s, b
}

func useAdmissionSnapshot(s *RedeemerDB) {
	snapshot := eth.ChainSnapshot{Block: big.NewInt(100), Round: big.NewInt(1), RoundHash: common.HexToHash("0x1"),
		CurrentRound: big.NewInt(1), CurrentRoundStartBlock: big.NewInt(0), RoundLength: big.NewInt(110), TicketValidityPeriod: big.NewInt(3)}
	s.Configure(nil, nil, func() (eth.ChainSnapshot, bool) { return snapshot, true })
}

func TestHTTPAdmissionIdentityCapacityAndScope(t *testing.T) {
	s, b := boundStore(t, "redeemer", "chain", Limits{Pending: 2, PerRecipient: 1})
	useAdmissionSnapshot(s)
	calls := 0
	handler := HandlerWithAuthorization(s, func(http.ResponseWriter, *http.Request, *TicketJSON) bool { calls++; return true })
	feeEstimate := httptest.NewRecorder()
	handler.ServeHTTP(feeEstimate, httptest.NewRequest(http.MethodGet, "/fee-estimate", nil))
	require.Equal(t, http.StatusNotFound, feeEstimate.Code)
	submit := func(req TicketRequest) *httptest.ResponseRecorder {
		raw, err := json.Marshal(req)
		require.NoError(t, err)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("POST", "/tickets", bytes.NewReader(raw)))
		return w
	}
	ticket, key := winningTicket(t, 1)
	req := TicketRequest{b.ChainID, b.Controller, ticketJSON(ticket)}
	response := submit(req)
	require.Equal(t, 202, response.Code)
	require.NotContains(t, response.Body.String(), "sig")
	require.Equal(t, 202, submit(req).Code, "duplicates succeed at recipient capacity")
	req.Ticket.Expiration = "11"
	require.Equal(t, 409, submit(req).Code)
	req.Ticket.Expiration = "10"
	req.ChainID = "2"
	require.Equal(t, 400, submit(req).Code)
	req.ChainID = "1"
	req.Controller = common.HexToAddress("0xabc")
	require.Equal(t, 400, submit(req).Code)
	req.Controller = b.Controller
	ticket.WinProb = big.NewInt(1)
	signTicket(t, ticket, key)
	req.Ticket = ticketJSON(ticket)
	require.Equal(t, 400, submit(req).Code, "losing tickets are never queued")
	second, _ := winningTicket(t, 2)
	require.ErrorIs(t, s.Admit(t.Context(), second), ErrCapacity)
	second.Recipient = common.HexToAddress("0x777")
	secondKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	second.PayerAddress = crypto.PubkeyToAddress(secondKey.PublicKey)
	signTicket(t, second, secondKey)
	require.NoError(t, s.Admit(t.Context(), second))
	third, _ := winningTicket(t, 3)
	require.ErrorIs(t, s.Admit(t.Context(), third), ErrCapacity)
	bad := httptest.NewRecorder()
	handler.ServeHTTP(bad, httptest.NewRequest("POST", "/tickets", strings.NewReader(strings.Repeat(" ", MaxTicketBody+1))))
	require.Equal(t, 400, bad.Code)
	changed := b
	changed.Controller = common.HexToAddress("0x999")
	require.ErrorContains(t, s.Bind(t.Context(), changed, DefaultLimits, nil), "mismatch")
	changed = b
	changed.Destination = "http://elsewhere.example"
	require.ErrorContains(t, s.Bind(t.Context(), changed, DefaultLimits, nil), "drain")
	require.Equal(t, 7, calls, "every submission, including duplicates and invalid tickets, is authorized")
}

func TestHTTPAdmissionChecksLifetimeBeforeAllocatingCapacity(t *testing.T) {
	s, b := boundStore(t, "redeemer", "chain", Limits{Pending: 2, PerRecipient: 2})
	handler := Handler(s)
	ticket, key := winningTicket(t, 1)
	submit := func() int {
		t.Helper()
		raw, err := json.Marshal(TicketRequest{b.ChainID, b.Controller, ticketJSON(ticket)})
		require.NoError(t, err)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/tickets", bytes.NewReader(raw)))
		return w.Code
	}
	require.Equal(t, http.StatusServiceUnavailable, submit())
	useAdmissionSnapshot(s)
	ticket.CreationRound = 2
	signTicket(t, ticket, key)
	require.Equal(t, http.StatusBadRequest, submit())
	ticket.CreationRound = 1
	ticket.ParamsExpirationBlock = big.NewInt(330)
	signTicket(t, ticket, key)
	require.Equal(t, http.StatusBadRequest, submit())
	ticket.ParamsExpirationBlock = big.NewInt(10)
	f := newRecoveryRPC(t)
	f.Round, f.UnavailableRoundHash = 2, 1
	chain := f.Chain(t)
	f.Block, f.BlockTime = 10, 1 // The fixture's canonical block ten has timestamp zero.
	_, err := chain.RedemptionAdmissionSnapshot(t.Context(), eth.ChainSnapshot{})
	require.ErrorIs(t, err, eth.ErrObservationUnavailable)
	f.Mu.Lock()
	f.Block, f.BlockTime, f.WaitForRoundHash = 100, 0, true
	f.Mu.Unlock()
	snapshotCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	snapshot, err := chain.RedemptionAdmissionSnapshot(snapshotCtx, eth.ChainSnapshot{})
	require.NoError(t, err)
	s.Configure(nil, nil, func() (eth.ChainSnapshot, bool) { return snapshot, true })
	require.Equal(t, http.StatusServiceUnavailable, submit(), "the previous round hash is required")
	ticket.CreationRound = 2
	signTicket(t, ticket, key)
	require.Equal(t, http.StatusAccepted, submit(), "the current round is available even if a prior lookup stalls")
	f.Mu.Lock()
	f.UnavailableRoundHash = 0
	f.Mu.Unlock()
	observed := snapshot.ObservedAt()
	snapshot, err = chain.RedemptionAdmissionSnapshot(t.Context(), snapshot)
	require.NoError(t, err)
	require.Equal(t, observed, snapshot.ObservedAt(), "recovering a missing hash does not refresh snapshot age")
	ticket.CreationRound, ticket.CreationRoundBlockHash = 1, common.HexToHash("0x2")
	signTicket(t, ticket, key)
	require.Equal(t, http.StatusBadRequest, submit(), "a previous-round ticket must match the canonical hash")
	count, err := s.WinningTicketCount(ticket.PayerAddress)
	require.NoError(t, err)
	require.Equal(t, 1, count, "only the accepted current-round ticket reserved capacity")
	ticket.CreationRoundBlockHash = common.HexToHash("0x1")
	signTicket(t, ticket, key)
	require.Equal(t, http.StatusAccepted, submit(), "a mature ticket can still be redeemed")
	s.Configure(nil, nil, nil)
	require.Equal(t, http.StatusAccepted, submit(), "a durable duplicate needs no new queue slot")
}

func TestHTTPAuthorizationConcurrency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		var calls atomic.Int32
		handler := HandlerWithAuthorization(nil, func(w http.ResponseWriter, r *http.Request, ticket *TicketJSON) bool {
			require.Nil(t, ticket)
			calls.Add(1)
			<-release
			http.Error(w, "denied", http.StatusForbidden)
			return false
		})
		for i := range 32 {
			go func() {
				body := "invalid"
				if i == 0 {
					body = strings.Repeat(" ", MaxTicketBody+1)
				}
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, httptest.NewRequest("POST", "/tickets", strings.NewReader(body)))
				require.Equal(t, 403, w.Code)
			}()
		}
		synctest.Wait()
		require.EqualValues(t, 32, calls.Load())
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("POST", "/tickets", nil))
		require.Equal(t, 503, w.Code)
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/tickets", nil))
		require.EqualValues(t, 32, calls.Load(), "overloaded requests and other methods do not authorize")
	})
}

func TestHTTPDestinationAuthorizationAndAdmissionBudgets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, b := boundStore(t, "redeemer", "chain", DefaultLimits)
		useAdmissionSnapshot(s)
		s.db.SetMaxOpenConns(1)
		conn, err := s.db.Conn(t.Context())
		require.NoError(t, err)
		defer conn.Close()
		handler := HandlerWithAuthorization(s, func(http.ResponseWriter, *http.Request, *TicketJSON) bool {
			time.Sleep(4 * time.Second)
			time.AfterFunc(4*time.Second, func() { _ = conn.Close() })
			return true
		})
		serverConn, clientConn := net.Pipe()
		defer serverConn.Close()
		defer clientConn.Close()
		go func() {
			defer serverConn.Close()
			request, err := http.ReadRequest(bufio.NewReader(serverConn))
			require.NoError(t, err)
			defer request.Body.Close()
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			require.NoError(t, response.Result().Write(serverConn))
		}()
		policy, err := destination.New("redeemer", []string{"127.0.0.1"})
		require.NoError(t, err)
		u, err := url.Parse("http://127.0.0.1")
		require.NoError(t, err)
		remote, err := NewHTTPDestination(u, policy, b)
		require.NoError(t, err)
		defer remote.Close()
		require.Equal(t, 20*time.Second, remote.client.Timeout)
		transport := remote.client.Transport.(*http.Transport)
		require.Equal(t, 15*time.Second, transport.ResponseHeaderTimeout)
		transport.Proxy = nil
		transport.DialContext = func(context.Context, string, string) (net.Conn, error) { return clientConn, nil }
		ticket, _ := winningTicket(t, 1)
		started := time.Now()
		require.NoError(t, remote.Submit(t.Context(), ticket))
		require.Equal(t, 8*time.Second, time.Since(started))
	})
}

func signAlternativeTicket(t *testing.T, ticket *pm.SignedTicket, key *ecdsa.PrivateKey) {
	t.Helper()
	r, ss, err := ecdsa.Sign(rand.Reader, key, accounts.TextHash(ticket.Hash().Bytes()))
	require.NoError(t, err)
	half := new(big.Int).Rsh(new(big.Int).Set(crypto.S256().Params().N), 1)
	if ss.Cmp(half) > 0 {
		ss.Sub(crypto.S256().Params().N, ss)
	}
	sig := make([]byte, 65)
	r.FillBytes(sig[:32])
	ss.FillBytes(sig[32:64])
	for _, v := range []byte{27, 28} {
		sig[64] = v
		if (pm.DefaultSigVerifier{}).Verify(ticket.PayerAddress, ticket.Hash().Bytes(), sig) {
			break
		}
	}
	ticket.Sig = sig
	require.NoError(t, ValidateTicket(ticket))
}

func TestHashBackfillPreservesAlternativeSignature(t *testing.T) {
	s, err := OpenRedeemerDB(filepath.Join(t.TempDir(), "legacy.sqlite"))
	require.NoError(t, err)
	defer s.Close()
	ticket, key := winningTicket(t, 1)
	require.NoError(t, s.StoreWinningTicket(ticket))
	original := bytes.Clone(ticket.Sig)
	signAlternativeTicket(t, ticket, key)
	require.NotEqual(t, original, ticket.Sig)
	require.NoError(t, s.StoreWinningTicket(ticket))
	tx, err := types.SignTx(types.NewTx(&types.LegacyTx{Gas: 21000, GasPrice: big.NewInt(1)}), types.LatestSignerForChainID(big.NewInt(1)), key)
	require.NoError(t, err)
	identity, err := signedIdentity(tx)
	require.NoError(t, err)
	require.NoError(t, s.RecordPrepared(t.Context(), ticket, identity))
	_, err = s.db.Exec("UPDATE winning_tickets SET ticket_hash=NULL")
	require.NoError(t, err)
	_, err = s.db.Exec("DELETE FROM ticket_state")
	require.NoError(t, err)
	require.NoError(t, s.backfill(t.Context()))
	require.NoError(t, s.backfill(t.Context()))
	var rows, identities int
	require.NoError(t, s.db.QueryRow("SELECT count(*) FROM winning_tickets").Scan(&rows))
	require.NoError(t, s.db.QueryRow("SELECT count(*) FROM ticket_state").Scan(&identities))
	require.Equal(t, 2, rows)
	require.Equal(t, 1, identities)
	require.NoError(t, s.Bind(t.Context(), Binding{"1", common.HexToAddress("0x1000"), "orchestrator", "chain"}, DefaultLimits, nil))
	require.NoError(t, s.Admit(t.Context(), ticket))
	funds := pm.PayerFunds{Deposit: ticket.FaceValue, Reserve: new(big.Int).Mul(ticket.FaceValue, big.NewInt(2))}
	available, err := s.AvailableCollateral(t.Context(), ticket.PayerAddress, ticket.Recipient, funds)
	require.NoError(t, err)
	require.Equal(t, ticket.FaceValue, available, "the active alias contributes one payout to the reserve cap")
}

func TestRemoteDeliveryLostAcknowledgmentAndKeylessSettlement(t *testing.T) {
	for _, status := range []int{503, 401} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			f := newRecoveryRPC(t)
			chain := f.Chain(t)
			serverStore, _ := boundStore(t, "redeemer", "chain", DefaultLimits)
			useAdmissionSnapshot(serverStore)
			first := true
			handler := Handler(serverStore)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if first {
					first = false
					if status == 503 {
						record := httptest.NewRecorder()
						handler.ServeHTTP(record, r)
						require.Equal(t, 202, record.Code)
					}
					http.Error(w, "temporary delivery failure", status)
					return
				}
				handler.ServeHTTP(w, r)
			}))
			defer server.Close()
			s, b := boundStore(t, "orchestrator", server.URL, DefaultLimits)
			u, err := url.Parse(server.URL)
			require.NoError(t, err)
			policy, err := destination.New("redeemer", []string{"127.0.0.1", "::1"})
			require.NoError(t, err)
			remote, err := NewHTTPDestination(u, policy, b)
			require.NoError(t, err)
			defer remote.Close()
			ticket, _ := winningTicket(t, 1)
			require.NoError(t, s.StoreWinningTicket(ticket))
			worker, err := NewWorker(s, chain, remote)
			require.NoError(t, err)
			require.NotEmpty(t, worker.Process(t.Context()))
			var exposed int
			var delivery string
			require.NoError(t, s.db.QueryRow("SELECT exposed,delivery FROM ticket_state").Scan(&exposed, &delivery))
			require.Equal(t, 1, exposed)
			require.Equal(t, "retryable", delivery)
			var seq int
			var name, path string
			require.NoError(t, s.db.QueryRow("PRAGMA database_list").Scan(&seq, &name, &path))
			require.NoError(t, s.Close())
			s, err = OpenRedeemerDB(path)
			require.NoError(t, err)
			defer s.Close()
			require.NoError(t, s.Bind(t.Context(), b, DefaultLimits, nil))
			funds := pm.PayerFunds{Deposit: ticket.FaceValue, Reserve: new(big.Int).Mul(ticket.FaceValue, big.NewInt(2)), Snapshot: f.CollateralSnapshot()}
			available, err := s.AvailableCollateral(t.Context(), ticket.PayerAddress, ticket.Recipient, funds)
			require.NoError(t, err)
			require.Equal(t, ticket.FaceValue, available, "a possibly delivered handoff stays in flight after restart")
			_, err = s.db.Exec("UPDATE ticket_state SET next_attempt=0")
			require.NoError(t, err)
			worker, err = NewWorker(s, chain, remote)
			require.NoError(t, err)
			require.Empty(t, worker.Process(t.Context()))
			require.Nil(t, s.recovery, "remote mode does not create a wallet recovery manager")
			var count int
			require.NoError(t, serverStore.db.QueryRow("SELECT count(*) FROM winning_tickets").Scan(&count))
			require.Equal(t, 1, count)
			key := recoveryKey(t)
			f.Mu.Lock()
			f.Wallet = key.Address()
			f.Tickets[ticket.Hash()] = ticket.RecipientRandHash
			f.Finalized = false
			f.Mu.Unlock()
			serverChain := f.Chain(t)
			serverChain.Contracts.CheckRedemptionCost = true
			serverChain.Contracts.BeforeBroadcast = StandalonePolicy(serverChain, big.NewInt(1))
			chainDest, err := NewChainDestination(t.Context(), serverStore, serverChain, key, big.NewInt(1), RedemptionOptions{Timeout: time.Hour})
			require.NoError(t, err)
			serverWorker, err := NewWorker(serverStore, serverChain, chainDest)
			require.NoError(t, err)
			require.Empty(t, serverWorker.Process(t.Context()))
			require.Len(t, f.Transactions(), 1)
			f.Mine(f.Transactions()[0], true)
			_, err = s.db.Exec("UPDATE ticket_state SET next_attempt=0")
			require.NoError(t, err)
			require.Empty(t, worker.Process(t.Context()))
			var settled int
			require.NoError(t, s.db.QueryRow("SELECT settled FROM ticket_state").Scan(&settled))
			require.Zero(t, settled, "unfinalized use retains liability")
			f.Mu.Lock()
			f.Finalized = true
			f.Mu.Unlock()
			_, err = s.db.Exec("UPDATE ticket_state SET next_attempt=0")
			require.NoError(t, err)
			require.Empty(t, worker.Process(t.Context()))
			require.NoError(t, s.db.QueryRow("SELECT settled FROM ticket_state").Scan(&settled))
			require.Equal(t, 1, settled)
			var floor int64
			require.NoError(t, s.db.QueryRow("SELECT number FROM collateral_watermark").Scan(&floor))
			require.EqualValues(t, 100, floor)
		})
	}
}

func TestHTTPDestinationRejectsRedirectsAndBadAcknowledgments(t *testing.T) {
	ticket, _ := winningTicket(t, 1)
	var redirected atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirected.Add(1)
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(TicketResponse{ticket.Hash()})
	}))
	defer target.Close()
	for _, status := range []int{202, 302, 307, 308, 400, 401, 403, 404, 405, 408, 409, 429, 503} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Location", target.URL+"/ticket")
				w.WriteHeader(status)
				_, _ = io.WriteString(w, `{"ticket_hash":"0x`+string(bytes.Repeat([]byte("0"), 64))+`"}`)
			}))
			defer server.Close()
			u, err := url.Parse(server.URL)
			require.NoError(t, err)
			policy, err := destination.New("redeemer", []string{"127.0.0.1", "::1"})
			require.NoError(t, err)
			d, err := NewHTTPDestination(u, policy, Binding{})
			require.NoError(t, err)
			defer d.Close()
			err = d.Submit(t.Context(), ticket)
			require.Error(t, err)
			require.Zero(t, redirected.Load(), "the second server must never receive a redirect")
			var rejection *Rejection
			if status == 409 {
				require.ErrorAs(t, err, &rejection)
			} else {
				require.False(t, errors.As(err, &rejection))
			}
		})
	}
}

func TestDestinationSubmissionHeadersAndRedirectIsolation(t *testing.T) {
	ticket, _ := winningTicket(t, 1)
	var observed string
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		observed = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(202)
		json.NewEncoder(w).Encode(TicketResponse{ticket.Hash()})
	}))
	defer target.Close()
	u, _ := url.Parse(target.URL)
	policy, err := destination.New("redeemer", []string{u.Host})
	require.NoError(t, err)
	headers := http.Header{"Authorization": []string{"Bearer submission-test"}}
	d, err := NewHTTPDestination(u, policy, Binding{ChainID: "1", Controller: common.HexToAddress("0x1000")}, headers)
	require.NoError(t, err)
	defer d.Close()
	headers.Set("Authorization", "Bearer mutated")
	require.NoError(t, d.Submit(t.Context(), ticket))
	require.Equal(t, "Bearer submission-test", observed)
	empty, err := NewHTTPDestination(u, policy, Binding{}, http.Header(nil))
	require.NoError(t, err)
	defer empty.Close()
	require.NoError(t, empty.Submit(t.Context(), ticket))
	require.Empty(t, observed)
	redirected := false
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected = true }))
	defer sink.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, sink.URL, http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	u, _ = url.Parse(redirect.URL)
	policy, err = destination.New("redeemer", []string{u.Host})
	require.NoError(t, err)
	d2, err := NewHTTPDestination(u, policy, Binding{}, http.Header{"Authorization": []string{"Bearer submission-test"}})
	require.NoError(t, err)
	defer d2.Close()
	require.Error(t, d2.Submit(t.Context(), ticket))
	require.False(t, redirected)
}
