package signer

import (
	"context"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/livepeer/node/eth"
	"github.com/livepeer/node/internal/test"
	"github.com/stretchr/testify/require"
)

type stubTicketFunder struct {
	deposit, reserve *big.Int
	hash             ethcommon.Hash
	err              error
}

func (s *stubTicketFunder) FundDepositAndReserve(_ context.Context, deposit, reserve *big.Int) (ethcommon.Hash, error) {
	s.deposit, s.reserve = deposit, reserve
	return s.hash, s.err
}

func TestTicketFundingRequiresBearer(t *testing.T) {
	service, _ := testService(t)
	funder := &stubTicketFunder{hash: ethcommon.HexToHash("0x11")}
	service.EnableTicketFunding("funding-secret", funder)

	disabled, _ := testService(t)
	for _, tc := range []struct {
		name    string
		handler http.Handler
		method  string
		path    string
		token   string
		body    string
		status  int
	}{
		{"unpublished", disabled, http.MethodGet, "/account", "funding-secret", "", http.StatusNotFound},
		{"missing token", service, http.MethodGet, "/account", "", "", http.StatusUnauthorized},
		{"wrong token", service, http.MethodPost, "/ticketbroker/fund", "other", `{"depositWei":"1","reserveWei":"0"}`, http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			rec := httptest.NewRecorder()
			tc.handler.ServeHTTP(rec, req)
			require.Equal(t, tc.status, rec.Code)
		})
	}
}

func TestTicketFundingReadsAccountAndBalance(t *testing.T) {
	service, _ := testService(t)
	service.EnableTicketFunding("funding-secret", &stubTicketFunder{})

	accountReq := httptest.NewRequest(http.MethodGet, "/account", nil)
	accountReq.Header.Set("Authorization", "Bearer funding-secret")
	accountRec := httptest.NewRecorder()
	service.ServeHTTP(accountRec, accountReq)
	require.Equal(t, http.StatusOK, accountRec.Code)
	var account struct {
		Address string `json:"address"`
	}
	require.NoError(t, json.Unmarshal(accountRec.Body.Bytes(), &account))
	require.Equal(t, service.key.Address().Hex(), account.Address)

	balanceReq := httptest.NewRequest(http.MethodGet, "/ticketbroker", nil)
	balanceReq.Header.Set("Authorization", "Bearer funding-secret")
	balanceRec := httptest.NewRecorder()
	service.ServeHTTP(balanceRec, balanceReq)
	require.Equal(t, http.StatusOK, balanceRec.Code)
	var balance struct {
		DepositWei string `json:"depositWei"`
		ReserveWei string `json:"reserveWei"`
	}
	require.NoError(t, json.Unmarshal(balanceRec.Body.Bytes(), &balance))
	require.Equal(t, new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil).String(), balance.DepositWei)
	require.Equal(t, balance.DepositWei, balance.ReserveWei)
}

func TestTicketFundingSubmitsDepositAndReserve(t *testing.T) {
	service, _ := testService(t)
	funder := &stubTicketFunder{hash: ethcommon.HexToHash("0xabc")}
	service.EnableTicketFunding("funding-secret", funder)

	req := httptest.NewRequest(http.MethodPost, "/ticketbroker/fund", strings.NewReader(`{"depositWei":"3","reserveWei":"1"}`))
	req.Header.Set("Authorization", "Bearer funding-secret")
	rec := httptest.NewRecorder()
	service.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, 0, funder.deposit.Cmp(big.NewInt(3)))
	require.Equal(t, 0, funder.reserve.Cmp(big.NewInt(1)))
	var body struct {
		TransactionHash string `json:"transactionHash"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, funder.hash.Hex(), body.TransactionHash)
}

func TestTicketFundingRejectsEmptyAmounts(t *testing.T) {
	service, _ := testService(t)
	service.EnableTicketFunding("funding-secret", &stubTicketFunder{})
	req := httptest.NewRequest(http.MethodPost, "/ticketbroker/fund", strings.NewReader(`{"depositWei":"0","reserveWei":"0"}`))
	req.Header.Set("Authorization", "Bearer funding-secret")
	rec := httptest.NewRecorder()
	service.ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code)
}

// A transaction signed as a message would bypass the signer's transaction policy.
func TestChainTicketFunderSignsTransactionExternally(t *testing.T) {
	chain := test.NewRedemptionRPC(t)
	chain.MineAfter = 1
	rpc, err := eth.OpenRPC(chain.Server.URL)
	require.NoError(t, err)
	t.Cleanup(rpc.Close)
	contracts, err := eth.NewContracts(rpc, ethcommon.HexToAddress("0x1"))
	require.NoError(t, err)
	service := test.NewExternalSigner(t)
	key, err := eth.OpenExternalSigner(t.Context(), service.URL, service.Address, time.Second)
	require.NoError(t, err)
	funder := chainTicketFunder{key: key, contracts: contracts, chainID: big.NewInt(1)}

	hash, err := funder.FundDepositAndReserve(t.Context(), big.NewInt(3), big.NewInt(2))
	require.NoError(t, err)
	sent := chain.Transactions()
	require.Len(t, sent, 1)
	require.Equal(t, hash, sent[0].Hash())
	require.Equal(t, big.NewInt(5), sent[0].Value())
	require.Equal(t, "511f4073", ethcommon.Bytes2Hex(sent[0].Data()[:4]))
	sender, err := types.Sender(types.LatestSignerForChainID(big.NewInt(1)), sent[0])
	require.NoError(t, err)
	require.Equal(t, service.Address, sender)
	require.Equal(t, 1, service.Calls("eth_signTransaction"))
	require.Zero(t, service.Calls("eth_sign"))

	service.SetDown(true)
	_, err = funder.FundDepositAndReserve(t.Context(), big.NewInt(3), big.NewInt(2))
	require.Error(t, err)
	require.NotContains(t, err.Error(), "private signer outage detail")
	require.Len(t, chain.Transactions(), 1)
}
