package signer

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"strings"
	"time"

	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/livepeer/node/eth"
)

const ticketFundingTimeout = 3 * time.Minute

// ticketFunder submits TicketBroker.fundDepositAndReserve for the signer account.
type ticketFunder interface {
	FundDepositAndReserve(ctx context.Context, deposit, reserve *big.Int) (ethcommon.Hash, error)
}

type chainTicketFunder struct {
	key       eth.Signer
	contracts *eth.Contracts
	chainID   *big.Int
}

func (f chainTicketFunder) FundDepositAndReserve(ctx context.Context, deposit, reserve *big.Int) (ethcommon.Hash, error) {
	value := new(big.Int).Add(deposit, reserve)
	if value.BitLen() > 256 {
		return ethcommon.Hash{}, errors.New("deposit and reserve total exceeds uint256")
	}
	plan, err := f.contracts.PlanContract(ctx, f.key.Address(), "ticketBroker", "fundDepositAndReserve", value, deposit, reserve)
	if err != nil {
		return ethcommon.Hash{}, err
	}
	hash, err := f.contracts.Submit(ctx, plan, f.key, f.chainID)
	if err != nil {
		return ethcommon.Hash{}, err
	}
	if _, err := f.contracts.WaitReceipt(ctx, hash); err != nil {
		return hash, err
	}
	return hash, nil
}

// EnableTicketFunding publishes the signer's TicketBroker read and fund routes.
// The token is required on every request. An empty token leaves the routes unpublished.
func (s *Service) EnableTicketFunding(token string, funder ticketFunder) {
	if token == "" || funder == nil {
		return
	}
	s.fundingToken = token
	s.funder = funder
	s.mux.HandleFunc("GET /account", s.fundingAccount)
	s.mux.HandleFunc("GET /ticketbroker", s.fundingBalance)
	s.mux.HandleFunc("POST /ticketbroker/fund", s.fundingDeposit)
}

func fundingAuthorized(w http.ResponseWriter, r *http.Request, token string) bool {
	presented := ""
	header := r.Header.Get("Authorization")
	scheme, rest, ok := strings.Cut(header, " ")
	if ok && strings.EqualFold(scheme, "Bearer") {
		presented = strings.TrimSpace(rest)
	}
	if token == "" || presented == "" || subtle.ConstantTimeCompare([]byte(token), []byte(presented)) != 1 {
		signerError(w, http.StatusUnauthorized, "unauthorized")
		return false
	}
	return true
}

func (s *Service) fundingAccount(w http.ResponseWriter, r *http.Request) {
	if !fundingAuthorized(w, r, s.fundingToken) {
		return
	}
	writeFundingJSON(w, map[string]string{"address": s.key.Address().Hex()})
}

func (s *Service) fundingBalance(w http.ResponseWriter, r *http.Request) {
	if !fundingAuthorized(w, r, s.fundingToken) {
		return
	}
	if s.paymentChain == nil {
		signerError(w, http.StatusServiceUnavailable, "ticket broker balance unavailable")
		return
	}
	funds, err := s.paymentChain.PayerFunds(r.Context(), s.key.Address(), ethcommon.Address{})
	if err != nil {
		signerError(w, http.StatusBadGateway, "ticket broker balance unavailable")
		return
	}
	writeFundingJSON(w, map[string]string{
		"depositWei":    funds.Deposit.String(),
		"reserveWei":    funds.Reserve.String(),
		"withdrawRound": funds.WithdrawRound.String(),
	})
}

func (s *Service) fundingDeposit(w http.ResponseWriter, r *http.Request) {
	if !fundingAuthorized(w, r, s.fundingToken) {
		return
	}
	if s.funder == nil {
		signerError(w, http.StatusServiceUnavailable, "ticket funding unavailable")
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 4096))
	if err != nil {
		signerError(w, http.StatusBadRequest, "invalid funding body")
		return
	}
	var input struct {
		DepositWei string `json:"depositWei"`
		ReserveWei string `json:"reserveWei"`
	}
	if err := json.Unmarshal(body, &input); err != nil {
		signerError(w, http.StatusBadRequest, "invalid funding body")
		return
	}
	deposit, err := parseFundingWei(input.DepositWei)
	if err != nil {
		signerError(w, http.StatusBadRequest, "invalid depositWei")
		return
	}
	reserve, err := parseFundingWei(input.ReserveWei)
	if err != nil {
		signerError(w, http.StatusBadRequest, "invalid reserveWei")
		return
	}
	if deposit.Sign() == 0 && reserve.Sign() == 0 {
		signerError(w, http.StatusBadRequest, "deposit and reserve cannot both be zero")
		return
	}
	hash, err := s.funder.FundDepositAndReserve(r.Context(), deposit, reserve)
	if err != nil {
		signerError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeFundingJSON(w, map[string]string{"transactionHash": hash.Hex()})
}

func parseFundingWei(raw string) (*big.Int, error) {
	value, ok := new(big.Int).SetString(strings.TrimSpace(raw), 10)
	if !ok || value.Sign() < 0 || value.BitLen() > 256 {
		return nil, errors.New("invalid wei amount")
	}
	return value, nil
}

func writeFundingJSON(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(body)
}
