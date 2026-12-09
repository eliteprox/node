package eth

import (
	"context"
	"errors"
	"maps"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi/bind"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/livepeer/node/eth/contracts"
)

var ErrUneconomicalRedemption = errors.New("ticket face value does not cover redemption cost")
var ErrRedeemerIsOrchestrator = errors.New("redeemer wallet is registered or active as an orchestrator")

// RedemptionSnapshot pins eligibility and expiry to one execution-chain block.
// Block remains the protocol L1 clock, which is distinct on Arbitrum.
func (c PaymentChain) RedemptionSnapshot(ctx context.Context, tag string) (ChainSnapshot, error) {
	return c.redemptionSnapshot(ctx, tag, false)
}

func (c PaymentChain) redemptionSnapshot(ctx context.Context, tag string, withRoundTiming bool) (ChainSnapshot, error) {
	if tag != "latest" && tag != "finalized" {
		return ChainSnapshot{}, errors.New("invalid redemption block tag")
	}
	header, err := c.Contracts.RPC.header(ctx, tag)
	if err != nil {
		return ChainSnapshot{}, err
	}
	return c.snapshotAt(ctx, header, withRoundTiming)
}

// RedemptionAdmissionSnapshot preloads the eligible creation-round hashes at the same block as the deadline inputs.
func (c PaymentChain) RedemptionAdmissionSnapshot(ctx context.Context, previous ChainSnapshot) (ChainSnapshot, error) {
	snapshot, err := c.Snapshot(ctx)
	if err != nil {
		return ChainSnapshot{}, err
	}
	snapshot.priorRoundHashes = make(map[int64]common.Hash)
	if snapshot.BlockHash == previous.BlockHash {
		// Recover missing round hashes without refreshing the age of a stalled head.
		snapshot.observedAt = previous.observedAt
		maps.Copy(snapshot.priorRoundHashes, previous.priorRoundHashes)
	}
	// Leave time to verify the pinned header if a historical lookup stalls.
	lookupBudget := 5 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		lookupBudget = min(lookupBudget, time.Until(deadline)/2)
	}
	lookupCtx, cancel := context.WithTimeout(ctx, lookupBudget)
	defer cancel()
	incomplete := false
	for round := snapshot.Round.Int64() - 1; lookupCtx.Err() == nil && snapshot.ValidTicketRound(round); round-- {
		hash, err := c.RoundHashAt(lookupCtx, round, snapshot)
		incomplete = incomplete || err != nil
		if err == nil {
			snapshot.priorRoundHashes[round] = hash
		}
	}
	if incomplete || lookupCtx.Err() != nil {
		canonical, err := c.Contracts.RPC.matchesHeader(ctx, &miniHeader{Number: (*hexutil.Big)(snapshot.Number), Hash: snapshot.BlockHash})
		if err != nil || !canonical {
			return ChainSnapshot{}, errors.Join(ErrObservationUnavailable, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return ChainSnapshot{}, errors.Join(ErrObservationUnavailable, err)
	}
	return snapshot, nil
}

func (s ChainSnapshot) TicketRoundHash(round int64) (common.Hash, bool) {
	if s.Round != nil && s.Round.IsInt64() && s.Round.Int64() == round {
		return s.RoundHash, true
	}
	hash, ok := s.priorRoundHashes[round]
	return hash, ok
}

func (s ChainSnapshot) TicketExpired(creation int64) bool {
	return s.CurrentRound != nil && s.TicketValidityPeriod != nil && new(big.Int).Add(big.NewInt(creation), s.TicketValidityPeriod).Cmp(s.CurrentRound) <= 0
}

func (s ChainSnapshot) ValidTicketRound(creation int64) bool {
	return creation >= 0 && s.Round != nil && s.Round.IsInt64() && creation <= s.Round.Int64() && s.CurrentRound != nil && s.TicketValidityPeriod != nil && new(big.Int).Add(big.NewInt(creation), s.TicketValidityPeriod).BitLen() <= 256 && !s.TicketExpired(creation)
}

func (c PaymentChain) TicketUseAt(ctx context.Context, hash common.Hash, s ChainSnapshot) (bool, error) {
	if err := s.Validate(); err != nil {
		return false, err
	}
	if s.blockReference == nil || s.source == nil || s.source.Controller != c.Contracts.Controller {
		return false, errors.New("canonical redemption snapshot required")
	}
	broker, err := contracts.NewTicketBrokerCaller(s.addresses.broker, c.Contracts.callerAt(s.blockReference))
	if err != nil {
		return false, err
	}
	return broker.UsedTickets(&bind.CallOpts{Context: ctx}, hash)
}

func (c PaymentChain) RoundHashAt(ctx context.Context, round int64, s ChainSnapshot) (common.Hash, error) {
	if err := s.Validate(); err != nil {
		return common.Hash{}, err
	}
	if s.blockReference == nil || s.source == nil || s.source.Controller != c.Contracts.Controller {
		return common.Hash{}, errors.New("canonical redemption snapshot required")
	}
	if hash, ok := s.TicketRoundHash(round); ok {
		return hash, nil
	}
	rounds, err := contracts.NewRoundsManagerCaller(s.addresses.rounds, c.Contracts.callerAt(s.blockReference))
	if err != nil {
		return common.Hash{}, err
	}
	hash, err := rounds.BlockHashForRound(&bind.CallOpts{Context: ctx}, big.NewInt(round))
	return common.Hash(hash), err
}

// CheckRedeemerWallet is policy, not an atomic restriction in TicketBroker.
func (c PaymentChain) CheckRedeemerWallet(ctx context.Context, account common.Address) error {
	s, err := c.RedemptionSnapshot(ctx, "latest")
	if err != nil {
		return err
	}
	caller, err := contracts.NewBondingManagerCaller(s.addresses.bonding, c.Contracts.callerAt(s.blockReference))
	if err != nil {
		return err
	}
	opts := &bind.CallOpts{Context: ctx}
	registered, err := caller.IsRegisteredTranscoder(opts, account)
	if err != nil {
		return err
	}
	active, err := caller.IsActiveTranscoder(opts, account)
	if err != nil {
		return err
	}
	if registered || active {
		return ErrRedeemerIsOrchestrator
	}
	return nil
}
