package eth

import (
	"context"
	"errors"
	"math/big"

	"github.com/ethereum/go-ethereum/accounts/abi/bind"
	"github.com/ethereum/go-ethereum/common"
)

var (
	ErrDedicatedWalletIsOrchestrator = errors.New("wallet is registered or active as an orchestrator")
	ErrDedicatedWalletHasStake       = errors.New("wallet has bonded stake")
)

// CheckDedicatedWallet refuses an account that controls stake: a registered or
// active orchestrator, or any account with bonded stake. It is service policy,
// not a protocol restriction; BondingManager accepts reward calls from any
// authorized caller.
func (c *Contracts) CheckDedicatedWallet(ctx context.Context, account common.Address) error {
	s, err := c.Inspect(ctx)
	if err != nil {
		return err
	}
	bonding, err := s.bonding(ctx)
	if err != nil {
		return err
	}
	opts := &bind.CallOpts{Context: ctx}
	registered, err := bonding.IsRegisteredTranscoder(opts, account)
	if err != nil {
		return err
	}
	active, err := bonding.IsActiveTranscoder(opts, account)
	if err != nil {
		return err
	}
	if registered || active {
		return ErrDedicatedWalletIsOrchestrator
	}
	delegator, err := bonding.GetDelegator(opts, account)
	if err != nil {
		return err
	}
	if delegator.BondedAmount.Sign() > 0 {
		return ErrDedicatedWalletHasStake
	}
	return nil
}

// RewardStatus is one orchestrator's reward state at a single canonical block.
type RewardStatus struct {
	Round           *big.Int
	Initialized     bool
	Active          bool
	LastRewardRound *big.Int
	RewardCaller    common.Address
}

// Rewarded reports whether reward was already called for the current round.
func (s RewardStatus) Rewarded() bool { return s.LastRewardRound.Cmp(s.Round) >= 0 }

func (c *Contracts) RewardStatus(ctx context.Context, orchestrator common.Address) (RewardStatus, error) {
	var result RewardStatus
	s, err := c.Inspect(ctx)
	if err != nil {
		return result, err
	}
	if result.Round, err = s.number(ctx, "roundsManager", "currentRound"); err != nil {
		return result, err
	}
	initialized, err := s.Call(ctx, "roundsManager", "currentRoundInitialized")
	if err != nil {
		return result, err
	}
	var ok bool
	if result.Initialized, ok = initialized[0].(bool); !ok {
		return result, errors.New("invalid round initialization result")
	}
	bonding, err := s.bonding(ctx)
	if err != nil {
		return result, err
	}
	opts := &bind.CallOpts{Context: ctx}
	if result.Active, err = bonding.IsActiveTranscoder(opts, orchestrator); err != nil {
		return result, err
	}
	transcoder, err := bonding.GetTranscoder(opts, orchestrator)
	if err != nil {
		return result, err
	}
	result.LastRewardRound = transcoder.LastRewardRound
	result.RewardCaller, err = bonding.TranscoderToRewardCaller(opts, orchestrator)
	return result, err
}
