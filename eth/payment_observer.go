// Adapted from livepeer/go-livepeer eth/watchers/timewatcher.go and
// eth/blockwatch/block_watcher.go at 597f882cb9f4d42ad8430b0f592afd5929af4a6b:
// Nico Vergauwen (b4605f705, 3aec3aa16), Yondon Fu (0acd88bbd), and
// Rafał Leszko (4b6ede31f, 8c7ec0155). Immutable pinned observations and age
// refusal also adapt Mike Zupper's BlueClawNetwork/livepeer-node eth/chainview.go
// (2d95d40b8, 74f41b11f). Copyright (c) 2017 Livepeer; MIT notice in LICENSE.
package eth

import (
	"context"
	"errors"
	"math/big"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
)

var ErrObservationUnavailable = errors.New("chain observation unavailable")

// Arbitrum's L1 height can stay flat across many fresh L2 heads.
const l1ProgressMaxAge = 60 * time.Second

type payerCacheUpdate uint8

const (
	retainPayers payerCacheUpdate = iota
	resetPayers
	detachPayers
)

// PaymentObserver publishes complete canonical observations. Gaps and reorgs
// rebuild state at the new hash instead of replaying uncertain event history.
type PaymentObserver struct {
	OnRefresh         func(time.Duration, error) // Install before Run; called serially.
	chain             PaymentChain
	interval, maxAge  time.Duration
	now               func() time.Time
	mu                sync.RWMutex
	current           ChainSnapshot
	header            *miniHeader
	generation        uint64
	requireL1         bool
	startedOnL1       bool
	contact, progress time.Time
	l1Progress        time.Time
	l1HighWater       *big.Int
	recipient         common.Address
	balanceAccount    common.Address
	onBalance         func(*big.Int)
	balanceSampledAt  time.Time
	lifecycle         context.Context
	payers            map[payerKey]*payerEntry
	payerReads        sync.WaitGroup
	payerReadLimit    int
	payerReadWait     time.Duration
	payerSlotReleased chan struct{}
	activeReads       int // Includes canceled reads until their RPC exits.
}

func NewPaymentObserver(chain PaymentChain, requireL1 bool, recipient common.Address) *PaymentObserver {
	chain.Observer = nil
	return &PaymentObserver{chain: chain, interval: 5 * time.Second, maxAge: 30 * time.Second, now: time.Now, requireL1: requireL1 || chain.Contracts.RPC.requireL1, recipient: recipient, payerReadLimit: payerReadLimit}
}

// NewSignerPaymentObserver creates an observer for one payer that allows eight
// concurrent funding reads. Additional reads wait up to one second for capacity
// or until their context is canceled.
func NewSignerPaymentObserver(chain PaymentChain, requireL1 bool) *PaymentObserver {
	o := NewPaymentObserver(chain, requireL1, common.Address{})
	o.payerReadLimit = 8
	o.payerReadWait = time.Second
	return o
}

// ObserveRedeemerBalance installs the local wallet's metrics callback before Run.
func (o *PaymentObserver) ObserveRedeemerBalance(account common.Address, observe func(*big.Int)) {
	o.balanceAccount, o.onBalance = account, observe
}

// Run has one service-owned caller. Every RPC inherits the service lifetime.
func (o *PaymentObserver) Run(ctx context.Context) {
	ctx = WithRPCWork(ctx, "background")
	o.mu.Lock()
	lifecycle, cancelReads := context.WithCancel(ctx)
	o.lifecycle = lifecycle
	o.mu.Unlock()
	defer func() {
		o.mu.Lock()
		cancelReads()
		o.mu.Unlock()
		o.payerReads.Wait()
	}()
	ticker := time.NewTicker(o.interval)
	defer ticker.Stop()
	for {
		start := time.Now()
		read, cancel := context.WithTimeout(ctx, o.maxAge)
		err := o.refresh(read)
		cancel()
		if o.OnRefresh != nil {
			o.OnRefresh(time.Since(start), err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// ObserverStatus separates successful contact from accepted state and progress.
// A single provider cannot establish an absolute bound on protocol L1 lag.
type ObserverStatus struct {
	ObservedAt, ContactAt, HeadProgressAt, L1ProgressAt time.Time
	Healthy, RecipientActive                            bool
	RecipientTracked, RecipientFailed                   bool
	RecipientRejection                                  string
	PayerEntries, PayerReads, PayerFailures             int
}

func (o *PaymentObserver) Status() ObserverStatus {
	o.mu.RLock()
	defer o.mu.RUnlock()
	reason := o.viewRejection(o.current, o.l1Progress)
	healthy := reason == ""
	tracked, failed := o.recipient != (common.Address{}), o.current.recipientErr != nil
	switch {
	case !healthy:
	case !tracked:
		reason = "recipient_untracked"
	case failed:
		reason = "recipient_activity_check_failed"
	case !o.current.recipientActive:
		reason = "recipient_inactive"
	}
	status := ObserverStatus{
		ObservedAt: o.current.observedAt, ContactAt: o.contact, HeadProgressAt: o.progress, L1ProgressAt: o.l1Progress,
		RecipientActive: reason == "", RecipientTracked: tracked, RecipientFailed: failed, RecipientRejection: reason,
		PayerEntries: len(o.payers), PayerReads: o.activeReads, Healthy: healthy,
	}
	for _, entry := range o.payers {
		if !entry.valid && entry.failure != nil && entry.failedAt == o.current.BlockHash && entry.failedGeneration == o.current.generation {
			status.PayerFailures++
		}
	}
	return status
}

func (o *PaymentObserver) Snapshot(ctx context.Context) (ChainSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return ChainSnapshot{}, err
	}
	o.mu.RLock()
	defer o.mu.RUnlock()
	if err := o.validate(o.current); err != nil {
		return ChainSnapshot{}, err
	}
	return o.current.clone(), nil
}

func (s ChainSnapshot) clone() ChainSnapshot {
	for _, value := range []**big.Int{&s.Block, &s.Number, &s.Round, &s.CurrentRound, &s.TicketValidityPeriod, &s.CurrentRoundStartBlock, &s.RoundLength} {
		*value = new(big.Int).Set(*value)
	}
	return s
}

func (s ChainSnapshot) ObservedAt() time.Time {
	if s.observedAt.IsZero() { // Injected direct chains have no retained observation.
		return time.Now()
	}
	return s.observedAt
}

// DirectExecutionBlock reports the execution height for a snapshot read without an observer.
func (s ChainSnapshot) DirectExecutionBlock() *big.Int {
	if s.observer != nil {
		return nil
	}
	return s.Number
}

// Validate also rejects snapshots retained across an invalidation or shutdown.
// Direct reads and injected test chains retain their existing behavior.
func (s ChainSnapshot) Validate() error {
	if s.observer == nil {
		return nil
	}
	s.observer.mu.RLock()
	defer s.observer.mu.RUnlock()
	return s.observer.validate(s)
}

func (o *PaymentObserver) validate(s ChainSnapshot) error {
	if o.viewRejection(s, o.l1Progress) != "" {
		return ErrObservationUnavailable
	}
	return nil
}

func (o *PaymentObserver) viewRejection(s ChainSnapshot, l1Progress time.Time) string {
	now := o.now()
	progressMaxAge := o.maxAge
	if o.startedOnL1 {
		progressMaxAge = l1ProgressMaxAge
	}
	switch {
	case o.lifecycle != nil && o.lifecycle.Err() != nil:
		return "chain_observer_stopped"
	case s.generation != o.generation:
		return "chain_view_invalidated"
	case s.observedAt.IsZero():
		return "chain_view_missing"
	case now.Sub(s.observedAt) >= o.maxAge:
		return "chain_view_stale"
	case now.Sub(s.blockTime) >= o.maxAge:
		return "chain_head_stale"
	case now.Sub(l1Progress) >= progressMaxAge:
		return "chain_l1_progress_stale"
	default:
		return ""
	}
}

// Only Run calls refresh.
func (o *PaymentObserver) refresh(ctx context.Context) error {
	at := o.now()
	head, err := o.chain.Contracts.RPC.header(ctx, "latest")
	if err != nil {
		return err
	}
	o.mu.Lock()
	o.contact = o.now()
	prior := o.header
	gap, continuous := false, false
	optimized := false
	if head.Hash == (common.Hash{}) || head.Number == nil {
		o.mu.Unlock()
		return ErrObservationUnavailable
	}
	if prior != nil {
		distance := new(big.Int).Sub((*big.Int)(head.Number), (*big.Int)(prior.Number))
		if distance.Sign() < 0 {
			o.generation++
			o.mu.Unlock()
			return ErrObservationUnavailable
		}
		gap = head.Hash != prior.Hash && distance.Cmp(big.NewInt(1)) > 0
		continuous = distance.Cmp(big.NewInt(1)) == 0 && head.ParentHash == prior.Hash
		optimized = o.chain.Contracts.RPC.arbitrumOne && head.Hash != prior.Hash &&
			(*big.Int)(prior.Number).IsUint64() && (*big.Int)(head.Number).IsUint64() &&
			distance.Sign() > 0 && distance.Cmp(big.NewInt(maxPayerGap)) <= 0
		if head.Hash != prior.Hash && !gap && (distance.Sign() == 0 || head.ParentHash != prior.Hash) {
			o.generation++
		}
	}
	// Usable identity conflicts invalidate even when other header metadata is
	// missing or stale. Such metadata must not restore a rejected observation.
	if head.Timestamp == nil || (o.requireL1 && head.L1BlockNumber == nil) {
		o.mu.Unlock()
		return ErrObservationUnavailable
	}
	blockTime := time.Unix(int64(*head.Timestamp), 0)
	if at.Sub(blockTime) >= o.maxAge || blockTime.After(at.Add(o.maxAge)) {
		o.mu.Unlock()
		return ErrObservationUnavailable
	}
	if prior != nil && head.Hash == prior.Hash {
		// A lagging backend may return N, N-1, then N again. Restore the
		// immutable observation without renewing any freshness deadline.
		o.current.generation = o.generation
		err := o.validate(o.current)
		o.mu.Unlock()
		return err
	}
	previous := o.current
	watchPayers := false
	if optimized && (gap || continuous) {
		_, watchPayers = o.prunePayers(at)
	}
	o.mu.Unlock()
	balanceDue := o.balanceAccount != (common.Address{}) && o.onBalance != nil && at.Sub(o.balanceSampledAt) >= time.Minute
	anchorProven := false
	if optimized {
		var changed map[common.Address]bool
		update := detachPayers
		if watchPayers {
			changed, update = o.payerChanges(ctx, prior, head, previous, true, true)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		s, anchor, balance, err := o.arbitrumSnapshot(ctx, prior, head, previous, balanceDue)
		anchorProven = anchor == prior.Hash
		displaced := anchor != (common.Hash{}) && anchor != prior.Hash
		if displaced {
			o.invalidate()
		}
		if err == nil {
			if displaced || (!gap && !continuous) || s.CurrentRound.Cmp(previous.CurrentRound) != 0 {
				update = resetPayers
			}
			if err := o.publish(ctx, prior, head, s, at, blockTime, changed, update, false); err != nil {
				return err
			}
			if balanceDue {
				o.reportBalance(at, balance)
			}
			return nil
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// When the aggregate failed, rebuild from pinned reads and refetch payer
	// values on demand. The legacy path still proves its own canonical head.
	return o.refreshPinned(ctx, prior, head, at, blockTime, gap, continuous, optimized, anchorProven, balanceDue)
}

func (o *PaymentObserver) refreshPinned(ctx context.Context, prior, head *miniHeader, at, blockTime time.Time, gap, continuous, discardPayers, anchorProven, balanceDue bool) error {
	rebuild := false
	if anchorProven {
		continuous = true
	} else if gap || discardPayers {
		var err error
		continuous, err = o.checkRetainedHeader(ctx, prior)
		rebuild = err != nil && !o.Status().Healthy
		if err != nil && (!rebuild || ctx.Err() != nil) {
			return err
		}
	}
	rpc := o.chain.Contracts.RPC
	verified := false
	if rpc.arbitrumOne && prior != nil && !rebuild {
		defer func() {
			if !verified && ctx.Err() == nil {
				_, _ = o.checkRetainedHeader(ctx, prior)
			}
		}()
	}
	s, err := o.chain.snapshotAt(ctx, head, true)
	if err != nil {
		return err
	}
	// Local admission follows go-livepeer/core/orchestrator.go isActive at
	// 597f882c (Nico Vergauwen, 5bfee8f7; MIT, see LICENSE). Retain node's
	// canonical contract predicate rather than duplicating round arithmetic.
	// Per-entry failure isolation adapts Mike Zupper's PR #1 eth/chainview.go,
	// 68c7834921c7218d16dbd883e2b7e87f6d7804d5 (MIT, see LICENSE).
	if o.recipient != (common.Address{}) {
		s.recipientActive, s.recipientErr = o.chain.activeAt(ctx, s.addresses.bonding, o.recipient, s)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var changed map[common.Address]bool
	update := resetPayers
	if !discardPayers && !rebuild {
		changed, update = o.payerChanges(ctx, prior, head, s, continuous, false)
		if err := ctx.Err(); err != nil {
			return err
		}
		if gap && update == resetPayers {
			o.invalidate()
		}
	}
	// Hash-pinned logs can outlive their canonical block, even on a reset.
	verified, err = rpc.matchesHeader(ctx, head)
	if err != nil {
		return err
	}
	if !verified {
		if !rpc.arbitrumOne {
			o.invalidate()
		}
		return ErrObservationUnavailable
	}
	// Separate height lookups can come from different backends. Retire the
	// prior generation when publishing a gap recovery without ancestry proof.
	revokePrior := rebuild || (discardPayers && gap && continuous && !anchorProven)
	if err := o.publish(ctx, prior, head, s, at, blockTime, changed, update, revokePrior); err != nil {
		return err
	}
	if remaining := o.interval - o.now().Sub(at); balanceDue && remaining > 0 {
		sample, cancel := context.WithTimeout(ctx, remaining)
		defer cancel()
		var balance *hexutil.Big
		if rpc.ethereum.Client().CallContext(sample, &balance, "eth_getBalance", o.balanceAccount, s.blockReference) != nil {
			balance = nil
		}
		o.reportBalance(at, (*big.Int)(balance))
	}
	return nil
}

func (o *PaymentObserver) checkRetainedHeader(ctx context.Context, prior *miniHeader) (bool, error) {
	matches, err := o.chain.Contracts.RPC.matchesHeader(ctx, prior)
	if err == nil && !matches {
		o.invalidate()
	}
	return matches, err
}

func (o *PaymentObserver) reportBalance(at time.Time, balance *big.Int) {
	o.balanceSampledAt = at
	if balance != nil {
		o.onBalance(balance)
	}
}

func (o *PaymentObserver) publish(ctx context.Context, prior, head *miniHeader, s ChainSnapshot, at, blockTime time.Time, changed map[common.Address]bool, update payerCacheUpdate, revokePrior bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	progress, l1Progress, highWater := o.progress, o.l1Progress, o.l1HighWater
	if prior == nil || (*big.Int)(head.Number).Cmp((*big.Int)(prior.Number)) > 0 {
		progress = at
	}
	if highWater == nil || s.Block.Cmp(highWater) > 0 {
		l1Progress, highWater = at, s.Block
	}
	s.observer, s.generation, s.observedAt, s.blockTime = o, o.generation, at, blockTime
	if o.viewRejection(s, l1Progress) != "" {
		return ErrObservationUnavailable
	}
	if revokePrior || (prior != nil && !o.current.sameTicketSchedule(s)) {
		o.generation++
		s.generation = o.generation
	}
	if prior == nil {
		// Tie the deadline to the clock that established the progress baseline.
		o.startedOnL1 = head.L1BlockNumber != nil
	}
	if update == detachPayers {
		// Reads started during a skipped query can finish for their existing
		// waiters on the prior snapshot without advancing the cache.
		clear(o.payers)
	} else {
		for key, entry := range o.payers {
			if _, affected := changed[key.payer]; update == resetPayers || affected {
				entry.version++
				entry.valid, entry.failure = false, nil
			}
		}
	}
	o.current, o.header = s, head
	o.progress, o.l1Progress, o.l1HighWater = progress, l1Progress, highWater
	o.requireL1 = o.requireL1 || head.L1BlockNumber != nil
	return nil
}

func (s ChainSnapshot) sameTicketSchedule(next ChainSnapshot) bool {
	if s.TicketValidityPeriod.Cmp(next.TicketValidityPeriod) != 0 || s.RoundLength.Cmp(next.RoundLength) != 0 {
		return false
	}
	blocks := new(big.Int).Sub(next.CurrentRound, s.CurrentRound)
	blocks.Mul(blocks, s.RoundLength).Add(blocks, s.CurrentRoundStartBlock)
	return blocks.Cmp(next.CurrentRoundStartBlock) == 0
}
