// Sender-key event invalidation and pinned recovery adapt livepeer/go-livepeer
// eth/watchers/senderwatcher.go (341b39a0c, 57e288706), by Nico Vergauwen.
// Immutable results, idle eviction and shared cold reads adapt Mike Zupper's
// BlueClawNetwork/livepeer-node eth/chainview.go (898977754, 5f20cab0f).
// Copyright (c) 2017 Livepeer; MIT notice in LICENSE.
package eth

import (
	"bytes"
	"context"
	"errors"
	"math/big"
	"slices"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
)

const payerEntries = 1024
const payerReadLimit = 4
const payerIdle = 10 * time.Minute
const maxPayerGap = 128

type payerKey struct{ payer, recipient common.Address }
type payerEntry struct {
	info             SenderInfo
	valid            bool
	used             time.Time
	version          uint64
	failure          error
	failedAt         common.Hash
	failedGeneration uint64
	job              *payerRead
}
type payerRead struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	info    SenderInfo
	err     error
}

func (i SenderInfo) clone() SenderInfo {
	i.Snapshot = i.Snapshot.clone()
	i.Deposit, i.Reserve, i.WithdrawRound = new(big.Int).Set(i.Deposit), new(big.Int).Set(i.Reserve), new(big.Int).Set(i.WithdrawRound)
	return i
}

func (o *PaymentObserver) senderInfo(ctx context.Context, payer, recipient common.Address) (SenderInfo, error) {
	key := payerKey{payer, recipient}
	var job *payerRead
	admission := ctx
	var stopWaiting context.CancelFunc
	for {
		o.mu.Lock()
		if err := admission.Err(); err != nil {
			o.mu.Unlock()
			if stopWaiting != nil {
				return SenderInfo{}, ErrObservationUnavailable
			}
			return SenderInfo{}, err
		}
		if err := o.validate(o.current); err != nil {
			o.mu.Unlock()
			return SenderInfo{}, err
		}
		now, entry := o.now(), o.payers[key]
		if entry != nil {
			entry.used = now
			if entry.valid {
				info := entry.info
				info.Snapshot = o.current
				o.mu.Unlock()
				return info.clone(), nil
			}
			if entry.failure != nil && entry.failedAt == o.current.BlockHash && entry.failedGeneration == o.current.generation {
				err := entry.failure
				o.mu.Unlock()
				return SenderInfo{}, err
			}
			if job = entry.job; job != nil {
				break
			}
		}
		if o.activeReads < o.payerReadLimit {
			if entry == nil {
				oldest, _ := o.prunePayers(now)
				if len(o.payers) >= payerEntries {
					delete(o.payers, oldest)
				}
				if o.payers == nil {
					o.payers = make(map[payerKey]*payerEntry)
				}
				entry = &payerEntry{used: now}
				o.payers[key] = entry
			}
			work, _ := ctx.Value(rpcWorkKey{}).(string)
			read, cancel := context.WithTimeout(WithRPCWork(o.lifecycle, work), 15*time.Second)
			job = &payerRead{done: make(chan struct{}), cancel: cancel}
			entry.job = job
			o.activeReads++
			o.payerReads.Add(1)
			go o.readPayer(read, key, entry, job, entry.version, o.current)
			break
		}
		if o.payerReadWait == 0 {
			o.mu.Unlock()
			return SenderInfo{}, ErrObservationUnavailable
		}
		if stopWaiting == nil {
			admission, stopWaiting = context.WithTimeout(ctx, o.payerReadWait)
			defer stopWaiting()
		}
		if o.payerSlotReleased == nil {
			o.payerSlotReleased = make(chan struct{})
		}
		released := o.payerSlotReleased
		o.mu.Unlock()
		select {
		case <-admission.Done():
			return SenderInfo{}, ErrObservationUnavailable
		case <-released:
		}
	}
	job.waiters++
	o.mu.Unlock()
	select {
	case <-ctx.Done():
	case <-job.done:
	}
	o.mu.Lock()
	job.waiters--
	if job.waiters == 0 {
		job.cancel()
	}
	o.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return SenderInfo{}, err
	}
	if job.err != nil {
		if errors.Is(job.err, context.Canceled) {
			return SenderInfo{}, ErrObservationUnavailable
		}
		return SenderInfo{}, job.err
	}
	if err := job.info.Snapshot.Validate(); err != nil {
		return SenderInfo{}, err
	}
	return job.info.clone(), nil
}

// prunePayers runs with the observer lock held.
func (o *PaymentObserver) prunePayers(now time.Time) (oldest payerKey, watch bool) {
	var last time.Time
	for key, entry := range o.payers {
		if entry.job == nil && now.Sub(entry.used) >= payerIdle {
			delete(o.payers, key)
			continue
		}
		watch = watch || entry.valid || entry.job != nil
		if entry.job == nil && (last.IsZero() || entry.used.Before(last)) {
			oldest, last = key, entry.used
		}
	}
	return oldest, watch
}

func (o *PaymentObserver) readPayer(ctx context.Context, key payerKey, entry *payerEntry, job *payerRead, version uint64, snapshot ChainSnapshot) {
	defer o.payerReads.Done()
	defer job.cancel()
	info, err := o.chain.senderInfoAt(ctx, key.payer, key.recipient, snapshot)
	o.mu.Lock()
	defer o.mu.Unlock()
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = o.validate(snapshot)
	}
	if err == nil && entry.version != version {
		err = ErrObservationUnavailable
	}
	if o.payers[key] == entry {
		if err == nil {
			// Complete intervening logs left this entry unchanged; advance metadata too.
			info.Snapshot = o.current
			entry.info, entry.valid = info, true
			entry.failure = nil
		} else if ctx.Err() == nil && entry.version == version && !errors.Is(err, ErrObservationUnavailable) {
			entry.failure, entry.failedAt, entry.failedGeneration = err, snapshot.BlockHash, snapshot.generation
		}
	}
	job.info, job.err = info, err
	entry.job = nil
	o.activeReads--
	close(job.done)
	if o.payerSlotReleased != nil {
		close(o.payerSlotReleased)
		o.payerSlotReleased = nil
	}
}

func (o *PaymentObserver) invalidate() {
	o.mu.Lock()
	o.generation++
	o.mu.Unlock()
}

var payerEvents = map[string][]string{
	"ticketBroker":   {"DepositFunded", "ReserveFunded", "ReserveClaimed", "Withdrawal", "WinningTicketTransfer", "Unlock", "UnlockCancelled", "SetController"},
	"bondingManager": {"TranscoderActivated", "TranscoderDeactivated", "ParameterUpdate", "SetController"},
	"controller":     {"SetContractInfo"},
}

// Emitter and ABI topic lookup adapt Nico Vergauwen's go-livepeer EventDecoder
// (eth/watchers/eventdecoder.go, 113d773e8ac7). MIT notice in LICENSE.
func (c *Contracts) collectPayerChange(log types.Log, addresses paymentContracts, changed map[common.Address]bool, strict bool) (reset bool) {
	if log.Removed || len(log.Topics) == 0 {
		return true
	}
	var binding string
	switch log.Address {
	case addresses.broker:
		binding = "ticketBroker"
	case addresses.bonding:
		binding = "bondingManager"
	case c.Controller:
		binding = "controller"
	default:
		return strict
	}
	event, err := c.abis[binding].EventByID(log.Topics[0])
	if err != nil {
		return strict
	}
	if !slices.Contains(payerEvents[binding], event.Name) {
		return false
	}
	if binding != "ticketBroker" || event.Name == "SetController" || len(log.Topics) < 2 {
		return true
	}
	payer := common.BytesToAddress(log.Topics[1][:])
	if log.Topics[1] != common.BytesToHash(payer[:]) {
		return true
	}
	changed[payer] = true
	return false
}

func mayHavePayerLogs(block *miniHeader, addresses []common.Address) bool {
	return block.LogsBloom == nil || slices.ContainsFunc(addresses, func(address common.Address) bool {
		return block.LogsBloom.Test(address.Bytes())
	})
}

// Range polling follows Rafał Leszko's go-livepeer block watcher (907247e74206).
// Ranged logs rely on the provider returning complete history for the verified
// candidate's chain. The pinned path links every block back to the anchor.
func (o *PaymentObserver) payerChanges(ctx context.Context, prior, head *miniHeader, snapshot ChainSnapshot, continuous, ranged bool) (map[common.Address]bool, payerCacheUpdate) {
	if !continuous {
		return nil, resetPayers
	}
	distance := new(big.Int).Sub((*big.Int)(head.Number), (*big.Int)(prior.Number))
	if !ranged && (distance.Cmp(big.NewInt(maxPayerGap)) > 0 ||
		o.current.CurrentRound.Cmp(snapshot.CurrentRound) != 0 || o.current.addresses != snapshot.addresses) {
		return nil, resetPayers
	}
	c := o.chain.Contracts
	query := ethereum.FilterQuery{Addresses: []common.Address{snapshot.addresses.broker, snapshot.addresses.bonding, c.Controller}}
	if ranged {
		var topics []common.Hash
		for binding, names := range payerEvents {
			for _, name := range names {
				topics = append(topics, c.abis[binding].Events[name].ID)
			}
		}
		slices.SortFunc(topics, func(a, b common.Hash) int { return bytes.Compare(a[:], b[:]) })
		query.Topics = [][]common.Hash{slices.Compact(topics)}
		if distance.Int64() > 1 {
			query.FromBlock = new(big.Int).Add((*big.Int)(prior.Number), big.NewInt(1))
			query.ToBlock = (*big.Int)(head.Number)
		}
	}
	changed := make(map[common.Address]bool)
	block := head
	for remaining := distance.Int64(); remaining > 0; remaining-- {
		from, to := (*big.Int)(block.Number).Uint64(), (*big.Int)(block.Number).Uint64()
		hashes := map[uint64]common.Hash{to: block.Hash, to - 1: block.ParentHash}
		if query.FromBlock != nil {
			from = query.FromBlock.Uint64()
		} else {
			if remaining == 1 && block.ParentHash != prior.Hash {
				return nil, resetPayers
			}
			query.BlockHash = &block.Hash
		}
		if query.FromBlock != nil || mayHavePayerLogs(block, query.Addresses) {
			logs, err := c.RPC.ethereum.FilterLogs(ctx, query)
			if err != nil || (ranged && logs == nil) {
				return nil, resetPayers
			}
			for _, log := range logs {
				known := hashes[log.BlockNumber]
				if log.BlockNumber < from || log.BlockNumber > to || log.BlockHash == (common.Hash{}) ||
					(known != (common.Hash{}) && known != log.BlockHash) ||
					(ranged && (len(log.Topics) == 0 || !slices.Contains(query.Topics[0], log.Topics[0]))) ||
					c.collectPayerChange(log, snapshot.addresses, changed, ranged) {
					return nil, resetPayers
				}
				hashes[log.BlockNumber] = log.BlockHash
			}
		}
		if ranged || remaining == 1 {
			break
		}
		number := new(big.Int).Sub((*big.Int)(block.Number), big.NewInt(1))
		parent, err := c.RPC.header(ctx, hexutil.EncodeBig(number))
		if err != nil || parent.Number == nil || (*big.Int)(parent.Number).Cmp(number) != 0 || parent.Hash != block.ParentHash {
			return nil, resetPayers
		}
		block = parent
	}
	return changed, retainPayers
}
