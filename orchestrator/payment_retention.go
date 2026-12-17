package orchestrator

import (
	"context"
	"math/big"
	"time"

	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/livepeer/node/eth"
	"github.com/livepeer/node/pm"
)

const (
	ticketNonceLimit                = 600
	maxPaymentReplayRecords         = 100_000
	maxPaymentReplayRecordsPerPayer = 1_000
)

type ticketNonceBitmap [ticketNonceLimit / 8]byte

// add returns false for an invalid or already present nonce.
func (b *ticketNonceBitmap) add(nonce uint32) bool {
	if nonce == 0 || nonce >= ticketNonceLimit {
		return false
	}
	index, mask := nonce/8, byte(1<<(nonce%8))
	if b[index]&mask != 0 {
		return false
	}
	b[index] |= mask
	return true
}

func (b *ticketNonceBitmap) overlaps(other *ticketNonceBitmap) bool {
	for i := range b {
		if b[i]&other[i] != 0 {
			return true
		}
	}
	return false
}

type paymentReplayRecord struct {
	payer  ethcommon.Address
	nonces ticketNonceBitmap
}

// Caller holds e.mu. Additional nonces in an existing record use the same bitmap.
func (e *PaymentEngine) checkReplayCapacityLocked(payer ethcommon.Address, randHash ethcommon.Hash) error {
	if e.replayRecords[randHash] != nil {
		return nil
	}
	if len(e.replayRecords) >= maxPaymentReplayRecords {
		return errPaymentTicketCapacity
	}
	if e.replayCountByPayer[payer] >= maxPaymentReplayRecordsPerPayer {
		return errPayerReplayCapacity
	}
	return nil
}

// Caller holds e.mu and has checked replay capacity and expiry.
func (e *PaymentEngine) rememberPaymentNoncesLocked(payer ethcommon.Address, randHash ethcommon.Hash, expiry *big.Int, batch *ticketNonceBitmap) {
	if record := e.replayRecords[randHash]; record != nil {
		for i, bits := range batch {
			record.nonces[i] |= bits
		}
		return
	}
	e.replayRecords[randHash] = &paymentReplayRecord{payer: payer, nonces: *batch}
	e.replayCountByPayer[payer]++
	block := ethcommon.BigToHash(expiry)
	e.replayByExpiry[block] = append(e.replayByExpiry[block], randHash)
}

// observeBlock expires replay records. Valid records can expire in at most
// paymentChallengeLifetime distinct blocks. Keep the watermark monotonic so
// earlier observations cannot revive parameters whose replay guards expired.
// Based on go-livepeer/pm/recipient.go by Yondon Fu, Nico Vergauwen (7a7c656e)
// and Ivan Poleshchuk (d3a7d7dd).
// Caller holds e.mu.
func (e *PaymentEngine) observeBlock(block *big.Int) {
	if block.Cmp(e.lastSeenBlock) <= 0 {
		return
	}
	e.lastSeenBlock.Set(block)
	observed := ethcommon.BigToHash(block)
	for expiry, hashes := range e.replayByExpiry {
		if expiry.Cmp(observed) > 0 {
			continue
		}
		for _, randHash := range hashes {
			payer := e.replayRecords[randHash].payer
			delete(e.replayRecords, randHash)
			e.replayCountByPayer[payer]--
			if e.replayCountByPayer[payer] == 0 {
				delete(e.replayCountByPayer, payer)
			}
		}
		delete(e.replayByExpiry, expiry)
	}
}

func (e *PaymentEngine) observeSnapshot(snapshot pm.ChainSnapshot) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.observeSnapshotLocked(snapshot)
}

func (e *PaymentEngine) observeReceiptSnapshot(snapshot pm.ChainSnapshot, payer ethcommon.Address, params pm.TicketParams) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.observeSnapshotLocked(snapshot); err != nil {
		return paymentObservation{err, "error"}
	}
	// Expired quotes cannot allocate a replay record. Continue through the
	// usual funding and expiry checks to preserve their error ordering.
	if params.ExpirationBlock.Cmp(e.lastSeenBlock) <= 0 {
		return nil
	}
	return e.checkReplayCapacityLocked(payer, params.RecipientRandHash)
}

// Caller holds e.mu. Direct reads cannot regress or disagree at the same height.
func (e *PaymentEngine) observeSnapshotLocked(snapshot pm.ChainSnapshot) error {
	if err := snapshot.Validate(); err != nil {
		return err
	}
	if snapshot.Block == nil || snapshot.Block.Sign() < 0 || snapshot.Block.BitLen() > 256 {
		return eth.ErrObservationUnavailable
	}
	if block := snapshot.DirectExecutionBlock(); block != nil {
		if block.Sign() < 0 || snapshot.BlockHash == (ethcommon.Hash{}) ||
			(e.lastDirectBlock != nil && block.Cmp(e.lastDirectBlock) < 0) {
			return eth.ErrObservationUnavailable
		}
		if e.lastDirectBlock == nil || block.Cmp(e.lastDirectBlock) > 0 {
			e.lastDirectBlock = new(big.Int).Set(block)
			e.lastDirectHash = snapshot.BlockHash
		} else if snapshot.BlockHash != e.lastDirectHash {
			// Competing hashes at this height are unusable until the chain advances.
			e.lastDirectHash = ethcommon.Hash{}
			return eth.ErrObservationUnavailable
		}
	}
	e.observeBlock(snapshot.Block)
	return nil
}

// PruneControlState bounds process-local session and nonce state. Winning
// tickets and uncertain broadcasts remain durable for redemption/recovery.
func (e *PaymentEngine) PruneControlState(ctx context.Context) error {
	snapshot, err := e.chain.Snapshot(ctx)
	e.mu.Lock()
	defer e.mu.Unlock()
	cutoff := time.Now().Add(-24 * time.Hour)
	for manifest, session := range e.sessions {
		if session.updated.Before(cutoff) {
			delete(e.sessions, manifest)
		}
	}
	if err != nil {
		return err
	}
	return e.observeSnapshotLocked(snapshot)
}
