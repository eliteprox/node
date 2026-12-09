package orchestrator

import (
	"context"
	"math/big"
	"time"

	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/livepeer/node/eth"
	"github.com/livepeer/node/pm"
)

// Ported from go-livepeer/pm/recipient.go's senderNonces. A restart rotates the
// recipient key, so parameters from a prior lifetime cannot authenticate.
// Originally by Yondon Fu, with expiry cleanup by Nico Vergauwen
// (7a7c656e2fffcc03ee77cece1b05d91dde3162a9) and map maintenance by Ivan Poleshchuk
// (d3a7d7ddacca48a52ec9e506cfd9fe4b8e742ae4).
type recipientNonces struct {
	nonceSeen       map[uint32]bool
	expirationBlock *big.Int
}

// observeBlock performs the upstream nonce cleanup at parameter expiry. Keep
// expiry monotonic within a recipient lifetime so a backward chain observation
// cannot revive parameters whose replay guards have already been removed.
// Caller holds e.mu.
func (e *PaymentEngine) observeBlock(block *big.Int) {
	if block.Cmp(e.lastSeenBlock) <= 0 {
		return
	}
	e.lastSeenBlock.Set(block)
	for key, nonces := range e.ticketNonces {
		if nonces.expirationBlock.Cmp(block) <= 0 {
			e.nonceCount -= len(nonces.nonceSeen)
			delete(e.ticketNonces, key)
		}
	}
}

func (e *PaymentEngine) observeSnapshot(snapshot pm.ChainSnapshot) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.observeSnapshotLocked(snapshot)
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
