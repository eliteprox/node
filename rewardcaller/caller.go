package rewardcaller

import (
	"bytes"
	"context"
	"errors"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/livepeer/node/eth"
)

// Outcomes of one orchestrator check; also the values of the outcome metric label.
const (
	outcomeRewarded        = "rewarded"
	outcomeAlreadyRewarded = "already_rewarded"
	outcomeUninitialized   = "round_not_initialized"
	outcomePending         = "pending"
	outcomeInactive        = "inactive"
	outcomeUnauthorized    = "unauthorized"
	outcomeFailed          = "failed"
)

// chain is the protocol access one pass needs.
type chain interface {
	RewardStatus(context.Context, common.Address) (eth.RewardStatus, error)
	Reward(context.Context, common.Address) (common.Hash, error)
}

type rewardCheck struct {
	Orchestrator    common.Address
	Outcome         string
	Round           *big.Int
	LastRewardRound *big.Int
	Transaction     common.Hash
	Err             error
}

// stageError records where a check failed. Logs carry the stage and error kind,
// never raw error text, which may echo RPC responses.
type stageError struct {
	stage string
	err   error
}

func (e stageError) Error() string { return e.stage + ": " + e.err.Error() }
func (e stageError) Unwrap() error { return e.err }

func failureStage(err error) string {
	var s stageError
	if errors.As(err, &s) {
		return s.stage
	}
	return "unknown"
}

func rewardOne(ctx context.Context, c chain, wallet, orchestrator common.Address) rewardCheck {
	r := rewardCheck{Orchestrator: orchestrator}
	status, err := c.RewardStatus(ctx, orchestrator)
	if err != nil {
		r.Outcome, r.Err = outcomeFailed, stageError{"status", err}
		return r
	}
	r.Round, r.LastRewardRound = status.Round, status.LastRewardRound
	switch {
	case status.RewardCaller != wallet:
		// Checked every pass: an orchestrator can revoke or replace its caller at any time.
		r.Outcome = outcomeUnauthorized
	case !status.Active:
		r.Outcome = outcomeInactive
	case status.Rewarded():
		r.Outcome = outcomeAlreadyRewarded
	case !status.Initialized:
		r.Outcome = outcomeUninitialized
	default:
		r.Transaction, r.Err = c.Reward(ctx, orchestrator)
		switch {
		case errors.Is(r.Err, errPending), errors.Is(r.Err, errNotNeeded):
			r.Outcome, r.Err = outcomePending, nil
		case r.Err != nil:
			r.Outcome = outcomeFailed
		default:
			r.Outcome = outcomeRewarded
		}
	}
	return r
}

// errPending defers the current orchestrator's reward to a later pass.
var errPending = errors.New("wallet transaction pending")

// protocol submits delegated reward calls from the dedicated wallet. At most one
// transaction is outstanding: a second submission at the next nonce would queue
// behind it and could revert after the first lands.
type protocol struct {
	*eth.Contracts
	key         eth.Signer
	chainID     *big.Int
	wait        eth.WaitOptions
	outstanding *eth.SignedTransaction         // Latest attempt not known to be resolved.
	target      common.Address                 // Orchestrator the outstanding transaction rewards.
	replaced    uint64                         // Fee replacements already spent on it, across polls.
	attempts    []common.Hash                  // Every attempted hash on the outstanding nonce.
	owners      map[common.Hash]common.Address // Target of each attempt.
}

func (p *protocol) clearOutstanding() {
	p.outstanding = nil
	p.attempts = nil
	p.owners = nil
}

// Reward plans rewardForTranscoder, which simulates the call first: an
// unauthorized caller or a round already rewarded fails before signing. The
// wallet's confirmed and pending nonces decide whether anything is in flight,
// including a transaction from before a restart, so no error text is classified.
func (p *protocol) Reward(ctx context.Context, orchestrator common.Address) (common.Hash, error) {
	wallet := p.key.Address()
	latest, err := p.RPC.NonceAt(ctx, wallet)
	if err != nil {
		return common.Hash{}, stageError{"nonce", err}
	}
	pending, err := p.RPC.PendingNonceAt(ctx, wallet)
	if err != nil {
		return common.Hash{}, stageError{"nonce", err}
	}
	if tx := p.outstanding; tx != nil {
		switch {
		case latest > tx.Nonce: // Mined; the next status read decides what is left to do.
			p.clearOutstanding()
			return tx.Hash, errPending
		case pending < latest:
			return tx.Hash, errPending
		case p.target != orchestrator:
			if p.replaced >= p.wait.MaxReplacements {
				return tx.Hash, errPending
			}
			status, err := p.RewardStatus(ctx, p.target)
			if err != nil {
				return tx.Hash, stageError{"status", err}
			}
			if status.RewardCaller == wallet && status.Active && status.Initialized && !status.Rewarded() {
				return tx.Hash, errPending
			}
			return p.replaceTarget(ctx, *tx, orchestrator)
		case pending == latest: // A stale nonce read cannot prove the transaction was dropped.
			known, err := p.RPC.TransactionKnown(ctx, tx.Hash)
			if err != nil {
				return tx.Hash, stageError{"transaction", err}
			}
			if !known {
				if err := p.Broadcast(ctx, *tx); err != nil {
					if p.replaced < p.wait.MaxReplacements {
						return p.replaceTarget(ctx, *tx, orchestrator)
					}
					return tx.Hash, stageError{"broadcast", err}
				}
				return p.confirm(ctx, orchestrator, *tx)
			}
			if p.replaced >= p.wait.MaxReplacements {
				return tx.Hash, errPending
			}
			return p.confirm(ctx, orchestrator, *tx)
		case p.replaced >= p.wait.MaxReplacements:
			return tx.Hash, errPending // Allowance spent: wait for the node, no further fee bumps.
		default:
			return p.confirm(ctx, orchestrator, *tx)
		}
	}
	if pending != latest {
		return common.Hash{}, errPending
	}
	plan, err := p.RewardForTranscoder(ctx, wallet, orchestrator)
	if err != nil {
		return common.Hash{}, stageError{"simulate", err}
	}
	p.ResetNonceReservation(wallet) // Nothing is in flight: take the node's pending nonce.
	signed, err := p.Prepare(ctx, plan, p.key, p.chainID)
	if err != nil {
		return common.Hash{}, stageError{"sign", err}
	}
	if signed.Nonce != latest {
		p.ResetNonceReservation(wallet)
		return common.Hash{}, errPending
	}
	if err = p.BroadcastWithHook(ctx, signed, func() error {
		p.outstanding, p.target, p.replaced = &signed, orchestrator, 0
		p.attempts = []common.Hash{signed.Hash}
		p.owners = map[common.Hash]common.Address{signed.Hash: orchestrator}
		return nil
	}); err != nil {
		return signed.Hash, stageError{"broadcast", err}
	}
	return p.confirm(ctx, orchestrator, signed)
}

// replaceTarget keeps the held nonce while planning for the currently payable target.
func (p *protocol) replaceTarget(ctx context.Context, previous eth.SignedTransaction, orchestrator common.Address) (common.Hash, error) {
	plan, err := p.RewardForTranscoder(ctx, p.key.Address(), orchestrator)
	if err != nil {
		return previous.Hash, stageError{"simulate", err}
	}
	signed, err := p.PrepareReplacement(ctx, previous, plan, p.key, p.chainID)
	if err != nil {
		return previous.Hash, stageError{"sign", err}
	}
	if err = p.BroadcastWithHook(ctx, signed, func() error {
		p.outstanding, p.target, p.replaced = &signed, orchestrator, p.replaced+1
		p.attempts = append(p.attempts, signed.Hash)
		p.owners[signed.Hash] = orchestrator
		return nil
	}); err != nil {
		return signed.Hash, stageError{"broadcast", err}
	}
	return p.confirm(ctx, orchestrator, signed)
}

var errNotNeeded = errors.New("reward no longer needed or authorized")

// confirm waits on tx and keeps every fee replacement on its nonce. Before each
// fee bump it rereads the orchestrator and stops if the reward would revert
// (authorization revoked, orchestrator inactive, round uninitialized or already
// rewarded). The replacement allowance covers the transaction's whole life, so a
// resumed wait gets only what is left.
func (p *protocol) confirm(ctx context.Context, orchestrator common.Address, tx eth.SignedTransaction) (common.Hash, error) {
	wait := p.wait
	wait.MaxReplacements -= p.replaced
	wait.PriorAttempts = p.attempts
	confirmation, err := p.WaitConfirmation(ctx, tx, p.key, wait, func(next eth.SignedTransaction, _ eth.TransactionPlan) error {
		status, err := p.RewardStatus(ctx, orchestrator)
		if err != nil {
			return err
		}
		if status.RewardCaller != p.key.Address() || !status.Active || !status.Initialized || status.Rewarded() {
			return errNotNeeded
		}
		p.outstanding, p.replaced = &next, p.replaced+1
		p.attempts = append(p.attempts, next.Hash)
		p.owners[next.Hash] = orchestrator
		return nil
	})
	hash := tx.Hash
	if confirmation.Hash != (common.Hash{}) {
		hash = confirmation.Hash
		owner := p.owners[hash]
		p.clearOutstanding()
		if owner != orchestrator {
			return hash, errPending
		}
	} else if p.outstanding != nil {
		hash = p.outstanding.Hash
	}
	if err != nil {
		return hash, stageError{"confirm", err}
	}
	return hash, nil
}

var rewardForTranscoder = crypto.Keccak256([]byte("rewardForTranscoderWithHint(address,address,address)"))[:4]

// broadcastPolicy runs before every broadcast, including fee replacements: the
// call must be a delegated reward to BondingManager. The service never sends
// plain reward(). The dedicated wallet policy is enforced at startup only.
func broadcastPolicy(c *eth.Contracts, chainID *big.Int) func(context.Context, *types.Transaction) error {
	return func(ctx context.Context, tx *types.Transaction) error {
		if tx.ChainId().Cmp(chainID) != 0 {
			return errors.New("reward transaction chain mismatch")
		}
		bonding, err := c.Resolve(ctx, "bondingManager")
		if err != nil {
			return err
		}
		if tx.To() == nil || *tx.To() != bonding || !bytes.HasPrefix(tx.Data(), rewardForTranscoder) {
			return errors.New("reward caller only broadcasts BondingManager.rewardForTranscoder")
		}
		return nil
	}
}
