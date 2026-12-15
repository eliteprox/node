package eth

import (
	"context"
	"errors"
	"math/big"

	"github.com/ethereum/go-ethereum/accounts/abi/bind"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
)

var multicall3Address = common.HexToAddress("0xcA11bde05977b3631167028862bE2a173976CA11")
var arbSysAddress = common.HexToAddress("0x64")

var multicall3Metadata = &bind.MetaData{ABI: `[
	{"type":"function","name":"aggregate3","inputs":[{"name":"calls","type":"tuple[]","components":[{"name":"target","type":"address"},{"name":"allowFailure","type":"bool"},{"name":"callData","type":"bytes"}]}],"outputs":[{"name":"returnData","type":"tuple[]","components":[{"name":"success","type":"bool"},{"name":"returnData","type":"bytes"}]}]},
	{"type":"function","name":"getEthBalance","inputs":[{"type":"address"}],"outputs":[{"type":"uint256"}]}
]`}

var arbSysMetadata = &bind.MetaData{ABI: `[
	{"type":"function","name":"arbBlockHash","inputs":[{"type":"uint256"}],"outputs":[{"type":"bytes32"}]}
]`}

type snapshotRead struct {
	contract, method string
	target           common.Address
	output           any
	args             []any
}

func (s *ChainSnapshot) initializedRoundRead(target common.Address) snapshotRead {
	return snapshotRead{"roundsManager", "lastInitializedRound", target, &s.Round, nil}
}

func (s *ChainSnapshot) roundReads(targets paymentContracts, initialized *big.Int) []snapshotRead {
	return []snapshotRead{
		{"roundsManager", "blockHashForRound", targets.rounds, &s.RoundHash, []any{initialized}},
		{"roundsManager", "currentRound", targets.rounds, &s.CurrentRound, nil},
		{"ticketBroker", "ticketValidityPeriod", targets.broker, &s.TicketValidityPeriod, nil},
	}
}

func (s *ChainSnapshot) roundTimingReads(target common.Address) []snapshotRead {
	return []snapshotRead{
		{"roundsManager", "currentRoundStartBlock", target, &s.CurrentRoundStartBlock, nil},
		{"roundsManager", "roundLength", target, &s.RoundLength, nil},
	}
}

func (c *Contracts) readSnapshot(ctx context.Context, ref any, reads ...snapshotRead) error {
	for _, read := range reads {
		values, err := c.CallAt(ctx, ref, read.contract, read.target, read.method, read.args...)
		if err != nil {
			return err
		}
		if err := c.abis[read.contract].Methods[read.method].Outputs.Copy(read.output, values); err != nil {
			return err
		}
	}
	return nil
}

var errSnapshotSubcall = errors.New("payment snapshot subcall failed")

func (o *PaymentObserver) arbitrumSnapshot(ctx context.Context, prior, head *miniHeader, previous ChainSnapshot, balanceDue bool) (ChainSnapshot, common.Hash, *big.Int, error) {
	c := o.chain.Contracts
	snapshot := o.chain.snapshotHeader(head)
	var anchor common.Hash
	reads := []snapshotRead{
		{"arbSys", "arbBlockHash", arbSysAddress, &anchor, []any{(*big.Int)(prior.Number)}},
	}
	for _, entry := range snapshot.addresses.registry() {
		id := crypto.Keccak256Hash([]byte(controllerContractNames[entry.name]))
		reads = append(reads, snapshotRead{"controller", "getContract", c.Controller, entry.to, []any{id}})
	}
	reads = append(reads, snapshot.initializedRoundRead(previous.addresses.rounds))
	reads = append(reads, snapshot.roundReads(previous.addresses, previous.Round)...)
	reads = append(reads, snapshot.roundTimingReads(previous.addresses.rounds)...)
	required := len(reads)
	if o.recipient != (common.Address{}) {
		reads = append(reads, snapshotRead{
			"bondingManager", "isActiveTranscoder", previous.addresses.bonding, &snapshot.recipientActive, []any{o.recipient},
		})
	}
	var balance *big.Int
	if balanceDue {
		reads = append(reads, snapshotRead{
			"multicall3", "getEthBalance", multicall3Address, &balance, []any{o.balanceAccount},
		})
	}
	failed, err := c.aggregateSnapshot(ctx, snapshot.blockReference, reads)
	if err != nil {
		return ChainSnapshot{}, common.Hash{}, nil, err
	}
	// Dependent calls were prepared from the previous snapshot. Resolve and
	// read them directly when the Controller or initialized round has changed.
	if anchor == (common.Hash{}) || snapshot.validateMetadata() != nil || !snapshot.validRoundTiming() ||
		snapshot.addresses != previous.addresses || snapshot.Round.Cmp(previous.Round) != 0 {
		return ChainSnapshot{}, anchor, nil, ErrObservationUnavailable
	}
	if o.recipient != (common.Address{}) {
		snapshot.recipientErr = failed[required]
	}
	return snapshot, anchor, balance, nil
}

func (c *Contracts) aggregateSnapshot(ctx context.Context, ref any, reads []snapshotRead) ([]error, error) {
	type call struct {
		Target       common.Address
		AllowFailure bool
		CallData     []byte
	}
	calls := make([]call, 0, len(reads))
	for _, read := range reads {
		input, err := c.Pack(read.contract, read.method, read.args...)
		if err != nil {
			return nil, err
		}
		calls = append(calls, call{read.target, true, input})
	}
	values, err := c.CallAt(ctx, ref, "multicall3", multicall3Address, "aggregate3", calls)
	if err != nil {
		return nil, err
	}
	var results []struct {
		Success    bool
		ReturnData []byte
	}
	if err := c.abis["multicall3"].Methods["aggregate3"].Outputs.Copy(&results, values); err != nil || len(results) != len(reads) {
		return nil, errors.New("invalid payment snapshot aggregate")
	}
	failed := make([]error, len(reads))
	for i, result := range results {
		read := reads[i]
		if result.Success && len(result.ReturnData) == 32 &&
			c.abis[read.contract].UnpackIntoInterface(read.output, read.method, result.ReturnData) == nil {
			continue
		}
		failed[i] = errSnapshotSubcall
	}
	return failed, nil
}
