package eth

import (
	"context"
	"math/big"

	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/signer/core/apitypes"
)

// Signer authorizes messages and transactions for one Ethereum account without
// exposing where its key is held. Signatures are 65 bytes with V of 27 or 28.
type Signer interface {
	Address() ethcommon.Address
	// SignMessage signs message with the Ethereum signed-message prefix.
	SignMessage(ctx context.Context, message []byte) ([]byte, error)
	// SignTypedData signs the EIP-712 digest returned by TypedDataHash.
	SignTypedData(ctx context.Context, data apitypes.TypedData) ([]byte, error)
	// SignTransaction binds the signature to chainID, which an unsigned legacy
	// transaction cannot encode itself.
	SignTransaction(ctx context.Context, tx *types.Transaction, chainID *big.Int) (*types.Transaction, error)
}

var _ Signer = (*Key)(nil)
