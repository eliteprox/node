package eth

import (
	"context"
	"errors"
	"math/big"
	"net/url"
	"time"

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
	// Ready reports whether the account can currently sign.
	Ready(ctx context.Context) error
}

var _ Signer = (*Key)(nil)

// SignerConfig selects where an account's key is held: in a local keystore, or
// behind ExternalSigner when it is set.
type SignerConfig struct {
	Account               *ethcommon.Address
	KeystoreDir           string
	KeystoreFile          string
	KeystorePassword      *string
	KeystorePasswordFile  string
	ExternalSigner        *url.URL
	ExternalSignerTimeout time.Duration
}

// Validate rejects ambiguous key sources. Keystore credentials are checked when
// the keystore is opened, because reads do not need them.
func (c SignerConfig) Validate() error {
	if c.ExternalSigner == nil {
		return nil
	}
	if err := ValidateExternalSignerURL(c.ExternalSigner); err != nil {
		return err
	}
	if c.Account == nil || *c.Account == (ethcommon.Address{}) {
		return errors.New("--external-signer requires --account")
	}
	if c.KeystoreFile != "" || c.KeystorePassword != nil || c.KeystorePasswordFile != "" {
		return errors.New("--external-signer cannot be combined with keystore settings")
	}
	if c.ExternalSignerTimeout <= 0 {
		return errors.New("--external-signer-timeout must be positive")
	}
	return nil
}

// OpenSigner opens the configured account.
func OpenSigner(ctx context.Context, c SignerConfig) (Signer, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if c.ExternalSigner != nil {
		signer, err := OpenExternalSigner(ctx, c.ExternalSigner, *c.Account, c.ExternalSignerTimeout)
		if err != nil {
			return nil, err
		}
		return signer, nil
	}
	key, err := OpenAccount(c.KeystoreDir, c.KeystoreFile, c.KeystorePassword, c.KeystorePasswordFile, c.Account)
	if err != nil {
		return nil, err
	}
	return key, nil
}
