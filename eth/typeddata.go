package eth

import (
	"errors"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/signer/core/apitypes"
)

// TypedDataHash returns the EIP-712 signing digest, rejecting data whose types
// are incomplete or ambiguous.
func TypedDataHash(value apitypes.TypedData) ([]byte, error) {
	if value.PrimaryType == "" {
		return nil, errors.New("primaryType is required")
	}
	if _, ok := value.Types[value.PrimaryType]; !ok {
		return nil, errors.New("primaryType is undefined")
	}
	if _, ok := value.Types["EIP712Domain"]; !ok {
		return nil, errors.New("EIP712Domain type is required")
	}
	for _, fields := range value.Types {
		seen := map[string]bool{}
		for _, field := range fields {
			if seen[field.Name] {
				return nil, errors.New("duplicate typed-data field")
			}
			seen[field.Name] = true
		}
	}
	domain := value.Domain.Map()
	// Geth requires a nonempty domain in its validator. EIP-712 also permits
	// EIP712Domain(); keep the actual encoded domain empty in that case.
	if len(domain) == 0 && len(value.Types["EIP712Domain"]) == 0 {
		value.Domain.Name = "validation"
	}
	separator, err := value.HashStruct("EIP712Domain", domain)
	if err != nil {
		return nil, err
	}
	message, err := value.HashStruct(value.PrimaryType, value.Message)
	if err != nil {
		return nil, err
	}
	return crypto.Keccak256([]byte{0x19, 0x01}, separator, message), nil
}
