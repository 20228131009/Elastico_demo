// Copyright 2015 Jeffrey Wilcke, Felix Lange, Gustav Simonsson. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

//go:build !cgo
// +build !cgo

// Package secp256k1 wraps the bitcoin secp256k1 C library.
package secp256k1

import (
	"errors"
	"math/big"
)

var (
	ErrInvalidMsgLen       = errors.New("invalid message length, need 32 bytes")
	ErrInvalidSignatureLen = errors.New("invalid signature length")
	ErrInvalidRecoveryID   = errors.New("invalid signature recovery id")
	ErrInvalidKey          = errors.New("invalid private key")
	ErrInvalidPubkey       = errors.New("invalid public key")
	ErrSignFailed          = errors.New("signing failed")
	ErrRecoverFailed       = errors.New("recovery failed")
)

// Sign creates a recoverable ECDSA signature.
// This is a stub implementation for non-cgo builds.
func Sign(msg []byte, seckey []byte) ([]byte, error) {
	panic("secp256k1.Sign is not available when built without cgo")
}

// RecoverPubkey returns the public key of the signer.
// This is a stub implementation for non-cgo builds.
func RecoverPubkey(msg []byte, sig []byte) ([]byte, error) {
	panic("secp256k1.RecoverPubkey is not available when built without cgo")
}

// VerifySignature checks that the given pubkey created signature over message.
// This is a stub implementation for non-cgo builds.
func VerifySignature(pubkey, msg, signature []byte) bool {
	panic("secp256k1.VerifySignature is not available when built without cgo")
}

// DecompressPubkey parses a public key in the 33-byte compressed format.
// This is a stub implementation for non-cgo builds.
func DecompressPubkey(pubkey []byte) (x, y *big.Int) {
	panic("secp256k1.DecompressPubkey is not available when built without cgo")
}

// CompressPubkey encodes a public key to 33-byte compressed format.
// This is a stub implementation for non-cgo builds.
func CompressPubkey(x, y *big.Int) []byte {
	panic("secp256k1.CompressPubkey is not available when built without cgo")
}
