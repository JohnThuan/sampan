// Package secret encrypts values before they're stored, so the database, the
// Raft log and snapshots never hold them in the clear.
package secret

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
)

// Box encrypts with one key, which every control plane needs to have.
type Box struct {
	aead cipher.AEAD
}

// NewBox takes a 32 byte key, written as 64 hex digits.
func NewBox(key string) (*Box, error) {
	raw, err := hex.DecodeString(key)
	if err != nil || len(raw) != 32 {
		return nil, errors.New("the key has to be 64 hex digits, try: openssl rand -hex 32")
	}
	block, err := aes.NewCipher(raw)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	return &Box{aead}, err
}

// Seal encrypts a value. The name is mixed in, so a value copied to another
// name in the database won't open.
func (b *Box) Seal(name, value string) (string, error) {
	nonce := make([]byte, b.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(b.aead.Seal(nonce, nonce, []byte(value), []byte(name))), nil
}

func (b *Box) Open(name, sealed string) (string, error) {
	raw, err := base64.StdEncoding.DecodeString(sealed)
	if err != nil || len(raw) < b.aead.NonceSize() {
		return "", fmt.Errorf("secret %s is damaged", name)
	}
	n := b.aead.NonceSize()
	value, err := b.aead.Open(nil, raw[:n], raw[n:], []byte(name))
	if err != nil {
		return "", fmt.Errorf("can't open secret %s, is SAMPAN_KEY the same everywhere?", name)
	}
	return string(value), nil
}
