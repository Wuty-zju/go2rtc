package crypto

import (
	"crypto/rand"
	"encoding/hex"

	"golang.org/x/crypto/chacha20"
	"golang.org/x/crypto/curve25519"
	"golang.org/x/crypto/nacl/box"
	"golang.org/x/crypto/salsa20/salsa"
)

func GenerateKey() ([]byte, []byte, error) {
	public, private, err := box.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	return public[:], private[:], err
}

func CalcSharedKey(devicePublic, clientPrivate string) ([]byte, error) {
	publicKey, err := hex.DecodeString(devicePublic)
	if err != nil {
		return nil, err
	}
	privateKey, err := hex.DecodeString(clientPrivate)
	if err != nil {
		return nil, err
	}
	secret, err := curve25519.X25519(privateKey, publicKey)
	if err != nil {
		return nil, err
	}

	// Use the same HSalsa20 derivation as NaCl box.Precompute.
	var sharedKey [32]byte
	salsa.HSalsa20(&sharedKey, &[16]byte{}, (*[32]byte)(secret), &salsa.Sigma)
	return sharedKey[:], nil
}

func Encode(src, key32 []byte) ([]byte, error) {
	dst := make([]byte, len(src)+8)

	if _, err := rand.Read(dst[:8]); err != nil {
		return nil, err
	}

	nonce12 := make([]byte, 12)
	copy(nonce12[4:], dst[:8])

	c, err := chacha20.NewUnauthenticatedCipher(key32, nonce12)
	if err != nil {
		return nil, err
	}

	c.XORKeyStream(dst[8:], src)

	return dst, nil
}

func Decode(src, key32 []byte) ([]byte, error) {
	return DecodeNonce(src[8:], src[:8], key32)
}

func DecodeNonce(src, nonce8, key32 []byte) ([]byte, error) {
	nonce12 := make([]byte, 12)
	copy(nonce12[4:], nonce8)

	c, err := chacha20.NewUnauthenticatedCipher(key32, nonce12)
	if err != nil {
		return nil, err
	}

	dst := make([]byte, len(src))
	c.XORKeyStream(dst, src)

	return dst, nil
}
