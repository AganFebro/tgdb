package crypto

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

func FuzzKeyRingDecrypt(f *testing.F) {
	k1 := strings.Repeat("11", 32)
	k2 := strings.Repeat("22", 32)
	kr, err := ParseKeyRing("k2:" + k2 + ",k1:" + k1)
	if err != nil {
		f.Fatalf("ParseKeyRing failed: %v", err)
	}

	_, validCT, err := kr.Encrypt("row", []byte("aad"), []byte("secret payload"))
	if err != nil {
		f.Fatalf("Encrypt failed: %v", err)
	}
	_, validPaddedCT, err := kr.PadAndEncrypt("shard", []byte("shard-aad"), []byte("compressed-bytes"))
	if err != nil {
		f.Fatalf("PadAndEncrypt failed: %v", err)
	}

	f.Add("row", "k2", []byte("aad"), validCT)
	f.Add("shard", "k2", []byte("shard-aad"), validPaddedCT)
	f.Add("row", "k1", []byte("aad"), validCT)
	f.Add("row", "unknown", []byte("aad"), validCT)
	f.Add("row", "k2", []byte("wrong-aad"), validCT)
	f.Add("row", "k2", []byte("aad"), []byte{})
	f.Add("row", "k2", []byte("aad"), []byte("short"))
	f.Add("row", "k2", []byte("aad"), make([]byte, saltSize+gcmNonceSize+15))
	f.Add("row", "k2", []byte("aad"), make([]byte, saltSize+gcmNonceSize+16))
	f.Add("", "", []byte(nil), []byte{0x1f, 0x8b, 0x08, 0x00})

	var nilKR *KeyRing

	f.Fuzz(func(t *testing.T, domain, kid string, aad, ct []byte) {
		// Arbitrary inputs to Decrypt, DecryptAndUnpad, nil KeyRing, ParseKeyRing, GunzipBytes must never panic.
		_, _ = kr.Decrypt(domain, kid, aad, ct)
		_, _ = kr.DecryptAndUnpad(domain, kid, aad, ct)

		if _, err := nilKR.Decrypt(domain, kid, aad, ct); !errors.Is(err, ErrUnknownKeyID) {
			t.Fatalf("nil KeyRing.Decrypt expected ErrUnknownKeyID, got %v", err)
		}

		_, _ = ParseKeyRing(domain)
		_, _ = GunzipBytes(ct, 1024*1024)

		// Round-trip integrity & tamper resistance on fuzzed plaintext/domain/aad.
		encKid, sealed, err := kr.Encrypt(domain, aad, ct)
		if err != nil {
			t.Fatalf("Encrypt failed: %v", err)
		}
		pt, err := kr.Decrypt(domain, encKid, aad, sealed)
		if err != nil {
			t.Fatalf("Decrypt valid ciphertext failed: %v", err)
		}
		if !bytes.Equal(pt, ct) {
			t.Fatalf("round-trip mismatch")
		}

		// Tampered ciphertext bit must fail authentication.
		tampered := append([]byte(nil), sealed...)
		tampered[len(tampered)-1] ^= 0x01
		if _, err := kr.Decrypt(domain, encKid, aad, tampered); !errors.Is(err, ErrDecryptFailed) {
			t.Fatalf("expected ErrDecryptFailed on tampered tag, got %v", err)
		}

		// Tampered AAD must fail authentication.
		badAAD := append(append([]byte(nil), aad...), 'X')
		if _, err := kr.Decrypt(domain, encKid, badAAD, sealed); !errors.Is(err, ErrDecryptFailed) {
			t.Fatalf("expected ErrDecryptFailed on tampered AAD, got %v", err)
		}

		// Wrong kid must fail cleanly.
		if _, err := kr.Decrypt(domain, "nonexistent-kid", aad, sealed); !errors.Is(err, ErrUnknownKeyID) {
			t.Fatalf("expected ErrUnknownKeyID on wrong kid, got %v", err)
		}
	})
}
