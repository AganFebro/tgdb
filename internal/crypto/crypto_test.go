package crypto

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

func TestKeyRingEncryptDecryptRotateAndAAD(t *testing.T) {
	k1 := strings.Repeat("11", 32)
	k2 := strings.Repeat("22", 32)

	kr1, err := ParseKeyRing("k1:" + k1)
	if err != nil || !kr1.Enabled() || kr1.PrimaryKeyID() != "k1" {
		t.Fatalf("ParseKeyRing k1 failed: %v", err)
	}

	aad := []byte("users|1|v1|sv1|k1")
	pt := []byte(`{"email":"alice@tgdb.dev","balance_cents":15000}`)
	kid, ct, err := kr1.Encrypt("row", aad, pt)
	if err != nil || kid != "k1" || bytes.Equal(ct, pt) {
		t.Fatalf("Encrypt failed: err=%v kid=%s", err, kid)
	}

	// Rotate to k2 as primary while retaining k1 for decryption.
	kr2, err := ParseKeyRing("k2:" + k2 + ",k1:" + k1)
	if err != nil || kr2.PrimaryKeyID() != "k2" {
		t.Fatalf("ParseKeyRing k2,k1 failed: %v", err)
	}
	got, err := kr2.Decrypt("row", kid, aad, ct)
	if err != nil || !bytes.Equal(got, pt) {
		t.Fatalf("Decrypt with rotated ring failed: err=%v got=%q", err, got)
	}

	// Tampered AAD MUST fail authentication (prevents message swapping across tables/rows).
	if _, err := kr2.Decrypt("row", kid, []byte("orders|1|v1|sv1|k1"), ct); !errors.Is(err, ErrDecryptFailed) {
		t.Fatalf("expected ErrDecryptFailed on tampered AAD, got %v", err)
	}

	// Shard pad-then-encrypt round-trip.
	gz, err := GzipBytes(bytes.Repeat([]byte("hello-shard-"), 200))
	if err != nil {
		t.Fatal(err)
	}
	sKid, sCt, err := kr2.PadAndEncrypt("shard", []byte("users:1"), gz)
	if err != nil || sKid != "k2" {
		t.Fatalf("PadAndEncrypt failed: %v", err)
	}
	// Ciphertext length should be 16 salt + 12 nonce + 65536 padded + 16 GCM tag.
	if len(sCt) != 16+12+shardPadSize+16 {
		t.Fatalf("unexpected padded ciphertext length: %d", len(sCt))
	}
	unpadded, err := kr2.DecryptAndUnpad("shard", sKid, []byte("users:1"), sCt)
	if err != nil || !bytes.Equal(unpadded, gz) {
		t.Fatalf("DecryptAndUnpad failed: %v", err)
	}
}
