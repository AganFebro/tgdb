package crypto

import (
	"bytes"
	"compress/gzip"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
)

const (
	saltSize     = 16
	gcmNonceSize = 12
	shardPadSize = 64 * 1024 // 64 KiB padding mitigates CRIME/BREACH length oracles on compressed shards
)

var (
	ErrUnknownKeyID    = errors.New("crypto: unknown encryption key id")
	ErrDecryptFailed   = errors.New("crypto: decryption or authentication failed")
	ErrInvalidKeySpec  = errors.New("crypto: invalid key spec (expected kid:hexkey)")
)

// KeyRing holds an ordered set of 256-bit master keys for envelope encryption & key rotation.
// The first key in the ring is always used for encrypting new records; all keys are accepted
// for decryption via the record's kid (key ID).
type KeyRing struct {
	primaryID string
	keys      map[string][]byte
}

// ParseKeyRing parses a comma-separated key ring string: "k2:<64-hex-chars>,k1:<64-hex-chars>".
// Returns (nil, nil) when spec is empty (encryption disabled).
func ParseKeyRing(spec string) (*KeyRing, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, nil
	}
	kr := &KeyRing{keys: make(map[string][]byte)}
	parts := strings.Split(spec, ",")
	for _, raw := range parts {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			continue
		}
		colon := strings.IndexByte(entry, ':')
		if colon <= 0 || colon >= len(entry)-1 {
			return nil, fmt.Errorf("%w: %q", ErrInvalidKeySpec, entry)
		}
		kid := strings.TrimSpace(entry[:colon])
		hexKey := strings.TrimSpace(entry[colon+1:])
		keyBytes, err := hex.DecodeString(hexKey)
		if err != nil || len(keyBytes) != 32 {
			return nil, fmt.Errorf("%w: key %q must be 32 bytes (64 hex chars)", ErrInvalidKeySpec, kid)
		}
		if _, dup := kr.keys[kid]; dup {
			return nil, fmt.Errorf("%w: duplicate key id %q", ErrInvalidKeySpec, kid)
		}
		if kr.primaryID == "" {
			kr.primaryID = kid
		}
		kr.keys[kid] = keyBytes
	}
	if kr.primaryID == "" {
		return nil, nil
	}
	return kr, nil
}

// Enabled reports whether encryption is active.
func (kr *KeyRing) Enabled() bool { return kr != nil && kr.primaryID != "" }

// PrimaryKeyID returns the active encryption key ID (or "" if disabled).
func (kr *KeyRing) PrimaryKeyID() string {
	if kr == nil {
		return ""
	}
	return kr.primaryID
}

// deriveDEK derives a unique one-time 256-bit AES-GCM key from (masterKey, 16-byte random salt, domain).
// Because every record gets a fresh 128-bit random salt, GCM nonce reuse cannot occur even under brief split-brain.
func deriveDEK(masterKey, salt []byte, domain string) ([]byte, error) {
	return hkdf.Key(sha256.New, masterKey, salt, "tgdb-v1:"+domain, 32)
}

// Encrypt encrypts plaintext under the primary key with per-record HKDF salt and AAD binding.
// Output wire format: [16-byte salt][12-byte nonce][AES-256-GCM ciphertext + 16-byte tag].
func (kr *KeyRing) Encrypt(domain string, aad, plaintext []byte) (string, []byte, error) {
	if !kr.Enabled() {
		return "", plaintext, nil
	}
	master := kr.keys[kr.primaryID]
	salt := make([]byte, saltSize)
	if _, err := rand.Read(salt); err != nil {
		return "", nil, err
	}
	dek, err := deriveDEK(master, salt, domain)
	if err != nil {
		return "", nil, err
	}
	block, err := aes.NewCipher(dek)
	if err != nil {
		return "", nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", nil, err
	}
	nonce := make([]byte, gcmNonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return "", nil, err
	}

	out := make([]byte, saltSize+gcmNonceSize, saltSize+gcmNonceSize+len(plaintext)+gcm.Overhead())
	copy(out[:saltSize], salt)
	copy(out[saltSize:saltSize+gcmNonceSize], nonce)
	out = gcm.Seal(out, nonce, plaintext, aad)
	return kr.primaryID, out, nil
}

// Decrypt authenticates and decrypts ciphertext produced by Encrypt using the specified kid and AAD.
func (kr *KeyRing) Decrypt(domain, kid string, aad, ciphertext []byte) ([]byte, error) {
	if !kr.Enabled() {
		return nil, fmt.Errorf("%w: encryption key ring not configured for kid %q", ErrUnknownKeyID, kid)
	}
	master, ok := kr.keys[kid]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownKeyID, kid)
	}
	if len(ciphertext) < saltSize+gcmNonceSize+16 {
		return nil, ErrDecryptFailed
	}
	salt := ciphertext[:saltSize]
	nonce := ciphertext[saltSize : saltSize+gcmNonceSize]
	ct := ciphertext[saltSize+gcmNonceSize:]

	dek, err := deriveDEK(master, salt, domain)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(dek)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	pt, err := gcm.Open(nil, nonce, ct, aad)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecryptFailed, err)
	}
	return pt, nil
}

// PadAndEncrypt pads compressed shard bytes to a 64 KiB boundary (with 4-byte length prefix)
// before encrypting with HKDF + AES-256-GCM to mitigate CRIME/BREACH length side-channels.
func (kr *KeyRing) PadAndEncrypt(domain string, aad, compressed []byte) (string, []byte, error) {
	rawLen := 4 + len(compressed)
	paddedLen := ((rawLen + shardPadSize - 1) / shardPadSize) * shardPadSize
	buf := make([]byte, paddedLen)
	binary.BigEndian.PutUint32(buf[:4], uint32(len(compressed)))
	copy(buf[4:], compressed)
	return kr.Encrypt(domain, aad, buf)
}

// DecryptAndUnpad decrypts and strips 64 KiB padding produced by PadAndEncrypt.
func (kr *KeyRing) DecryptAndUnpad(domain, kid string, aad, ciphertext []byte) ([]byte, error) {
	padded, err := kr.Decrypt(domain, kid, aad, ciphertext)
	if err != nil {
		return nil, err
	}
	if len(padded) < 4 {
		return nil, ErrDecryptFailed
	}
	n := int(binary.BigEndian.Uint32(padded[:4]))
	if n < 0 || 4+n > len(padded) {
		return nil, ErrDecryptFailed
	}
	return padded[4 : 4+n], nil
}

// GzipBytes compresses data with standard gzip.
func GzipBytes(data []byte) ([]byte, error) {
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(data); err != nil {
		return nil, err
	}
	if err := gw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// GunzipBytes decompresses gzip data up to maxBytes (0 = unlimited).
func GunzipBytes(data []byte, maxBytes int64) ([]byte, error) {
	gr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer gr.Close()
	var r io.Reader = gr
	if maxBytes > 0 {
		r = io.LimitReader(gr, maxBytes)
	}
	return io.ReadAll(r)
}
