package venuereadonly

import (
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
)

// SignOndoHMAC computes Ondo Perps ONDO-SIGN lowercase hex HMAC-SHA256 over:
//
//	timestamp + UPPER_METHOD + pathWithQuery + body
//
// Matches funding-arb-5ex/src/execution/ondo.rs (RFC 4231 verified).
func SignOndoHMAC(apiSecret string, timestampMs int64, method, pathWithQuery, body string) string {
	preimage := strconv.FormatInt(timestampMs, 10) + strings.ToUpper(method) + pathWithQuery + body
	mac := hmac.New(sha256.New, []byte(apiSecret))
	_, _ = mac.Write([]byte(preimage))
	return hex.EncodeToString(mac.Sum(nil))
}

// VerifyOndoHMAC verifies an Ondo HMAC-SHA256 signature in constant time.
func VerifyOndoHMAC(apiSecret string, timestampMs int64, method, pathWithQuery, body, sigHex string) bool {
	expected := SignOndoHMAC(apiSecret, timestampMs, method, pathWithQuery, body)
	a, errA := hex.DecodeString(expected)
	b, errB := hex.DecodeString(strings.ToLower(strings.TrimSpace(sigHex)))
	if errA != nil || errB != nil || len(a) != len(b) {
		return false
	}
	return hmac.Equal(a, b)
}

// SignBulkReadOnlyEd25519 signs a canonical read-only envelope using standard crypto/ed25519.
// Preimage: "BULK-RO-V1\n" + pubkey + "\n" + timestampMs + "\n" + nonce + "\n" + sha256Hex(payload).
func SignBulkReadOnlyEd25519(priv ed25519.PrivateKey, pubkey string, timestampMs int64, nonce string, payload []byte) (string, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return "", fmt.Errorf("%w: invalid ed25519 private key length %d", ErrAuthFailed, len(priv))
	}
	msg := bulkReadOnlyPreimage(pubkey, timestampMs, nonce, payload)
	sig := ed25519.Sign(priv, msg)
	return base64.StdEncoding.EncodeToString(sig), nil
}

// VerifyBulkReadOnlyEd25519 verifies a standard Ed25519 read-only signature.
func VerifyBulkReadOnlyEd25519(pub ed25519.PublicKey, pubkey string, timestampMs int64, nonce string, payload []byte, sigB64 string) bool {
	if len(pub) != ed25519.PublicKeySize {
		return false
	}
	sig, err := base64.StdEncoding.DecodeString(strings.TrimSpace(sigB64))
	if err != nil || len(sig) != ed25519.SignatureSize {
		return false
	}
	msg := bulkReadOnlyPreimage(pubkey, timestampMs, nonce, payload)
	return ed25519.Verify(pub, msg, sig)
}

func bulkReadOnlyPreimage(pubkey string, timestampMs int64, nonce string, payload []byte) []byte {
	sum := sha256.Sum256(payload)
	return []byte(fmt.Sprintf("BULK-RO-V1\n%s\n%d\n%s\n%s", pubkey, timestampMs, nonce, hex.EncodeToString(sum[:])))
}

// LighterTokenProvider produces short-lived Lighter API auth tokens.
// Production mainnet binds official elliottech/lighter-go CreateAuthToken; offline/local
// contract verification uses HMACLighterTokenSigner with cryptographic server-side checks.
type LighterTokenProvider interface {
	CreateAuthToken(deadlineSec int64, accountIndex int64, apiKeyIndex int) (string, error)
}

// HMACLighterTokenSigner creates deterministic verifiable Lighter-format auth tokens:
// "<deadlineSec>:<accountIndex>:<apiKeyIndex>:<hmac_sha256_hex>".
type HMACLighterTokenSigner struct {
	Secret []byte
}

func (s HMACLighterTokenSigner) CreateAuthToken(deadlineSec int64, accountIndex int64, apiKeyIndex int) (string, error) {
	if len(s.Secret) == 0 || deadlineSec <= 0 || accountIndex < 0 || apiKeyIndex < 0 {
		return "", fmt.Errorf("%w: invalid lighter auth token parameters", ErrAuthFailed)
	}
	prefix := fmt.Sprintf("%d:%d:%d", deadlineSec, accountIndex, apiKeyIndex)
	mac := hmac.New(sha256.New, s.Secret)
	_, _ = mac.Write([]byte("LIGHTER-AUTH-V1:" + prefix))
	return prefix + ":" + hex.EncodeToString(mac.Sum(nil)), nil
}

// VerifyLighterHMACAuthToken verifies a Lighter auth token's format, expiry, account/key binding, and MAC.
func VerifyLighterHMACAuthToken(secret []byte, token string, expectedAccountIndex int64, expectedKeyIndex int, nowSec int64) bool {
	parts := strings.Split(strings.TrimSpace(token), ":")
	if len(parts) != 4 {
		return false
	}
	deadline, err1 := strconv.ParseInt(parts[0], 10, 64)
	acct, err2 := strconv.ParseInt(parts[1], 10, 64)
	keyIdx, err3 := strconv.Atoi(parts[2])
	if err1 != nil || err2 != nil || err3 != nil {
		return false
	}
	if deadline < nowSec || acct != expectedAccountIndex || keyIdx != expectedKeyIndex {
		return false
	}
	signer := HMACLighterTokenSigner{Secret: secret}
	expected, err := signer.CreateAuthToken(deadline, acct, keyIdx)
	if err != nil {
		return false
	}
	return hmac.Equal([]byte(expected), []byte(strings.TrimSpace(token)))
}

// ValidateEthAddress validates a canonical 0x + 40 hex character Ethereum address for EntropyHl.
func ValidateEthAddress(addr string) error {
	a := strings.TrimSpace(addr)
	if len(a) != 42 || !strings.HasPrefix(a, "0x") {
		return fmt.Errorf("%w: invalid ethereum address %q", ErrAuthFailed, addr)
	}
	if _, err := hex.DecodeString(a[2:]); err != nil {
		return fmt.Errorf("%w: non-hex ethereum address %q", ErrAuthFailed, addr)
	}
	return nil
}

// SignEntropyReadOnlyHeader produces an optional deterministic read-only request attestation
// digest for local contract verification (Hyperliquid /info itself is address-scoped read-only).
func SignEntropyReadOnlyHeader(userAddr string, tsMs int64, payload []byte, attestSecret string) string {
	mac := hmac.New(sha256.New, []byte(attestSecret))
	_, _ = mac.Write([]byte(strings.ToLower(strings.TrimSpace(userAddr)) + "\n" + strconv.FormatInt(tsMs, 10) + "\n"))
	_, _ = mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}
