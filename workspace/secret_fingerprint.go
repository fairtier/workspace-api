package workspace

import "strings"

// Secret fingerprints in reads (workspace as code, step 3).
//
// A read never returns a secret, but a client that manages a resource as code
// has to see that a secret changed (a reconnect, a rotation, an edit through
// another client) or it cannot tell drift from no change. So every read shows
// a keyed fingerprint of each stored secret: equal fingerprints mean equal
// stored values within one workspace, and nothing more. It is keyed with the
// workspace's credential key (CREDENTIAL_ENCRYPTION_KEY), so someone holding
// a fingerprint cannot test a guessed low-entropy password against it;
// without the key there is no fingerprint (an empty one), never an unkeyed
// hash.
//
// It is a different value from the audit trail's fingerprint of what a
// request sent (Auditor.SecretFingerprint): a save stores what it was sent
// merged with what was stored, or a token it redeemed for a grant, so the
// two would not match anyway, and a separate domain keeps them from being
// compared by mistake.

// SecretFingerprints computes the read fingerprints. The zero value and a nil
// one produce none.
type SecretFingerprints struct {
	// FP is the workspace's fingerprinter; Keyed reports that it is keyed.
	FP    CredentialFingerprinter
	Keyed bool
}

// secretFingerprintLen is how much of the HMAC a read shows: 128 bits.
const secretFingerprintLen = 32

// Of is the fingerprint of a stored secret of a resource kind's field, ""
// when the value is empty or nothing is keyed.
func (f *SecretFingerprints) Of(kind, field string, value []byte) string {
	if f == nil || !f.Keyed || f.FP == nil || IsEmptySecret(value) {
		return ""
	}
	fp := f.FP.Fingerprint([]byte("resource-secret-v1"), []byte(kind), []byte(field), value)
	if len(fp) > secretFingerprintLen {
		fp = fp[:secretFingerprintLen]
	}
	return fp
}

// IsEmptySecret reports a value that stores nothing: empty, or an empty
// JSON object or null.
func IsEmptySecret(v []byte) bool {
	switch strings.TrimSpace(string(v)) {
	case "", "{}", "null":
		return true
	}
	return false
}
