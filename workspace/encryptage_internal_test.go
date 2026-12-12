package workspace

import (
	"bufio"
	"bytes"
	"io"
	"strings"
	"testing"

	"filippo.io/age"
	"filippo.io/age/armor"
)

// The credential files encryptAge writes are read by dlt-worker with an
// X25519-only identity, and files already committed to workspace repos must
// keep decrypting across age upgrades. These tests pin both.

// legacyFixtureIdentity and legacyFixtureCiphertext were produced by age
// v1.3.2 (the version before the post-quantum deprecations). The key is a
// throwaway made for this test and protects nothing but the fixture.
const (
	legacyFixtureIdentity = "AGE-SECRET-KEY-1TYSXUMWJKJDP7HQW20ZPL4J7RH2KJ863P26MP0AZDA3LDU2Q6S0S90FP00"
	legacyFixturePlain    = `{"password":"fixture-not-a-secret"}`
)

const legacyFixtureCiphertext = `-----BEGIN AGE ENCRYPTED FILE-----
YWdlLWVuY3J5cHRpb24ub3JnL3YxCi0+IFgyNTUxOSBLYmJEdy83Q1pMZW5EaTIy
UTFhYnRGZldMYmg2dnE4ZFBFTkpVN2lxRWtRClRBWXFrajRzamtHKzdPZFVXbHV1
NW5ZRWc4ZWJieVF0NjFucGZWb0FmSmsKLS0tIExZMmpTcjNjazlNYnlLRUJLTTBx
citBL3h6aUJpWG1HTnhhSGRVZzFQc1UKYT0838fManmnGagFMJ9EQx+CdTb4nS9y
p1+AENZv2vMpfaoUb/DhHdsIG1+5zN4gFw6Qvubkzo2pKW/uHiZfJq/sSw==
-----END AGE ENCRYPTED FILE-----
`

func decryptArmoredString(t *testing.T, id age.Identity, content string) string {
	t.Helper()
	r, err := age.Decrypt(armor.NewReader(strings.NewReader(content)), id)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read decrypted: %v", err)
	}
	return string(b)
}

func TestEncryptAge_DecryptsFileFromEarlierAge(t *testing.T) {
	id, err := age.ParseX25519Identity(legacyFixtureIdentity)
	if err != nil {
		t.Fatal(err)
	}
	if got := decryptArmoredString(t, id, legacyFixtureCiphertext); got != legacyFixturePlain {
		t.Fatalf("plaintext = %q, want %q", got, legacyFixturePlain)
	}
}

func TestEncryptAge_X25519StanzaOnly(t *testing.T) {
	id, err := age.ParseX25519Identity(legacyFixtureIdentity)
	if err != nil {
		t.Fatal(err)
	}
	armored, err := encryptAge(id.Recipient().String(), []byte(legacyFixturePlain))
	if err != nil {
		t.Fatal(err)
	}

	// The header must carry exactly one X25519 stanza: the type the worker's
	// identity can unwrap. A hybrid (mlkem768x25519) or extra stanza here
	// would make every newly rendered file unreadable on the box.
	raw, err := io.ReadAll(armor.NewReader(strings.NewReader(armored)))
	if err != nil {
		t.Fatal(err)
	}
	hdr := bufio.NewScanner(bytes.NewReader(raw))
	if !hdr.Scan() || hdr.Text() != "age-encryption.org/v1" {
		t.Fatalf("version line = %q", hdr.Text())
	}
	var stanzas []string
	for hdr.Scan() && !strings.HasPrefix(hdr.Text(), "---") {
		if strings.HasPrefix(hdr.Text(), "-> ") {
			stanzas = append(stanzas, strings.Fields(hdr.Text())[1])
		}
	}
	if len(stanzas) != 1 || stanzas[0] != "X25519" {
		t.Fatalf("stanzas = %v, want [X25519]", stanzas)
	}

	if got := decryptArmoredString(t, id, armored); got != legacyFixturePlain {
		t.Fatalf("round trip = %q, want %q", got, legacyFixturePlain)
	}
}
