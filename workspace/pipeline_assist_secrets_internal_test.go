package workspace

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/fairtier/workspace-api/workspace/restapischema"
)

func TestPastedCredentials(t *testing.T) {
	cases := []struct {
		prompt string
		want   []string
	}{
		{"use token abc123xyz789 for auth", []string{"abc123xyz789"}},
		{"API key: plainLowercaseKey", []string{"plainLowercaseKey"}},
		{"orders?sort_key=updated_at incrementally, author=Jane2", nil},
		{"the next page token: next_page_token", nil},
		{"fetch https://api.example.com/v1/?api_token=Ab12Cd34Ef56Gh78", []string{"Ab12Cd34Ef56Gh78"}},
		{"fetch https://api.example.com/v1/?x-api-key=Zz98Yy76Xx54", []string{"Zz98Yy76Xx54"}},
		{"password: correcthorse", []string{"correcthorse"}},
		{"Auth token: Bearer abc123xyz", []string{"abc123xyz"}},
		{"apiToken: Ab12Cd34Ef", []string{"Ab12Cd34Ef"}},
		{"set myClientSecret=Zx9Yw8Vu7T please", []string{"Zx9Yw8Vu7T"}},
		{"fetch https://api.example.com/v1/?apiToken=Ab12Cd34Ef56", []string{"Ab12Cd34Ef56"}},
		{"api key: example, base https://api.example.com", nil},
		{"api key: Example", nil},
		{"token: Optional", nil},
		{"fetch https://api.example.com/?accessKeyId=Ab12Cd34", []string{"Ab12Cd34"}},
		{"weather?appid=9f8e7d6c5b4a3f2e1d0c&units=metric", []string{"9f8e7d6c5b4a3f2e1d0c"}},
		{"Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0In0.c2lnbmF0dXJlMTIz", []string{"eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0In0.c2lnbmF0dXJlMTIz"}},
		{"here: ghp_abcdefghijklmnopqrstuvwxyz0123", []string{"ghp_abcdefghijklmnopqrstuvwxyz0123"}},
		{"fetch https://bob:s3cretpass@api.example.com/x", []string{"s3cretpass"}},
		{"fetch https://api.example.com/x?api_key=q1w2e3r4t5&page=2", []string{"q1w2e3r4t5"}},
		{"the password authentication uses a bearer token", nil},
		{"primary key is customer_id, page size 100", nil},
		{"token is short", nil},
	}
	for _, c := range cases {
		got := pastedCredentials(c.prompt)
		if !slices.Equal(got, c.want) && (len(got) != 0 || len(c.want) != 0) {
			t.Errorf("pastedCredentials(%q) = %q, want %q", c.prompt, got, c.want)
		}
	}
}

func TestSecretNameFor(t *testing.T) {
	for in, want := range map[string]string{
		"X-API-Key": "x_api_key", "token": "token", "1key": "_1key", "--": "secret",
	} {
		if got := secretNameFor(in); got != want {
			t.Errorf("secretNameFor(%q) = %q, want %q", in, got, want)
		}
	}
}

// The drafter rewrites exactly the header and param names the save forces
// to references: the vendored schema's rule, character for character.
func TestSensitiveNameMatchesSchema(t *testing.T) {
	var schema struct {
		Defs map[string]struct {
			PatternProperties map[string]json.RawMessage `json:"patternProperties"`
		} `json:"$defs"`
	}
	if err := json.Unmarshal(restapischema.JSON, &schema); err != nil {
		t.Fatal(err)
	}
	for _, def := range []string{"Headers", "Params"} {
		pp := schema.Defs[def].PatternProperties
		if len(pp) != 1 {
			t.Fatalf("%s has %d patternProperties, want 1", def, len(pp))
		}
		for pattern := range pp {
			if pattern != sensitiveNameRE.String() {
				t.Errorf("%s pattern %q differs from sensitiveNameRE %q", def, pattern, sensitiveNameRE.String())
			}
		}
	}
	for _, n := range []string{"Authorization", "Cookie", "COOKIE", "Proxy-Authorization", "X-Auth", "x_auth_token", "authKey", "AuthToken", "auth", "AUTH", "x.auth", "myAuth", "X-API-Key", "access_token", "client_secret", "password", "AUth-x", "x_AUTH", "authorAuth"} {
		if !sensitiveNameRE.MatchString(n) {
			t.Errorf("%q should be sensitive", n)
		}
	}
	for _, n := range []string{"author", "Author", "authority", "oauth_callback", "OAuth", "XAuth", "auth2", "authors_page", "Accept", "page", "Set-Cookie-Policy", "aUth", "auTH", "AuTh", "AUTHToday"} {
		if sensitiveNameRE.MatchString(n) {
			t.Errorf("%q should not be sensitive", n)
		}
	}
}
