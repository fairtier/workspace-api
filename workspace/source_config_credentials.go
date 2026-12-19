package workspace

import (
	"encoding/json"
	"fmt"
	"strings"
)

// A source_config is rendered into the pipeline's git file in clear, so a
// credential must never be in it. rest_api has its own rule: a secret-named
// header or param takes a {"$secret"} reference (restapi_source.go). Every
// other source type takes no references at all, so a credential-named key
// anywhere in its config is refused: the value belongs in
// source_credentials. The rule is narrower than rest_api's "contains key":
// these configs use primary_key, merge_key and cursor_path legitimately.

// credentialNameParts are name parts that mark a credential on their own.
var credentialNameParts = map[string]bool{
	"password": true, "passwd": true, "pwd": true, "passphrase": true,
	"secret": true, "secrets": true, "token": true, "tokens": true,
	"credential": true, "credentials": true, "authorization": true,
	"auth": true, "oauth": true, "cookie": true, "cookies": true,
	"apikey": true, "dsn": true,
}

// credentialKeyQualifiers are the parts that make a following "key" part a
// credential (api_key, access_key_id, private_key, service_account_key),
// where primary_key or merge_key is not one.
var credentialKeyQualifiers = map[string]bool{
	"api": true, "access": true, "secret": true, "private": true, "client": true,
	"service": true, "account": true, "signing": true, "encryption": true,
	"master": true, "auth": true, "app": true, "ssh": true, "hmac": true,
}

// connectionParts follow "connection" in a name that holds a whole
// connection string, password included.
var connectionParts = map[string]bool{"string": true, "uri": true, "url": true}

// isCredentialConfigKey reports whether a config key's name marks a
// credential. Names are split into parts on every non-alphanumeric
// character and at lower-to-upper boundaries (clientSecret is client,
// secret).
func isCredentialConfigKey(name string) bool {
	parts := strings.FieldsFunc(camelToSnake(name), isNotLowerAlnum)
	for i := range parts {
		parts[i] = strings.TrimRight(parts[i], "0123456789") // password2
	}
	for i, p := range parts {
		if p == "connection" && i+1 < len(parts) && connectionParts[parts[i+1]] {
			return true
		}
		if credentialNameParts[p] {
			return true
		}
		if p == "key" && i > 0 && credentialKeyQualifiers[parts[i-1]] {
			return true
		}
	}
	return false
}

// findCredentialConfigKey returns the path of the first credential-named
// key in v, in sorted key order, or "".
func findCredentialConfigKey(v any, path string) string {
	switch t := v.(type) {
	case map[string]any:
		for _, k := range sortedKeys(t) {
			p := joinPath(path, k)
			if isCredentialConfigKey(k) {
				return p
			}
			if found := findCredentialConfigKey(t[k], p); found != "" {
				return found
			}
		}
	case []any:
		for i, e := range t {
			if found := findCredentialConfigKey(e, fmt.Sprintf("%s[%d]", path, i)); found != "" {
				return found
			}
		}
	}
	return ""
}

// checkNoCredentialKeys refuses a non-rest_api source_config holding a
// credential-named key. A config that is not JSON is left to the type's own
// validator, which reports it.
func checkNoCredentialKeys(sourceType string, raw json.RawMessage) error {
	var cfg any
	if json.Unmarshal(raw, &cfg) != nil {
		return nil
	}
	if field := findCredentialConfigKey(cfg, ""); field != "" {
		return &ErrInvalidSourceConfig{
			Field: field,
			Msg:   fmt.Sprintf("%s: %s looks like a credential: credentials go in source_credentials, never in source_config", sourceType, field),
		}
	}
	return nil
}

// cutCredentialKeys deletes every credential-named key from v, at any
// depth, and returns the paths it deleted.
func cutCredentialKeys(v any, path string) []string {
	var cut []string
	switch t := v.(type) {
	case map[string]any:
		for _, k := range sortedKeys(t) {
			p := joinPath(path, k)
			if isCredentialConfigKey(k) {
				delete(t, k)
				cut = append(cut, p)
				continue
			}
			cut = append(cut, cutCredentialKeys(t[k], p)...)
		}
	case []any:
		for i, e := range t {
			cut = append(cut, cutCredentialKeys(e, fmt.Sprintf("%s[%d]", path, i))...)
		}
	}
	return cut
}

func isNotLowerAlnum(r rune) bool {
	return (r < 'a' || r > 'z') && (r < '0' || r > '9')
}
