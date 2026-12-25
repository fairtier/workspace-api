package workspace

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"
)

// rest_api credentials (docs/pipeline-sources.md, "Credentials"):
//
//	{"secrets": {"api_key": "s3cr3t"}, "origins": ["https://api.example.com"]}
//
// secrets maps the names the config references as {"$secret": "<name>"} to
// their values. origins is written by this service alone, at save time: the
// origins the secrets were entered for. The worker refuses to send a secret
// to an origin outside that list, which is what stops an edit of base_url —
// by a person, an agent or a commit to the repo — from carrying stored
// secrets to another host.

// restAPISecretNameRE is the name a secret reference may use.
var restAPISecretNameRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)

// restAPIOldCredentialKeys are the top-level keys of the credentials format
// before secrets references.
var restAPIOldCredentialKeys = []string{"api_key", "auth", "headers"}

const restAPIOldCredentialsMessage = `rest_api: credentials must be {"secrets": {"<name>": "<value>"}}`

type restAPICredentials struct {
	Secrets map[string]string `json:"secrets"`
	Origins []string          `json:"origins,omitempty"`
}

// validateRestAPICredentialsShape checks a credentials document's shape.
// storedForm accepts origins, which only this service writes; a request
// carrying them is refused.
func validateRestAPICredentialsShape(raw json.RawMessage, storedForm bool) error {
	_, err := parseRestAPICredentials(raw, storedForm)
	return err
}

func parseRestAPICredentials(raw json.RawMessage, storedForm bool) (restAPICredentials, error) {
	var out restAPICredentials
	if isEmptyJSON(raw) {
		return out, nil
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(raw, &top); err != nil {
		return out, &ErrInvalidSourceCredentials{Field: "source_credentials", Msg: "rest_api: sourceCredentials must be a JSON object"}
	}
	if err := checkRestAPICredentialKeys(top, storedForm); err != nil {
		return out, err
	}
	secrets, err := parseRestAPISecrets(top["secrets"])
	if err != nil {
		return out, err
	}
	out.Secrets = secrets
	if storedForm && top["origins"] != nil {
		if err := json.Unmarshal(top["origins"], &out.Origins); err != nil {
			return out, &ErrInvalidSourceCredentials{Field: "origins", Msg: "rest_api: origins must be a list of strings"}
		}
	}
	return out, nil
}

func checkRestAPICredentialKeys(top map[string]json.RawMessage, storedForm bool) error {
	for _, k := range restAPIOldCredentialKeys {
		if _, ok := top[k]; ok {
			return &ErrInvalidSourceCredentials{Field: k, Msg: restAPIOldCredentialsMessage}
		}
	}
	for _, k := range sortedKeys(top) {
		switch {
		case k == "secrets":
		case k == "origins" && storedForm:
		case k == "origins":
			return &ErrInvalidSourceCredentials{Field: "origins", Msg: "rest_api: origins are recorded by the server from the config's base_url; send only secrets"}
		default:
			return &ErrInvalidSourceCredentials{Field: k, Msg: restAPIOldCredentialsMessage}
		}
	}
	return nil
}

func parseRestAPISecrets(raw json.RawMessage) (map[string]string, error) {
	if len(raw) == 0 || string(bytes.TrimSpace(raw)) == "null" {
		return nil, nil
	}
	var values map[string]json.RawMessage
	if err := json.Unmarshal(raw, &values); err != nil {
		return nil, &ErrInvalidSourceCredentials{Field: "secrets", Msg: "rest_api: secrets must be an object of name to value"}
	}
	out := make(map[string]string, len(values))
	for _, name := range sortedKeys(values) {
		value, err := parseRestAPISecretValue(name, values[name])
		if err != nil {
			return nil, err
		}
		out[name] = value
	}
	return out, nil
}

func parseRestAPISecretValue(name string, raw json.RawMessage) (string, error) {
	field := "secrets." + name
	if !restAPISecretNameRE.MatchString(name) {
		return "", &ErrInvalidSourceCredentials{Field: field, Msg: fmt.Sprintf("rest_api: secret name %q must start with a letter or _ and use only letters, digits and _ (at most 64)", name)}
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		return "", &ErrInvalidSourceCredentials{Field: field, Msg: fmt.Sprintf("rest_api: secret %s: connection-backed secrets are not supported yet", name)}
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", &ErrInvalidSourceCredentials{Field: field, Msg: fmt.Sprintf("rest_api: secret %s must be a string", name)}
	}
	if value == "" {
		return "", &ErrInvalidSourceCredentials{Field: field, Msg: fmt.Sprintf("rest_api: secret %s is empty", name)}
	}
	return value, nil
}

// credentialRequest is everything a save, a test or a repo pass knows about
// a pipeline's credentials. Every path that stores or probes a source's
// credentials goes through resolveSourceCredentials with one of these, so a
// rest_api secret is merged, pruned and bound to its origins the same way
// whether it came from the Console, an agent, a connection test or the repo.
type credentialRequest struct {
	sourceType string
	config     json.RawMessage
	// entered is what the request carries: for rest_api only the secrets the
	// person typed; empty means "keep what is stored".
	entered json.RawMessage
	// stored is the pipeline's credentials, nil for a new one.
	stored json.RawMessage
	// existing marks a request about a pipeline that already exists.
	existing bool
	// storedUnknown marks stored credentials this process cannot read: an
	// externally managed .age file, or a pipeline imported from the repo.
	storedUnknown bool
	// checkKept validates credentials kept from stored too (a connection
	// test), not only entered ones.
	checkKept bool
	// from is the pipeline the stored credentials belong to, as stored, when
	// there is one: kept credentials of a type other than rest_api must keep
	// its destination (checkStoredCredentialReuse).
	from *Pipeline
}

// resolveSourceCredentials returns the credentials to store (or probe with)
// for req, or a validation error.
func resolveSourceCredentials(req credentialRequest) (json.RawMessage, error) {
	if req.sourceType == "rest_api" {
		return resolveRestAPICredentials(req)
	}
	creds := req.entered
	kept := isEmptyJSON(creds) && req.existing
	if kept {
		creds = req.stored
	}
	if kept && req.from != nil {
		if err := checkStoredCredentialReuse(req.from, req.storedUnknown, req.sourceType, req.config); err != nil {
			return nil, err
		}
	}
	if kept && !req.checkKept {
		return creds, nil
	}
	if err := ValidateSourceCredentials(req.sourceType, req.config, creds); err != nil {
		return nil, err
	}
	return creds, nil
}

// resolveRestAPICredentials merges the entered secrets into the stored ones
// per name, drops names the config no longer references, requires a value for
// every referenced name, and records the config's origins. When the config
// would send the secrets to an origin they were not entered for, every
// referenced secret has to be in this request: a stored secret only ever
// reaches the origins it was typed in for.
func resolveRestAPICredentials(req credentialRequest) (json.RawMessage, error) {
	entered, err := parseRestAPICredentials(req.entered, false)
	if err != nil {
		return nil, err
	}
	if req.storedUnknown && len(entered.Secrets) == 0 {
		// Nothing typed and nothing readable: keep the file as it is. The
		// worker checks references and origins before every run.
		return req.stored, nil
	}
	var doc map[string]any
	if err := json.Unmarshal(req.config, &doc); err != nil {
		return nil, &ErrInvalidSourceConfig{Field: "source_config", Msg: fmt.Sprintf("rest_api: invalid sourceConfig JSON: %v", err)}
	}
	refs := restAPISecretRefs(doc)
	origins := restAPIConfigOrigins(doc)

	var stored restAPICredentials
	if !req.storedUnknown {
		// A stored blob in the old format holds nothing a reference can name.
		stored, _ = parseRestAPICredentials(req.stored, true)
	}
	if err := checkRestAPIOriginChange(refs, origins, stored, entered); err != nil {
		return nil, err
	}
	merged, err := mergeRestAPISecrets(refs, origins, stored.Secrets, entered.Secrets)
	if err != nil {
		return nil, err
	}
	if len(merged) == 0 {
		return nil, nil
	}
	return json.Marshal(restAPICredentials{Secrets: merged, Origins: origins})
}

// checkRestAPIOriginChange refuses to reuse stored secrets for an origin they
// were not entered for.
func checkRestAPIOriginChange(refs, origins []string, stored, entered restAPICredentials) error {
	if len(refs) == 0 || len(stored.Secrets) == 0 || isSubset(origins, stored.Origins) {
		return nil
	}
	var reused string
	var enter []string
	for _, name := range refs {
		if _, ok := entered.Secrets[name]; ok {
			continue
		}
		enter = append(enter, name)
		if _, ok := stored.Secrets[name]; ok && reused == "" {
			reused = name
		}
	}
	if reused == "" {
		return nil // nothing stored would travel; mergeRestAPISecrets names what is missing
	}
	moved := newOrigins(origins, stored.Origins)
	return &ErrInvalidSourceCredentials{
		Field: "secrets." + reused,
		Msg: fmt.Sprintf("rest_api: the secrets of this pipeline were entered for %s; this config sends them to %s. Enter every secret again (%s is missing) to use them there",
			originList(stored.Origins), originList(moved), reused),
		EnterSecrets: enter,
		SendsTo:      origins,
	}
}

// mergeRestAPISecrets returns stored overlaid with entered, restricted to the
// referenced names, and fails on a referenced name with no value. The error
// names the first such name and lists them all in EnterSecrets.
func mergeRestAPISecrets(refs, origins []string, stored, entered map[string]string) (map[string]string, error) {
	merged := make(map[string]string, len(refs))
	var missing []string
	for _, name := range refs {
		if v, ok := entered[name]; ok {
			merged[name] = v
			continue
		}
		if v, ok := stored[name]; ok {
			merged[name] = v
			continue
		}
		missing = append(missing, name)
	}
	if len(missing) > 0 {
		return nil, &ErrInvalidSourceCredentials{
			Field:        "secrets." + missing[0],
			Msg:          fmt.Sprintf(`rest_api: the config references {"$secret": %q}, but no value was entered for it`, missing[0]),
			EnterSecrets: missing,
			SendsTo:      origins,
		}
	}
	return merged, nil
}

func isSubset(sub, set []string) bool {
	for _, s := range sub {
		if !slices.Contains(set, s) {
			return false
		}
	}
	return true
}

func newOrigins(origins, known []string) []string {
	var out []string
	for _, o := range origins {
		if !slices.Contains(known, o) {
			out = append(out, o)
		}
	}
	return out
}

func originList(origins []string) string {
	if len(origins) == 0 {
		return "no origin"
	}
	sorted := append([]string(nil), origins...)
	sort.Strings(sorted)
	return strings.Join(sorted, ", ")
}
