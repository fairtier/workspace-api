package workspace

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// A drafted pipeline never carries a credential value. The person may paste a
// token into the prompt, and the model may copy it (or invent a placeholder)
// into the config, the notes or a name; whatever it wrote, the draft that
// leaves here holds a {"$secret": "<name>"} reference where a reference may
// stand and nothing where it may not, and the notes name each secret to enter
// in the credentials field. The value is never stored, logged or echoed.

// restAPIAuthSecretFields are the auth fields that take only a reference
// (the forced-reference fields of the rest_api schema's auth types).
var restAPIAuthSecretFields = []string{"token", "api_key", "password", "client_secret", "access_token"}

// sensitiveNameRE matches a header or query param name that takes only a
// reference: exactly the rest_api schema's Headers and Params
// patternProperties key (TestSensitiveNameMatchesSchema holds them equal).
var sensitiveNameRE = regexp.MustCompile(`^[Aa][Uu][Tt][Hh][Oo][Rr][Ii][Zz][Aa][Tt][Ii][Oo][Nn]$|^[Pp][Rr][Oo][Xx][Yy]-[Aa][Uu][Tt][Hh][Oo][Rr][Ii][Zz][Aa][Tt][Ii][Oo][Nn]$|^[Cc][Oo][Oo][Kk][Ii][Ee]$|[Kk][Ee][Yy]|[Tt][Oo][Kk][Ee][Nn]|[Ss][Ee][Cc][Rr][Ee][Tt]|[Pp][Aa][Ss][Ss][Ww][Oo][Rr][Dd]|(^|[-_.])(AUTH|AUTh|AUth|Auth|auth)($|[-_.])|(^|[-_.])(AUTh|AUth|Auth|auth)[A-Z]|[a-z]A(UTH|UTh|Uth|uth)($|[-_.])|[a-z]A(UTh|Uth|uth)[A-Z]`)

// minPastedSecretLen keeps short words out of the pasted-credential set: a
// match is cut out of every string of the draft, so a short one would cut
// ordinary words.
const minPastedSecretLen = 6

var (
	// A value introduced by a credential word: "token: abc", "api key=abc",
	// "Bearer abc", "password is abc"; a scheme word after it ("token:
	// Bearer abc") is skipped.
	pastedAfterWordRE = regexp.MustCompile(`(?i)\b(?:api[ _-]?key|api[ _-]?token|api[ _-]?secret|private[ _-]?token|apikey|access[ _-]?key|secret[ _-]?key|private[ _-]?key|access[ _-]?token|auth[ _-]?token|refresh[ _-]?token|token|client[ _-]?secret|secret|password|passwd|pwd|bearer|basic)\b\s*(:|=|\bis\b)?\s*["'` + "`" + `]?(?:(?:bearer|basic|token)\s+)?([^\s"'` + "`" + `,;&#]+)`)
	// Tokens recognisable by their own shape.
	pastedShapeRE = regexp.MustCompile(`\b(?:(?:sk|pk|rk)[-_](?:live|test)[-_][A-Za-z0-9]{8,}|sk-[A-Za-z0-9_-]{16,}|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_\w{20,}|xox[abprs]-[A-Za-z0-9-]{10,}|AKIA[0-9A-Z]{16}|glpat-[\w-]{20,}|eyJ[\w-]{10,}\.[\w-]{10,}\.[\w-]{10,})`)
	// A password in a URL's userinfo, and a sensitive query parameter.
	pastedUserinfoRE = regexp.MustCompile(`://[^/\s:@]+:([^/\s@]+)@`)
	pastedQueryRE    = regexp.MustCompile(`[?&]([^=&\s]+)=([^&\s#"']+)`)
	// A query parameter name that carries a credential, by its last name
	// part (api_token, x-api-key, client_secret), so author or keyword are
	// not taken for one.
	credentialParamRE = regexp.MustCompile(`(?i)(?:^|[_-])(?:key|key_id|token|secret|password|passwd|pwd|sig|signature)$|^(?:apikey|appid|auth|hapikey)$`)
	// A snake_case identifier: never taken for a value after "token:".
	identifierRE = regexp.MustCompile(`^[a-z]+(?:_[a-z0-9]+)+$`)
)

// minFreeTextSecretLen is the shortest literal the model put into a
// credential field that is still cut from the notes, name and refusal
// reason: shorter, it would cut ordinary words.
const minFreeTextSecretLen = 4

// minExplicitWordLen is the shortest all-lowercase word taken for a pasted
// credential after "password:" or "token=" ("correcthorse" is, "example"
// and "required" are not).
const minExplicitWordLen = 10

// pastedCredentials returns the values in prompt that look like a credential
// the person pasted, longest first so a cut never leaves part of a longer one.
func pastedCredentials(prompt string) []string {
	seen := map[string]bool{}
	add := func(v string) {
		v = strings.TrimRight(v, ".)]}>")
		if len(v) >= minPastedSecretLen {
			seen[v] = true
		}
	}
	// The word may just be prose ("password authentication"): without ":"
	// or "=" keep only a value that does not read as a word, and never take
	// a snake_case identifier ("page token: next_page_token").
	for _, m := range afterCredentialWord(prompt) {
		if wordValueIsCredential(m[0], m[1]) {
			add(m[1])
		}
	}
	for _, m := range pastedShapeRE.FindAllString(prompt, -1) {
		add(m)
	}
	for _, m := range pastedUserinfoRE.FindAllStringSubmatch(prompt, -1) {
		add(m[1])
	}
	for _, m := range pastedQueryRE.FindAllStringSubmatch(prompt, -1) {
		if credentialParamRE.MatchString(camelToSnake(m[1])) && looksLikeToken(m[2]) {
			add(m[2])
		}
	}
	return longestFirst(seen)
}

// afterCredentialWord returns the (separator, value) pairs pastedAfterWordRE
// finds in prompt, with camelCase names read as words too ("apiToken:",
// "myClientSecret="). It matches on a copy with a space put at every
// lower-to-upper boundary, then takes each value from the prompt itself, so
// a camelCase value is never split.
func afterCredentialWord(prompt string) [][2]string {
	split, orig, inserted := splitCamel(prompt)
	var out [][2]string
	for _, m := range pastedAfterWordRE.FindAllStringSubmatchIndex(split, -1) {
		if wordEndsInsideName(split, inserted, m[0], m[4]) {
			continue // "accessKeyId=": the word is part of a longer name
		}
		sep := ""
		if m[2] >= 0 {
			sep = split[m[2]:m[3]]
		}
		start := orig[m[4]]
		value := pastedValueRE.FindString(prompt[start:])
		out = append(out, [2]string{sep, value})
	}
	return out
}

// pastedValueRE is the value pastedAfterWordRE captures, anchored.
var pastedValueRE = regexp.MustCompile(`^[^\s"'` + "`" + `,;&#]+`)

// splitCamel puts a space at every lower-to-upper boundary of s and returns,
// for each byte of the result, the offset of the byte it came from in s (an
// inserted space maps to the byte after it) and whether it was inserted.
func splitCamel(s string) (string, []int, []bool) {
	var b strings.Builder
	orig := make([]int, 0, len(s)+8)
	inserted := make([]bool, 0, len(s)+8)
	for i := 0; i < len(s); i++ {
		if i > 0 && isLowerASCII(s[i-1]) && isUpperASCII(s[i]) {
			b.WriteByte(' ')
			orig = append(orig, i)
			inserted = append(inserted, true)
		}
		b.WriteByte(s[i])
		orig = append(orig, i)
		inserted = append(inserted, false)
	}
	return b.String(), orig, inserted
}

// wordEndsInsideName reports whether the gap between a matched credential
// word and its value (from valueStart back to the word) holds a space
// splitCamel inserted: the word then ends inside a longer camelCase name,
// and what follows is the rest of that name, not a value.
func wordEndsInsideName(split string, inserted []bool, matchStart, valueStart int) bool {
	for k := valueStart - 1; k > matchStart && strings.IndexByte(" \t\r\n:=\"'`", split[k]) >= 0; k-- {
		if inserted[k] {
			return true
		}
	}
	return false
}

// camelToSnake lowercases a name with an underscore at every lower-to-upper
// boundary and after an acronym: apiToken is api_token, AWSAccessKeyId
// aws_access_key_id.
func camelToSnake(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if i > 0 && isUpperASCII(s[i]) && (isLowerASCII(s[i-1]) || acronymEnds(s, i)) {
			b.WriteByte('_')
		}
		b.WriteByte(s[i])
	}
	return strings.ToLower(b.String())
}

// acronymEnds reports whether the upper-case letter at i starts a word
// after an acronym: AWSAccess is AWS, Access.
func acronymEnds(s string, i int) bool {
	return isUpperASCII(s[i-1]) && i+1 < len(s) && isLowerASCII(s[i+1])
}

func isLowerASCII(c byte) bool { return c >= 'a' && c <= 'z' }
func isUpperASCII(c byte) bool { return c >= 'A' && c <= 'Z' }

// wordValueIsCredential reports whether v, found after a credential word
// and the separator sep, is taken for the credential itself.
func wordValueIsCredential(sep, v string) bool {
	if sep == ":" || sep == "=" {
		// Explicit, but still not an identifier nor a short plain word
		// ("api key: example", "password: required").
		return !identifierRE.MatchString(v) && (looksLikeToken(v) || len(v) >= minExplicitWordLen)
	}
	return looksLikeToken(v)
}

func longestFirst(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for v := range set {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool {
		if len(out[i]) != len(out[j]) {
			return len(out[i]) > len(out[j])
		}
		return out[i] < out[j]
	})
	return out
}

// looksLikeToken reports whether s has a digit, mixed case or a symbol
// other than _: a word of prose or a snake_case identifier has none of
// those. A long run of letters alone also counts.
func looksLikeToken(s string) bool {
	if tokenSignalRE.MatchString(s) {
		return true
	}
	// Mixed case means an upper-case letter after the first: a capitalised
	// word ("Example") is not mixed.
	mixedCase := len(s) > 1 && strings.ToLower(s[1:]) != s[1:] && strings.ToUpper(s) != s
	return mixedCase || (len(s) >= 24 && !strings.Contains(s, "_"))
}

// tokenSignalRE finds a digit or a symbol other than _ (any character that is
// not an ASCII letter or _).
var tokenSignalRE = regexp.MustCompile(`[^A-Za-z_]`)

// draftScrubber rewrites one draft. It holds the credential values only for
// the length of the call.
type draftScrubber struct {
	secrets []string          // values to cut anywhere, longest first
	refs    map[string]string // value -> reference name it was moved to
	taken   map[string]bool   // reference names in use in the config
	added   []string          // reference names this scrubber introduced
	cut     []string          // fields a credential was cut out of
	restAPI bool              // the config is a rest_api object: references may stand in it
	changed bool              // the config was rewritten
	// freeText are short literals cut from the notes, name and refusal
	// reason only; wholeHeader the references that stand for a whole
	// Authorization header value.
	freeText    []*regexp.Regexp
	cutKeys     []string // credential-named keys deleted from a non-rest_api config
	wholeHeader []string
}

// scrubDraftSecrets removes every credential value from draft (see the top
// of this file) and says in the notes what the person must do instead.
func scrubDraftSecrets(draft *PipelineDraft, prompt string) {
	s := &draftScrubber{
		secrets: pastedCredentials(prompt),
		refs:    map[string]string{},
		taken:   map[string]bool{},
	}
	s.config(draft)
	draft.Name = s.cutFreeText(draft.Name, "")
	draft.DatasetName = s.cutFreeText(draft.DatasetName, "")
	draft.Schedule = s.cutFreeText(draft.Schedule, "")
	draft.Notes = s.cutFreeText(draft.Notes, "[credential removed]")
	draft.UnsupportedReason = s.cutFreeText(draft.UnsupportedReason, "[credential removed]")
	draft.Notes = strings.TrimSpace(draft.Notes + s.note())
}

func (s *draftScrubber) config(draft *PipelineDraft) {
	if len(bytes.TrimSpace(draft.SourceConfig)) == 0 {
		return
	}
	dec := json.NewDecoder(bytes.NewReader(draft.SourceConfig))
	dec.UseNumber()
	var cfg any
	if err := dec.Decode(&cfg); err != nil {
		// Not JSON: the save refuses it anyway. Cut the values out of the
		// text so they do not come back with the refusal.
		raw := string(draft.SourceConfig)
		if cut := s.cutText(raw, ""); cut != raw {
			draft.SourceConfig = json.RawMessage(cut)
			s.cut = append(s.cut, "source_config")
		}
		return
	}
	if draft.SourceType != "rest_api" {
		if cut := cutCredentialKeys(cfg, ""); len(cut) > 0 {
			s.cutKeys = cut
			s.changed = true
		}
	}
	if m, ok := cfg.(map[string]any); ok && draft.SourceType == "rest_api" {
		s.restAPI = true
		collectSecretRefNames(m, s.taken)
		s.restAPIForced(m)
	}
	cfg = s.walk(cfg, "")
	if !s.changed {
		return
	}
	out, err := json.Marshal(cfg)
	if err != nil {
		// Cannot happen for a decoded document; never hand back the
		// original, which still holds the values.
		draft.SourceConfig = json.RawMessage("{}")
		return
	}
	draft.SourceConfig = out
}

// restAPIForced turns every literal in a forced-reference position into a
// reference: the auth secret fields and the sensitive headers and params, of
// the client, resource_defaults.endpoint and every resource's endpoint.
func (s *draftScrubber) restAPIForced(cfg map[string]any) {
	if client, ok := cfg["client"].(map[string]any); ok {
		s.forcedAuth(client["auth"])
		s.forcedNamed(client["headers"])
	}
	if rd, ok := cfg["resource_defaults"].(map[string]any); ok {
		s.forcedEndpoint(rd["endpoint"])
	}
	resources, _ := cfg["resources"].([]any)
	for _, r := range resources {
		if m, ok := r.(map[string]any); ok {
			s.forcedEndpoint(m["endpoint"])
		}
	}
}

func (s *draftScrubber) forcedEndpoint(v any) {
	ep, ok := v.(map[string]any)
	if !ok {
		return
	}
	s.forcedAuth(ep["auth"])
	s.forcedNamed(ep["headers"])
	s.forcedNamed(ep["params"])
}

func (s *draftScrubber) forcedAuth(v any) {
	auth, ok := v.(map[string]any)
	if !ok {
		return
	}
	for _, f := range restAPIAuthSecretFields {
		if lit, ok := literalOf(auth[f]); ok {
			auth[f] = s.ref(f, lit)
		}
	}
}

func (s *draftScrubber) forcedNamed(v any) {
	named, ok := v.(map[string]any)
	if !ok {
		return
	}
	for _, k := range sortedKeys(named) {
		if lit, ok := literalOf(named[k]); ok && sensitiveNameRE.MatchString(k) {
			named[k] = s.ref(k, lit)
		}
	}
}

// literalOf is v as the literal text that stood in a forced-reference
// position: a string as is, any other value (a number, a bool, an object
// or a list) as its JSON. A reference, a dlt param binding and null are not
// literals.
func literalOf(v any) (string, bool) {
	switch t := v.(type) {
	case nil:
		return "", false
	case string:
		return t, true
	case map[string]any:
		if isSecretRefValue(t) || isParamBinding(t) {
			return "", false
		}
	}
	b, err := json.Marshal(v)
	if err != nil {
		return "", true
	}
	return string(b), true
}

func isParamBinding(m map[string]any) bool {
	typ, _ := m["type"].(string)
	return typ == "resolve" || typ == "incremental"
}

// ref returns the reference that replaces lit, named after the field it
// stood in. The same value keeps one name; a name already used for another
// value, or written by the model itself, gets a numbered suffix.
func (s *draftScrubber) ref(field, lit string) map[string]any {
	s.changed = true
	name, ok := s.refs[lit]
	if !ok {
		name = s.freeName(secretNameFor(field))
		s.refs[lit] = name
		s.taken[name] = true
		s.added = append(s.added, name)
		if strings.EqualFold(field, "authorization") || strings.EqualFold(field, "proxy-authorization") || strings.EqualFold(field, "cookie") {
			s.wholeHeader = append(s.wholeHeader, name)
		}
		switch {
		case len(lit) >= minPastedSecretLen:
			s.addSecret(lit)
		case len(lit) >= minFreeTextSecretLen && lit != "true" && lit != "false" && lit != "null":
			s.freeText = append(s.freeText, regexp.MustCompile(`\b`+regexp.QuoteMeta(lit)+`\b`))
		}
	}
	return map[string]any{"$secret": name}
}

func (s *draftScrubber) freeName(base string) string {
	if !s.taken[base] {
		return base
	}
	for i := 2; ; i++ {
		suffix := fmt.Sprintf("_%d", i)
		name := base
		if len(name)+len(suffix) > 64 {
			name = name[:64-len(suffix)]
		}
		if !s.taken[name+suffix] {
			return name + suffix
		}
	}
}

// addSecret adds a value the model wrote into a forced position to the set
// cut everywhere else, keeping the longest-first order.
func (s *draftScrubber) addSecret(v string) {
	for _, have := range s.secrets {
		if have == v {
			return
		}
	}
	s.secrets = append(s.secrets, v)
	sort.SliceStable(s.secrets, func(i, j int) bool { return len(s.secrets[i]) > len(s.secrets[j]) })
}

var secretNameCharRE = regexp.MustCompile(`[^a-z0-9_]`)

// secretNameFor makes a reference name out of a field or header name:
// lowercase, every other character an underscore, a leading letter or _.
func secretNameFor(field string) string {
	name := strings.Trim(secretNameCharRE.ReplaceAllString(strings.ToLower(field), "_"), "_")
	if name == "" {
		name = "secret"
	}
	if name[0] >= '0' && name[0] <= '9' {
		name = "_" + name
	}
	if len(name) > 64 {
		name = name[:64]
	}
	return name
}

// walk cuts every known credential value out of the config's strings. A
// header or param value holding one becomes a reference as a whole, since a
// reference may stand there; anywhere else the value is cut out and the
// field named in the notes.
func (s *draftScrubber) walk(v any, path string) any {
	switch t := v.(type) {
	case map[string]any:
		if isSecretRefValue(t) {
			return t
		}
		for _, k := range sortedKeys(t) {
			t[k] = s.walk(t[k], joinPath(path, k))
		}
		return t
	case []any:
		for i, val := range t {
			t[i] = s.walk(val, fmt.Sprintf("%s[%d]", path, i))
		}
		return t
	case string:
		return s.leaf(t, s.cutText(t, ""), path)
	case json.Number:
		if !s.isSecret(t.String()) {
			return t
		}
		return s.leaf(t.String(), "", path)
	default:
		return v
	}
}

// leaf replaces one scalar of the config whose text is lit and whose text
// with every credential cut out is cut: unchanged when nothing was cut, a
// reference under headers or params, the cut text anywhere else.
func (s *draftScrubber) leaf(lit, cut, path string) any {
	if cut == lit {
		return lit
	}
	if s.restAPI && inNamedValues(path) {
		return s.ref(lastSegment(path), lit)
	}
	s.cut = append(s.cut, path)
	s.changed = true
	return cut
}

func (s *draftScrubber) isSecret(v string) bool {
	for _, have := range s.secrets {
		if have == v {
			return true
		}
	}
	return false
}

// inNamedValues reports whether path is a value directly under a headers or
// params object, where a reference may stand.
func inNamedValues(path string) bool {
	i := strings.LastIndex(path, ".")
	if i < 0 {
		return false
	}
	head := path[:i]
	return strings.HasSuffix(head, ".headers") || strings.HasSuffix(head, ".params") || head == "headers" || head == "params"
}

func lastSegment(path string) string {
	if i := strings.LastIndex(path, "."); i >= 0 {
		return path[i+1:]
	}
	return path
}

func joinPath(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

func isSecretRefValue(m map[string]any) bool {
	_, ok := m["$secret"].(string)
	return ok && len(m) == 1
}

// collectSecretRefNames records the reference names the model wrote itself,
// so a rewritten literal never shares a name with a different value.
func collectSecretRefNames(v any, into map[string]bool) {
	switch t := v.(type) {
	case map[string]any:
		if isSecretRefValue(t) {
			into[t["$secret"].(string)] = true
			return
		}
		for _, val := range t {
			collectSecretRefNames(val, into)
		}
	case []any:
		for _, val := range t {
			collectSecretRefNames(val, into)
		}
	}
}

func (s *draftScrubber) cutText(text, with string) string {
	for _, v := range s.secrets {
		text = strings.ReplaceAll(text, v, with)
	}
	return text
}

// cutFreeText cuts the credential values and, in text a person reads, the
// short literals too, as whole words only so they do not cut into others.
func (s *draftScrubber) cutFreeText(text, with string) string {
	text = s.cutText(text, with)
	for _, re := range s.freeText {
		text = re.ReplaceAllLiteralString(text, with)
	}
	return text
}

// note is what the notes gain: the secrets to enter, and the fields a value
// had to be cut out of. It never names a value.
func (s *draftScrubber) note() string {
	var b strings.Builder
	if len(s.added) > 0 {
		b.WriteString(" The draft had credential values in it; they were removed and not kept. Enter them in the credentials field as: ")
		b.WriteString(strings.Join(s.added, ", "))
		b.WriteString(".")
	}
	for _, name := range s.wholeHeader {
		b.WriteString(" " + name + " is the whole header value, scheme included (for example Bearer followed by the token).")
	}
	if len(s.cutKeys) > 0 {
		b.WriteString(" Removed " + strings.Join(s.cutKeys, ", ") + " from source_config: a credential is entered in the credentials field, never in the config.")
	}
	if len(s.cut) > 0 {
		sort.Strings(s.cut)
		b.WriteString(" A credential was removed from ")
		b.WriteString(strings.Join(s.cut, ", "))
		if s.restAPI {
			b.WriteString("; send it in a header, query param or auth field as a {\"$secret\": \"<name>\"} reference instead.")
		} else {
			b.WriteString("; enter it in the credentials field instead.")
		}
	}
	return b.String()
}
