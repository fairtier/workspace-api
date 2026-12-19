package workspace

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"

	"github.com/google/jsonschema-go/jsonschema"

	"github.com/fairtier/workspace-api/workspace/restapischema"
)

// The rest_api JSON Schema is generated in dlt-worker from dlt's own
// RESTAPIConfig types plus FairTier's restrictions, and vendored here
// (workspace/restapischema, pinned by DLT_WORKER_VERSION in the Makefile).
//
// jsonschema-go answers "valid or not" and names the failing part of the
// SCHEMA, not of the document — and its messages print the offending value,
// which for a misplaced token is the token itself. So a failure is located
// here instead: walk the schema and the document together, descending into
// whichever child still fails, and describe the deepest failing node from the
// schema alone. The field path that comes out ("resources[0].endpoint.path")
// is what a FieldViolation names and what the shared corpus asserts.

var restAPISchema = sync.OnceValues(func() (*schemaLocator, error) {
	return newSchemaLocator(restapischema.JSON)
})

// validateRestAPISchema validates a decoded rest_api source_config against the
// vendored schema.
func validateRestAPISchema(doc any) error {
	loc, err := restAPISchema()
	if err != nil {
		return fmt.Errorf("rest_api: load the source_config schema: %w", err)
	}
	if loc.resolved.Validate(doc) == nil {
		return nil
	}
	field, msg := loc.locate(loc.root, doc, "")
	if field == "" {
		field = "source_config"
	}
	return &ErrInvalidSourceConfig{Field: field, Msg: "rest_api: " + msg}
}

// schemaLocator validates against one schema and, on failure, finds the
// document field to blame.
type schemaLocator struct {
	root     *jsonschema.Schema
	resolved *jsonschema.Resolved
	// defs is the root's $defs as JSON; a sub-schema wrapper carries the ones
	// its refs reach, so they still resolve.
	defs map[string]json.RawMessage

	mu    sync.Mutex
	cache map[*jsonschema.Schema]*jsonschema.Resolved
}

func newSchemaLocator(raw []byte) (*schemaLocator, error) {
	var root jsonschema.Schema
	if err := json.Unmarshal(raw, &root); err != nil {
		return nil, fmt.Errorf("parse schema: %w", err)
	}
	resolved, err := root.Resolve(nil)
	if err != nil {
		return nil, fmt.Errorf("resolve schema: %w", err)
	}
	defs := make(map[string]json.RawMessage, len(root.Defs))
	for name, def := range root.Defs {
		b, err := json.Marshal(def)
		if err != nil {
			return nil, fmt.Errorf("encode $defs/%s: %w", name, err)
		}
		defs[name] = b
	}
	l := &schemaLocator{
		root:     &root,
		resolved: resolved,
		defs:     defs,
		cache:    map[*jsonschema.Schema]*jsonschema.Resolved{},
	}
	l.cache[l.root] = resolved
	return l, nil
}

// resolvedFor returns a validator for one sub-schema. jsonschema-go only
// resolves a tree, and a sub-schema's refs point into the root's $defs, so
// each sub-schema is validated as a copy wrapped in a root carrying a copy of
// those $defs.
func (l *schemaLocator) resolvedFor(s *jsonschema.Schema) (*jsonschema.Resolved, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if r, ok := l.cache[s]; ok {
		return r, nil
	}
	sub, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	wrapperJSON, err := json.Marshal(map[string]any{
		"$schema": l.root.Schema,
		"$defs":   l.reachableDefs(sub),
		"allOf":   []json.RawMessage{sub},
	})
	if err != nil {
		return nil, err
	}
	var wrapper jsonschema.Schema
	if err := json.Unmarshal(wrapperJSON, &wrapper); err != nil {
		return nil, err
	}
	r, err := wrapper.Resolve(nil)
	if err != nil {
		return nil, err
	}
	l.cache[s] = r
	return r, nil
}

var defRefRE = regexp.MustCompile(`"#/\$defs/([^"/]+)"`)

// reachableDefs returns the $defs a schema document's refs reach, directly or
// through each other. Resolving a wrapper costs in proportion to what it
// carries, and most sub-schemas reach a handful of the definitions.
func (l *schemaLocator) reachableDefs(doc []byte) map[string]json.RawMessage {
	out := map[string]json.RawMessage{}
	queue := [][]byte{doc}
	for len(queue) > 0 {
		next := queue[0]
		queue = queue[1:]
		for _, m := range defRefRE.FindAllSubmatch(next, -1) {
			name := string(m[1])
			if _, seen := out[name]; seen {
				continue
			}
			if def, ok := l.defs[name]; ok {
				out[name] = def
				queue = append(queue, def)
			}
		}
	}
	return out
}

// valid reports whether v validates against s. A sub-schema that cannot be
// resolved on its own counts as valid, so the walk stops at its parent rather
// than blaming the wrong field.
func (l *schemaLocator) valid(s *jsonschema.Schema, v any) bool {
	if s == nil {
		return true
	}
	r, err := l.resolvedFor(s)
	if err != nil {
		return true
	}
	return r.Validate(v) == nil
}

// deref returns the schema a local $ref points at, or nil.
func (l *schemaLocator) deref(s *jsonschema.Schema) *jsonschema.Schema {
	switch {
	case s.Ref == "#":
		return l.root
	case strings.HasPrefix(s.Ref, "#/$defs/"):
		return l.root.Defs[strings.TrimPrefix(s.Ref, "#/$defs/")]
	case strings.HasPrefix(s.Ref, "#/definitions/"):
		return l.root.Definitions[strings.TrimPrefix(s.Ref, "#/definitions/")]
	}
	return nil
}

// locate returns the field and message for v failing s. The order follows
// the validator's: type first, then the keywords that apply to the whole
// value, then the children.
func (l *schemaLocator) locate(s *jsonschema.Schema, v any, path string) (string, string) {
	if !typeMatches(s, v) {
		return l.describe(s, v, path)
	}
	if t := l.deref(s); t != nil && !l.valid(t, v) {
		return l.locate(t, v, path)
	}
	for _, sub := range s.AllOf {
		if !l.valid(sub, v) {
			return l.locate(sub, v, path)
		}
	}
	if branch := l.activeBranch(s, v); branch != nil && !l.valid(branch, v) {
		return l.locate(branch, v, path)
	}
	if field, msg, ok := l.locateChild(s, v, path); ok {
		return field, msg
	}
	if field, msg, ok := l.locateAlternative(s, v, path); ok {
		return field, msg
	}
	return l.describe(s, v, path)
}

// activeBranch is the then/else of an if/then/else that applies to v.
func (l *schemaLocator) activeBranch(s *jsonschema.Schema, v any) *jsonschema.Schema {
	if s.If == nil {
		return nil
	}
	if l.valid(s.If, v) {
		return s.Then
	}
	return s.Else
}

func (l *schemaLocator) locateChild(s *jsonschema.Schema, v any, path string) (string, string, bool) {
	switch t := v.(type) {
	case map[string]any:
		return l.locateProperty(s, t, path)
	case []any:
		return l.locateItem(s, t, path)
	}
	return "", "", false
}

func (l *schemaLocator) locateProperty(s *jsonschema.Schema, obj map[string]any, path string) (string, string, bool) {
	for _, key := range sortedKeys(obj) {
		val := obj[key]
		child := joinField(path, key)
		if sub, ok := s.Properties[key]; ok {
			if !l.valid(sub, val) {
				f, m := l.locate(sub, val, child)
				return f, m, true
			}
			continue
		}
		if sub := matchPatternProperty(s, key); sub != nil {
			if !l.valid(sub, val) {
				f, m := l.locate(sub, val, child)
				return f, m, true
			}
			continue
		}
		if s.AdditionalProperties != nil && !isFalseSchema(s.AdditionalProperties) && !l.valid(s.AdditionalProperties, val) {
			f, m := l.locate(s.AdditionalProperties, val, child)
			return f, m, true
		}
	}
	return "", "", false
}

func (l *schemaLocator) locateItem(s *jsonschema.Schema, arr []any, path string) (string, string, bool) {
	for i, val := range arr {
		sub := s.Items
		if i < len(s.PrefixItems) {
			sub = s.PrefixItems[i]
		}
		if sub != nil && !l.valid(sub, val) {
			f, m := l.locate(sub, val, fmt.Sprintf("%s[%d]", path, i))
			return f, m, true
		}
	}
	return "", "", false
}

// locateAlternative descends into the one anyOf/oneOf branch that matches v's
// JSON type, when exactly one does: {"$secret": "x"} placed where a string or
// a reference is allowed should be blamed on the reference's own field, not
// reported as "matches none of".
func (l *schemaLocator) locateAlternative(s *jsonschema.Schema, v any, path string) (string, string, bool) {
	branches := s.AnyOf
	if len(branches) == 0 {
		branches = s.OneOf
	}
	var only *jsonschema.Schema
	for _, b := range branches {
		if !typeMatches(l.target(b), v) {
			continue
		}
		if only != nil {
			return "", "", false
		}
		only = b
	}
	if only == nil || l.valid(only, v) {
		return "", "", false
	}
	f, m := l.locate(only, v, path)
	return f, m, true
}

// target follows a $ref for inspection; a schema without one is itself.
func (l *schemaLocator) target(s *jsonschema.Schema) *jsonschema.Schema {
	if t := l.deref(s); t != nil {
		return t
	}
	return s
}

// describe words the failure of v at s from the schema, never from v: the
// value may be a credential typed into the wrong field.
func (l *schemaLocator) describe(s *jsonschema.Schema, v any, path string) (string, string) {
	s = l.target(s)
	name := fieldName(path)
	if isFalseSchema(s) {
		return path, withDescription(name+" is not allowed", s)
	}
	if l.expectsSecretRef(s) {
		return path, name + ` must be a {"$secret": "<name>"} reference`
	}
	if !typeMatches(s, v) {
		return path, fmt.Sprintf("%s must be %s", name, l.typeWords(s))
	}
	if obj, ok := v.(map[string]any); ok {
		if field, msg, ok := l.describeObject(s, obj, path); ok {
			return field, msg
		}
	}
	return path, l.describeValue(s, name)
}

func (l *schemaLocator) describeObject(s *jsonschema.Schema, obj map[string]any, path string) (string, string, bool) {
	for _, req := range s.Required {
		if _, ok := obj[req]; !ok {
			field := joinField(path, req)
			return field, fieldName(field) + " is required", true
		}
	}
	if !isFalseSchema(s.AdditionalProperties) && !isFalseSchema(s.UnevaluatedProperties) {
		return "", "", false
	}
	known := l.knownProperties(s, obj)
	for _, key := range sortedKeys(obj) {
		if !known[key] && matchPatternProperty(s, key) == nil {
			field := joinField(path, key)
			return field, fieldName(field) + " is not allowed here", true
		}
	}
	return "", "", false
}

// knownProperties collects the property names s declares, including through
// its $ref, allOf and the if/then branch that applies — what
// unevaluatedProperties counts as evaluated.
func (l *schemaLocator) knownProperties(s *jsonschema.Schema, obj map[string]any) map[string]bool {
	known := map[string]bool{}
	var add func(*jsonschema.Schema, int)
	add = func(x *jsonschema.Schema, depth int) {
		if x == nil || depth > 8 {
			return
		}
		for k := range x.Properties {
			known[k] = true
		}
		add(l.deref(x), depth+1)
		for _, sub := range x.AllOf {
			add(sub, depth+1)
		}
		add(l.activeBranch(x, obj), depth+1)
	}
	add(s, 0)
	return known
}

func (l *schemaLocator) describeValue(s *jsonschema.Schema, name string) string {
	switch {
	case len(s.Enum) > 0:
		return fmt.Sprintf("%s must be one of %s", name, joinValues(s.Enum))
	case s.Const != nil:
		return fmt.Sprintf("%s must be %s", name, jsonText(*s.Const))
	case s.Pattern != "":
		return describePattern(s, name)
	case s.MinItems != nil:
		return describeMinItems(*s.MinItems, name)
	case s.MinLength != nil:
		return fmt.Sprintf("%s must not be empty", name)
	case len(s.AnyOf) > 0 || len(s.OneOf) > 0:
		return fmt.Sprintf("%s must be %s", name, l.typeWords(s))
	}
	return withDescription(name+" is not valid", s)
}

func describePattern(s *jsonschema.Schema, name string) string {
	if strings.HasSuffix(name, ".$secret") {
		return name + " must be a secret name: a letter or _, then letters, digits or _ (at most 64 characters)"
	}
	return withDescription(name+" does not have the expected form", s)
}

func describeMinItems(n int, name string) string {
	if n == 1 {
		return name + " must have at least one entry"
	}
	return fmt.Sprintf("%s must have at least %d entries", name, n)
}

// expectsSecretRef reports whether s accepts only a secret reference — the
// forced-reference fields — or an alternative of which the only string-like
// form is a reference.
func (l *schemaLocator) expectsSecretRef(s *jsonschema.Schema) bool {
	if isSecretRefSchema(s) {
		return true
	}
	branches := append(append([]*jsonschema.Schema{}, s.AnyOf...), s.OneOf...)
	if len(branches) == 0 {
		return false
	}
	hasRef := false
	for _, b := range branches {
		t := l.target(b)
		if isSecretRefSchema(t) {
			hasRef = true
			continue
		}
		if schemaAllowsType(t, "string") {
			return false
		}
	}
	return hasRef
}

func isSecretRefSchema(s *jsonschema.Schema) bool {
	if s == nil {
		return false
	}
	_, ok := s.Properties["$secret"]
	return ok
}

// typeWords names what s accepts, for "must be ..." messages.
func (l *schemaLocator) typeWords(s *jsonschema.Schema) string {
	if isSecretRefSchema(s) {
		return `a {"$secret": "<name>"} reference`
	}
	if len(s.Enum) > 0 {
		return "one of " + joinValues(s.Enum)
	}
	var words []string
	for _, b := range append(append([]*jsonschema.Schema{}, s.AnyOf...), s.OneOf...) {
		words = append(words, l.typeWords(l.target(b)))
	}
	for _, t := range schemaTypes(s) {
		words = append(words, article(t))
	}
	words = dedupe(words)
	if len(words) == 0 {
		return "a valid value"
	}
	return strings.Join(words, " or ")
}

func schemaTypes(s *jsonschema.Schema) []string {
	if s.Type != "" {
		return []string{s.Type}
	}
	return s.Types
}

func schemaAllowsType(s *jsonschema.Schema, t string) bool {
	types := schemaTypes(s)
	if len(types) == 0 {
		return len(s.Enum) == 0 && s.Const == nil && !isSecretRefSchema(s) && !isFalseSchema(s)
	}
	for _, x := range types {
		if x == t {
			return true
		}
	}
	return false
}

// typeMatches reports whether v's JSON type is one s declares (or s declares
// none).
func typeMatches(s *jsonschema.Schema, v any) bool {
	types := schemaTypes(s)
	if len(types) == 0 {
		return true
	}
	got := jsonTypeOf(v)
	for _, t := range types {
		if t == got || (t == "number" && got == "integer") || (t == "integer" && got == "integer") {
			return true
		}
	}
	return false
}

func jsonTypeOf(v any) string {
	switch t := v.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case float64:
		if t == float64(int64(t)) {
			return "integer"
		}
		return "number"
	case string:
		return "string"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	}
	return "unknown"
}

// isFalseSchema reports whether s is the boolean schema false, which
// jsonschema-go reads as {"not": {}}.
func isFalseSchema(s *jsonschema.Schema) bool {
	if s == nil || s.Not == nil {
		return false
	}
	b, err := json.Marshal(s.Not)
	return err == nil && (string(b) == "{}" || string(b) == "true")
}

var patternCache sync.Map // pattern -> *regexp.Regexp (nil when it does not compile)

func matchPatternProperty(s *jsonschema.Schema, key string) *jsonschema.Schema {
	for _, pattern := range sortedKeys(s.PatternProperties) {
		re, _ := patternCache.Load(pattern)
		if re == nil {
			compiled, err := regexp.Compile(pattern)
			if err != nil {
				continue
			}
			patternCache.Store(pattern, compiled)
			re = compiled
		}
		if re.(*regexp.Regexp).MatchString(key) {
			return s.PatternProperties[pattern]
		}
	}
	return nil
}

// joinField appends a property to a dotted field path.
func joinField(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

func fieldName(path string) string {
	if path == "" {
		return "source_config"
	}
	return path
}

func withDescription(msg string, s *jsonschema.Schema) string {
	if d := strings.TrimSpace(s.Description); d != "" {
		return msg + ": " + strings.TrimSuffix(d, ".")
	}
	return msg
}

func joinValues(vals []any) string {
	parts := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = jsonText(v)
	}
	sort.Strings(parts)
	return strings.Join(parts, ", ")
}

func jsonText(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(b)
}

func article(t string) string {
	switch t {
	case "object", "array", "integer":
		return "an " + t
	case "null":
		return "null"
	}
	return "a " + t
}

func dedupe(in []string) []string {
	seen := map[string]bool{}
	out := in[:0]
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}
