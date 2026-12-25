package workspace

import (
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// The rest_api source's source_config IS a dlt RESTAPIConfig: client,
// resources, resource_defaults, with credentials replaced by
// {"$secret": "<name>"} references. docs/pipeline-sources.md owns the format;
// the JSON Schema it is checked against is generated in dlt-worker and
// vendored here (workspace/restapischema), so the save path and the worker
// refuse the same configs. This file holds the checks a schema cannot
// express; the worker runs the same ones (dlt-worker's rest_api config
// module), and the shared corpus in workspace/testdata/rest_api keeps the two
// in step.

// restAPIOldShapeKeys are the top-level keys of the format before the
// RESTAPIConfig one. A config carrying any of them is refused with one message
// naming the move, never migrated: nothing stored in that shape is worth a
// converter, and a silent rewrite would hide what changed from the person who
// wrote the file.
var restAPIOldShapeKeys = []string{
	"base_url", "auth_method", "pagination", "params", "paginator",
	"primary_key", "write_disposition", "incremental",
}

// restAPIOldShapeMessage is the refusal for an old-shape config. The worker
// sends the same text, so a file edited by hand fails the same way in the
// Console and in a run.
func restAPIOldShapeMessage(keys string) string {
	return fmt.Sprintf("rest_api: this pipeline uses the old source_config format (top-level %s). "+
		"Move base_url to client.base_url, put auth under client.auth with {\"$secret\": \"<name>\"} references, "+
		"set a paginator under client.paginator, and move incremental under each resource's endpoint.incremental. "+
		"See docs/pipeline-sources.md.", keys)
}

// restAPIMergeStrategies are the merge strategies dlt can run against the
// workspace's Iceberg tables: cdc is excluded by dlt, delete-insert and scd2
// are not supported for Iceberg.
var restAPIMergeStrategies = map[string]bool{"upsert": true, "insert-only": true}

// restAPIPlaceholderRE matches dlt's {resources.<name>.<field>} path
// placeholder, the shorthand for a resolve param.
var restAPIPlaceholderRE = regexp.MustCompile(`\{resources\.([^.}]+)\.[^}]*\}`)

// validateRestAPISourceConfig checks a rest_api source_config the way a run
// will see it: the pipeline-level writeDisposition and mergeStrategy are what
// the worker injects as resource_defaults.write_disposition, so they decide
// which resources merge. Both may be empty (a connection test has no
// pipeline): then only a resource's own write_disposition counts.
func validateRestAPISourceConfig(raw json.RawMessage, writeDisposition, mergeStrategy string) error {
	if isEmptyJSON(raw) {
		return &ErrInvalidSourceConfig{Field: "source_config", Msg: "rest_api: sourceConfig is required"}
	}
	var doc any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return &ErrInvalidSourceConfig{Field: "source_config", Msg: fmt.Sprintf("rest_api: invalid sourceConfig JSON: %v", err)}
	}
	top, ok := doc.(map[string]any)
	if !ok {
		return &ErrInvalidSourceConfig{Field: "source_config", Msg: "rest_api: sourceConfig must be a JSON object"}
	}
	if err := checkRestAPIOldShape(top); err != nil {
		return err
	}
	if err := checkRestAPIPipelineDisposition(writeDisposition, mergeStrategy); err != nil {
		return err
	}
	if err := validateRestAPISchema(doc); err != nil {
		return err
	}
	return checkRestAPISemantics(top, writeDisposition)
}

// checkRestAPIOldShape names every old-format key present, in the order of
// restAPIOldShapeKeys, and blames the first — as the worker does.
func checkRestAPIOldShape(top map[string]any) error {
	var old []string
	for _, k := range restAPIOldShapeKeys {
		if _, ok := top[k]; ok {
			old = append(old, k)
		}
	}
	if len(old) == 0 {
		return nil
	}
	return &ErrInvalidSourceConfig{Field: old[0], Msg: restAPIOldShapeMessage(strings.Join(old, ", "))}
}

// checkRestAPIPipelineDisposition checks the pipeline-level values the worker
// injects, before injection: an unsupported strategy there would otherwise
// surface as an error on a field the person never wrote.
func checkRestAPIPipelineDisposition(writeDisposition, mergeStrategy string) error {
	switch writeDisposition {
	case "", "append", "replace", "merge":
	default:
		return &ErrInvalidSourceConfig{Field: "write_disposition", Msg: fmt.Sprintf("rest_api: write_disposition must be append, replace or merge; got %q", writeDisposition)}
	}
	if mergeStrategy != "" && !restAPIMergeStrategies[mergeStrategy] {
		return &ErrInvalidSourceConfig{Field: "merge_strategy", Msg: fmt.Sprintf("rest_api: merge_strategy must be upsert or insert-only on Iceberg tables; got %q", mergeStrategy)}
	}
	return nil
}

// restAPIEndpoint is an endpoint object — a resource's, or
// resource_defaults' — reduced to what the semantic checks read.
type restAPIEndpoint struct {
	prefix    string // "resources[i].endpoint" or "resource_defaults.endpoint"
	pathField string
	path      any
	params    map[string]any
	auth      map[string]any
}

func parseRestAPIEndpoint(v any, prefix string) *restAPIEndpoint {
	switch ep := v.(type) {
	case string:
		// dlt's shorthand: the endpoint is its path.
		return &restAPIEndpoint{prefix: prefix, pathField: prefix, path: ep}
	case map[string]any:
		e := &restAPIEndpoint{prefix: prefix, pathField: prefix + ".path", path: ep["path"]}
		e.params, _ = ep["params"].(map[string]any)
		e.auth, _ = ep["auth"].(map[string]any)
		return e
	}
	return nil
}

// restAPIResource is one resources[] entry reduced to what the semantic
// checks read. A bare string entry is dlt's shorthand: name = path.
type restAPIResource struct {
	name        string
	nameField   string // also where a name used as the path is blamed
	fieldPrefix string // "resources[i]"
	disposition any
	primaryKey  any
	endpoint    *restAPIEndpoint
}

func parseRestAPIResource(i int, v any) restAPIResource {
	r := restAPIResource{fieldPrefix: fmt.Sprintf("resources[%d]", i)}
	if s, ok := v.(string); ok {
		r.name, r.nameField = s, r.fieldPrefix
		return r
	}
	obj, _ := v.(map[string]any)
	r.name, _ = obj["name"].(string)
	r.nameField = r.fieldPrefix + ".name"
	r.disposition = obj["write_disposition"]
	r.primaryKey = obj["primary_key"]
	r.endpoint = parseRestAPIEndpoint(obj["endpoint"], r.fieldPrefix+".endpoint")
	return r
}

// restAPIRules is what the per-resource checks need from the whole config.
type restAPIRules struct {
	base             string
	tokenOrigins     map[string]bool // base_url's and client.auth's token URL's
	names            map[string]bool
	defaults         map[string]any
	writeDisposition string
}

// checkRestAPISemantics runs the checks a JSON Schema cannot express, on a
// config that already passed the schema, in the worker's order so both blame
// the same field first.
func checkRestAPISemantics(top map[string]any, writeDisposition string) error {
	client, _ := top["client"].(map[string]any)
	base, err := checkRestAPIURL(client["base_url"], "client.base_url")
	if err != nil {
		return err
	}
	rules := restAPIRules{base: base, tokenOrigins: map[string]bool{base: true}, writeDisposition: writeDisposition}
	if auth, ok := client["auth"].(map[string]any); ok {
		if tokenURL, present := auth["access_token_url"]; present {
			o, err := checkRestAPIURL(tokenURL, "client.auth.access_token_url")
			if err != nil {
				return err
			}
			rules.tokenOrigins[o] = true
		}
	}
	items, _ := top["resources"].([]any)
	resources := make([]restAPIResource, len(items))
	rules.names = make(map[string]bool, len(items))
	for i, v := range items {
		resources[i] = parseRestAPIResource(i, v)
	}
	if err := checkRestAPIUniqueNames(resources, rules.names); err != nil {
		return err
	}
	rules.defaults, _ = top["resource_defaults"].(map[string]any)
	for _, r := range resources {
		if err := rules.checkResource(r); err != nil {
			return err
		}
	}
	if ep := parseRestAPIEndpoint(rules.defaults["endpoint"], "resource_defaults.endpoint"); ep != nil {
		return rules.checkEndpoint(ep)
	}
	return nil
}

func (rules restAPIRules) checkResource(r restAPIResource) error {
	if err := checkRestAPIMergeKey(r, rules.defaults, rules.writeDisposition); err != nil {
		return err
	}
	// Without a path of its own, dlt requests the resource's name.
	if err := checkRestAPIPath(r.name, r.nameField, rules.base); err != nil {
		return err
	}
	if r.endpoint == nil {
		return nil
	}
	return rules.checkEndpoint(r.endpoint)
}

func (rules restAPIRules) checkEndpoint(ep *restAPIEndpoint) error {
	if err := checkRestAPIResolveTargets(ep, rules.names); err != nil {
		return err
	}
	if path, ok := ep.path.(string); ok {
		if err := checkRestAPIPath(path, ep.pathField, rules.base); err != nil {
			return err
		}
	}
	return rules.checkEndpointTokenURL(ep)
}

// checkEndpointTokenURL keeps an endpoint's own OAuth token URL on an origin
// the secrets were entered for: base_url's or client.auth's token URL's.
func (rules restAPIRules) checkEndpointTokenURL(ep *restAPIEndpoint) error {
	tokenURL, present := ep.auth["access_token_url"]
	if !present {
		return nil
	}
	field := ep.prefix + ".auth.access_token_url"
	o, err := checkRestAPIURL(tokenURL, field)
	if err != nil {
		return err
	}
	if !rules.tokenOrigins[o] {
		return &ErrInvalidSourceConfig{Field: field, Msg: "rest_api: " + field + " must be on client.base_url's origin or on client.auth's access_token_url origin"}
	}
	return nil
}

const restAPIUserinfoMessage = ` must not carry a user or password: put credentials in auth, as {"$secret": "<name>"} references`

// checkRestAPIURL requires an absolute http(s) URL of a public host with no
// surrounding whitespace and no user or password, and returns its origin. The value is
// never repeated in the message: a URL can carry a key in its query.
func checkRestAPIURL(v any, field string) (string, error) {
	s, _ := v.(string)
	o, ok := restAPIOrigin(s)
	if !ok || s != strings.TrimSpace(s) {
		return "", &ErrInvalidSourceConfig{Field: field, Msg: "rest_api: " + field + " must be an absolute http:// or https:// URL"}
	}
	if restAPIHasUserinfo(s) {
		return "", &ErrInvalidSourceConfig{Field: field, Msg: "rest_api: " + field + restAPIUserinfoMessage}
	}
	// The worker fetches it from inside the workspace (isPublicHTTPURL). An
	// absolute endpoint path must be on this origin (checkRestAPIPath), so it
	// needs no check of its own.
	if !isPublicHTTPURL(s) {
		return "", &ErrInvalidSourceConfig{Field: field, Msg: "rest_api: " + field + " must name a public host, not an address inside the workspace's own network"}
	}
	return o, nil
}

// checkRestAPIPath checks a path dlt will request. dlt treats it as absolute
// when Python's urlsplit finds a scheme in it — any scheme — and then sends
// the client's auth there, so such a path must be an http(s) URL on
// base_url's origin.
func checkRestAPIPath(path, field, base string) error {
	if path != strings.TrimSpace(path) || strings.ContainsFunc(path, func(r rune) bool { return r < 32 || r == 127 }) {
		return &ErrInvalidSourceConfig{Field: field, Msg: "rest_api: " + field + " must not contain control characters or end in whitespace"}
	}
	if !restAPIHasScheme(path) {
		return nil
	}
	if o, ok := restAPIOrigin(path); !ok || o != base {
		return &ErrInvalidSourceConfig{
			Field: field,
			Msg:   fmt.Sprintf("rest_api: %s is an absolute URL; an absolute path must be on client.base_url's origin (%s)", field, base),
		}
	}
	if restAPIHasUserinfo(path) {
		return &ErrInvalidSourceConfig{Field: field, Msg: "rest_api: " + field + restAPIUserinfoMessage}
	}
	return nil
}

// restAPIHasScheme reports whether Python's urlsplit would find a scheme:
// an ASCII letter, then letters, digits, "+", "-" or ".", then ":".
func restAPIHasScheme(s string) bool {
	scheme, _, ok := strings.Cut(s, ":")
	return ok && restAPISchemeRE.MatchString(scheme)
}

var restAPISchemeRE = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9+.-]*$`)

func restAPIHasUserinfo(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.User != nil
}

func checkRestAPIUniqueNames(resources []restAPIResource, names map[string]bool) error {
	for _, r := range resources {
		if names[r.name] {
			return &ErrInvalidSourceConfig{Field: r.nameField, Msg: fmt.Sprintf("rest_api: two resources are named %q; resource names must be unique", r.name)}
		}
		names[r.name] = true
	}
	return nil
}

// checkRestAPIResolveTargets requires every resolve param and every
// {resources.X.field} placeholder of an endpoint to name a resource of this
// config.
func checkRestAPIResolveTargets(ep *restAPIEndpoint, names map[string]bool) error {
	for _, name := range sortedKeys(ep.params) {
		binding, ok := ep.params[name].(map[string]any)
		if !ok || binding["type"] != "resolve" {
			continue
		}
		target, _ := binding["resource"].(string)
		if !names[target] {
			field := ep.prefix + ".params." + name + ".resource"
			return &ErrInvalidSourceConfig{
				Field: field,
				Msg:   fmt.Sprintf("rest_api: %s names resource %q, which this config does not define", field, target),
			}
		}
	}
	path, _ := ep.path.(string)
	for _, m := range restAPIPlaceholderRE.FindAllStringSubmatch(path, -1) {
		if !names[m[1]] {
			return &ErrInvalidSourceConfig{
				Field: ep.pathField,
				Msg:   fmt.Sprintf("rest_api: %s refers to resource %q, which this config does not define", ep.pathField, m[1]),
			}
		}
	}
	return nil
}

// checkRestAPIMergeKey requires a primary key on every resource that will
// merge: dlt cannot merge rows it cannot match.
func checkRestAPIMergeKey(r restAPIResource, defaults map[string]any, writeDisposition string) error {
	disposition := writeDisposition
	if d, ok := restAPIDisposition(r.disposition); ok {
		disposition = d
	}
	if disposition != "merge" {
		return nil
	}
	if !isEmptyPrimaryKey(r.primaryKey) || !isEmptyPrimaryKey(defaults["primary_key"]) {
		return nil
	}
	field := r.fieldPrefix + ".primary_key"
	return &ErrInvalidSourceConfig{
		Field: field,
		Msg:   fmt.Sprintf("rest_api: resource %q merges, so it needs a primary_key (on the resource or in resource_defaults)", r.name),
	}
}

// restAPIDisposition reads a write_disposition in either of dlt's forms: a
// string, or {"disposition": "merge", "strategy": ...}.
func restAPIDisposition(v any) (string, bool) {
	switch t := v.(type) {
	case string:
		return t, t != ""
	case map[string]any:
		d, ok := t["disposition"].(string)
		return d, ok && d != ""
	}
	return "", false
}

func isEmptyPrimaryKey(v any) bool {
	switch t := v.(type) {
	case nil:
		return true
	case string:
		return t == ""
	case []any:
		return len(t) == 0
	}
	return false
}

// restAPIOrigin returns the origin of an absolute http(s) URL: lowercase
// scheme://host[:port], the default port omitted. The worker computes the
// same string, and the stored credentials record it.
func restAPIOrigin(raw string) (string, bool) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "", false
	}
	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	if (scheme != "http" && scheme != "https") || host == "" {
		return "", false
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	port, ok := restAPIOriginPort(scheme, u.Port())
	if !ok {
		return "", false
	}
	return scheme + "://" + host + port, true
}

// restAPIOriginPort returns ":<port>", or "" for the scheme's default port.
func restAPIOriginPort(scheme, port string) (string, bool) {
	if port == "" || (scheme == "http" && port == "80") || (scheme == "https" && port == "443") {
		return "", true
	}
	if _, err := strconv.Atoi(port); err != nil {
		return "", false
	}
	return ":" + port, true
}

// restAPIConfigOrigins is the sorted set of origins a config sends its secrets
// to, as far as a save can know: the base URL's, and client.auth's OAuth
// token URL's when there is one. An endpoint's own token URL must be on one
// of these (checkEndpointTokenURL). URLs known only during a run are not in
// it (docs/pipeline-sources.md, "Known limits").
func restAPIConfigOrigins(top map[string]any) []string {
	set := map[string]bool{}
	client, _ := top["client"].(map[string]any)
	if base, ok := client["base_url"].(string); ok {
		if o, ok := restAPIOrigin(base); ok {
			set[o] = true
		}
	}
	if auth, ok := client["auth"].(map[string]any); ok {
		if tokenURL, ok := auth["access_token_url"].(string); ok {
			if o, ok := restAPIOrigin(tokenURL); ok {
				set[o] = true
			}
		}
	}
	return sortedKeys(set)
}

// RestAPISecretNames returns the secret names a rest_api source_config
// references, sorted; none for a config that is not a JSON object.
func RestAPISecretNames(config json.RawMessage) []string {
	var doc any
	if err := json.Unmarshal(config, &doc); err != nil {
		return nil
	}
	return restAPISecretRefs(doc)
}

// RestAPIConfigOrigins returns the origins a rest_api source_config sends its
// secrets to (client.base_url and client.auth.access_token_url), sorted.
func RestAPIConfigOrigins(config json.RawMessage) []string {
	var doc map[string]any
	if err := json.Unmarshal(config, &doc); err != nil {
		return nil
	}
	return restAPIConfigOrigins(doc)
}

// restAPISecretRefs collects the names of every {"$secret": "<name>"} object
// anywhere in a config, sorted and de-duplicated.
func restAPISecretRefs(v any) []string {
	set := map[string]bool{}
	collectRestAPISecretRefs(v, set)
	out := make([]string, 0, len(set))
	for n := range set {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

func collectRestAPISecretRefs(v any, set map[string]bool) {
	switch t := v.(type) {
	case map[string]any:
		if name, ok := restAPISecretRefName(t); ok {
			set[name] = true
			return
		}
		for _, val := range t {
			collectRestAPISecretRefs(val, set)
		}
	case []any:
		for _, val := range t {
			collectRestAPISecretRefs(val, set)
		}
	}
}

// restAPISecretRefName reports whether obj is a secret reference — exactly
// one key, "$secret", with a string value — and returns the name.
func restAPISecretRefName(obj map[string]any) (string, bool) {
	if len(obj) != 1 {
		return "", false
	}
	name, ok := obj["$secret"].(string)
	return name, ok
}
