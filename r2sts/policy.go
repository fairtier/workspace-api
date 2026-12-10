package r2sts

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
)

// errBadPolicy is the one answer to every policy that is not understood
// completely, or asks for something outside the warehouse.
var errBadPolicy = errors.New("the session policy is missing, not understood, or asks for more than one table location in this warehouse")

// reserved are the directories next to the tables that no temporary key may
// open: uploaded files, and the backups of the workspace itself. A warehouse
// without a key prefix shares the bucket's root with them. Whatever else starts
// writing to the bucket outside the tables belongs here.
var reserved = []string{"backups", "uploads"}

// dltInternal starts the names of the directories dlt keeps its load history,
// schemas and pipeline state in. They are next to a dataset's tables and are
// not tables of the catalog.
const dltInternal = "_dlt_"

// objectActions says what each S3 action on objects is in R2's terms. R2 has no
// object versions, so GetObjectVersion adds nothing. Copying is left out: what
// it may read from is not documented for a key limited to a path.
var objectActions = map[string][]string{
	"s3:GetObject":                {"GetObject", "HeadObject"},
	"s3:GetObjectVersion":         nil,
	"s3:PutObject":                {"PutObject", "CreateMultipartUpload", "UploadPart", "CompleteMultipartUpload"},
	"s3:DeleteObject":             {"DeleteObject", "DeleteObjects"},
	"s3:AbortMultipartUpload":     {"AbortMultipartUpload"},
	"s3:ListMultipartUploadParts": {"ListParts"},
}

// bucketActions is what the two statements about the bucket stand for. R2 limits
// listing to the key's path, as the policy's condition does.
var bucketActions = []string{"GetBucketLocation", "ListObjectsV1", "ListObjectsV2"}

// grant is what a policy asks for, and all a temporary key may do.
type grant struct {
	prefix  string // ends with "/"
	actions []string
}

// scope is where the warehouse's tables are.
type scope struct {
	bucket   string
	prefixes []string // without slashes at the ends; "" is the bucket's root
}

// parsePolicy turns a session policy of Lakekeeper into a grant.
//
// It does not interpret IAM. It reads the location and the actions out of the
// first statement, writes down the complete policy Lakekeeper sends for exactly
// these, and refuses unless the two are the same. An extra statement, a
// condition, a wildcard or a key nobody expected is therefore refused without a
// rule for it.
func (s scope) parsePolicy(raw string) (grant, error) {
	var got any
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		return grant{}, errBadPolicy
	}
	pattern, names, ok := firstStatement(raw)
	if !ok {
		return grant{}, errBadPolicy
	}
	escaped, ok := strings.CutPrefix(pattern, "arn:aws:s3:::"+s.bucket+"/")
	if !ok || !slices.ContainsFunc(knownPolicies(s.bucket, escaped, names), func(want any) bool {
		return reflect.DeepEqual(got, want)
	}) {
		return grant{}, errBadPolicy
	}
	prefix, ok := unescapeGlob(escaped)
	if !ok || !s.contains(prefix) {
		return grant{}, errBadPolicy
	}
	actions, ok := r2Actions(names)
	if !ok {
		return grant{}, errBadPolicy
	}
	return grant{prefix: prefix, actions: actions}, nil
}

// firstStatement returns the location (without the trailing "*") and the actions
// the first statement names.
func firstStatement(raw string) (pattern string, actions []string, ok bool) {
	var p struct {
		Statement []struct {
			Action   json.RawMessage
			Resource json.RawMessage
		}
	}
	if err := json.Unmarshal([]byte(raw), &p); err != nil || len(p.Statement) == 0 {
		return "", nil, false
	}
	first := p.Statement[0]
	if err := json.Unmarshal(first.Action, &actions); err != nil || len(actions) == 0 {
		return "", nil, false
	}
	var resources []string
	if err := json.Unmarshal(first.Resource, &resources); err == nil && len(resources) > 0 {
		return resources[0], actions, true
	}
	if err := json.Unmarshal(first.Resource, &pattern); err != nil {
		return "", nil, false
	}
	pattern, ok = strings.CutSuffix(pattern, "*")
	return pattern, actions, ok
}

// knownPolicies writes out the policies Lakekeeper sends for one location:
// 0.12 names the location twice, 0.15 once.
func knownPolicies(bucket, escaped string, actions []string) []any {
	arn := "arn:aws:s3:::" + bucket
	object := arn + "/" + escaped
	policy := func(resource any) any {
		return roundTrip(map[string]any{
			"Version": "2012-10-17",
			"Statement": []any{
				map[string]any{"Sid": "TableAccess", "Effect": "Allow", "Action": actions, "Resource": resource},
				map[string]any{
					"Sid": "ListBucketForFolder", "Effect": "Allow", "Action": "s3:ListBucket", "Resource": arn,
					"Condition": map[string]any{"StringLike": map[string]any{"s3:prefix": escaped + "*"}},
				},
				map[string]any{"Sid": "GetBucketLocation", "Effect": "Allow", "Action": "s3:GetBucketLocation", "Resource": arn},
			},
		})
	}
	return []any{policy([]string{object, object + "*"}), policy(object + "*")}
}

// roundTrip gives v the types json.Unmarshal produces, so that it compares equal
// to a decoded document.
func roundTrip(v any) any {
	b, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		return nil
	}
	return out
}

// unescapeGlob reverses how Lakekeeper writes a literal "*", "?" or "$". A bare
// one is a wildcard or a variable, and refused.
func unescapeGlob(s string) (string, bool) {
	var b strings.Builder
	for s != "" {
		i := strings.IndexAny(s, "*?$")
		if i < 0 {
			b.WriteString(s)
			break
		}
		b.WriteString(s[:i])
		s = s[i:]
		if len(s) < 4 || s[:2] != "${" || s[3] != '}' || !strings.ContainsRune("*?$", rune(s[2])) {
			return "", false
		}
		b.WriteByte(s[2])
		s = s[4:]
	}
	return b.String(), true
}

// contains reports whether prefix is a directory below one of the warehouses'
// prefixes. Every configured prefix can refuse it: prefixes may lie inside each
// other, and what is a table's place for one can be a whole warehouse, or its
// uploads, for another.
func (s scope) contains(prefix string) bool {
	path, ok := strings.CutSuffix(prefix, "/")
	if !ok || !plainPath(path) || isReserved(path) {
		return false
	}
	allowed := false
	for _, p := range s.prefixes {
		if p == "" { // the root: its reserved directories are refused above
			allowed = true
			continue
		}
		if strings.HasPrefix(p+"/", prefix) {
			return false // the prefix itself, or a directory around it
		}
		if below, ok := strings.CutPrefix(path, p+"/"); ok {
			if isReserved(below) {
				return false
			}
			allowed = true
		}
	}
	return allowed
}

// plainPath refuses what two programs could read differently, and dlt's own
// directories.
func plainPath(path string) bool {
	odd := func(r rune) bool { return r < ' ' || r == 0x7f || r == '\\' || r == '\uFFFD' }
	noTable := func(segment string) bool {
		return segment == "" || segment == "." || segment == ".." || strings.HasPrefix(segment, dltInternal)
	}
	return !strings.ContainsFunc(path, odd) && !slices.ContainsFunc(strings.Split(path, "/"), noTable)
}

func isReserved(path string) bool {
	first, _, _ := strings.Cut(path, "/")
	return slices.Contains(reserved, first)
}

func r2Actions(names []string) ([]string, bool) {
	out := slices.Clone(bucketActions)
	for _, name := range names {
		mapped, known := objectActions[name]
		if !known {
			return nil, false
		}
		out = append(out, mapped...)
	}
	slices.Sort(out)
	return slices.Compact(out), true
}
