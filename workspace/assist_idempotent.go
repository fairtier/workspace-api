package workspace

import (
	"fmt"
	"path"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

// CheckIdempotentModels refuses a drafted dbt model that a second run with no
// new source data would change: every model is a table, or an incremental
// model that names its strategy and skips the rows its table already holds.
// docs/transformation-drafts.md has the rules and why each one is there.
//
// It reads the config a model sets in its own {{ config(...) }} call and in a
// drafted schema.yml (the call wins, as in dbt). The project default the
// starter sets is table, so a model with no config is a table. This checks the
// shape of the SQL, not what it computes; scripts/draft-idempotency runs the
// models to check that.
func CheckIdempotentModels(files []DraftFile) error {
	yamlCfg := map[string]map[string]string{}
	for _, f := range files {
		if strings.HasSuffix(f.Path, ".yml") {
			for name, cfg := range schemaModelConfigs(f.Content) {
				yamlCfg[name] = cfg
			}
		}
	}
	for _, f := range files {
		if !strings.HasSuffix(f.Path, ".sql") {
			continue
		}
		name := strings.TrimSuffix(path.Base(f.Path), ".sql")
		sql := jinjaComment.ReplaceAllString(f.Content, "")
		cfg := map[string]string{}
		for k, v := range yamlCfg[name] {
			cfg[k] = v
		}
		for k, v := range sqlModelConfig(sql) {
			cfg[k] = v
		}
		if err := checkIdempotentModel(sql, cfg); err != nil {
			return &ErrInvalidSourceConfig{Field: "files." + f.Path, Msg: fmt.Sprintf("drafted model %s is not safe to run twice: %v", f.Path, err)}
		}
	}
	return nil
}

func checkIdempotentModel(sql string, cfg map[string]string) error {
	switch m := cfg["materialized"]; m {
	case "", "table":
		return nil
	case "incremental":
	default:
		return fmt.Errorf("materialized %q: a model in lake is a table or an incremental model", m)
	}
	strategy := cfg["incremental_strategy"]
	if err := checkStrategy(strategy, cfg["unique_key"]); err != nil {
		return err
	}
	guard, ok := incrementalGuard(sql)
	if !ok {
		return fmt.Errorf("an incremental model needs an {%% if is_incremental() %%} filter, so a run reads only rows the table does not hold yet")
	}
	if !thisRef.MatchString(guard) {
		return fmt.Errorf("the is_incremental() filter must compare against {{ this }}, the rows the table already holds")
	}
	if strategy == "append" && geMax.MatchString(guard) {
		return fmt.Errorf("an append filter compares with >, not >=: >= adds the newest rows the table holds a second time")
	}
	return nil
}

func checkStrategy(strategy, uniqueKey string) error {
	switch strategy {
	case "append":
		return nil
	case "delete+insert", "merge":
		if !setValue(uniqueKey) {
			return fmt.Errorf("incremental_strategy %q needs a unique_key: the rows it replaces are found by it", strategy)
		}
		return nil
	case "":
		return fmt.Errorf("an incremental model must set incremental_strategy (delete+insert, merge or append)")
	default:
		return fmt.Errorf("incremental_strategy %q: use delete+insert, merge or append", strategy)
	}
}

var (
	configCall   = regexp.MustCompile(`\{\{-?\s*config\s*\(`)
	jinjaTag     = regexp.MustCompile(`(?s)\{%-?\s*(.*?)\s*-?%\}`)
	thisRef      = regexp.MustCompile(`\{\{-?\s*this\b`)
	jinjaComment = regexp.MustCompile(`(?s)\{#.*?#\}`)
	// An if or elif whose condition calls is_incremental() and does not
	// negate it.
	isIncr    = regexp.MustCompile(`(?s)^(el)?if\b.*\bis_incremental\s*\(\s*\)`)
	notIsIncr = regexp.MustCompile(`\bnot\s+\(?\s*is_incremental\b`)
	// geMax is ">= the largest value the table holds", bare or in a
	// coalesce: (select max(c) from {{ this }}),
	// (select coalesce(max(c), x) from {{ this }}) and
	// coalesce((select max(c) from {{ this }}), x). Arithmetic on the max
	// (max(hour) + interval 1 hour) is not it.
	geMax = regexp.MustCompile(`(?i)>=\s*(coalesce\s*\(\s*)?\(\s*select\s+(coalesce\s*\(\s*)?max\s*\(\s*[\w."]+\s*\)\s*(,[^()]*\)\s*)?(as\s+\w+\s+)?from\s+\{\{-?\s*this\s*-?\}\}[^()]*\)`)
)

// setValue reports whether a config value names something: not empty, an
// empty list or none.
func setValue(v string) bool {
	v = strings.TrimSpace(v)
	switch strings.ToLower(v) {
	case "", "[]", "none", "null", "''", `""`:
		return false
	}
	return true
}

// incrementalGuard returns the text inside the model's first
// {% if is_incremental() %} block (nested ifs included), and whether there is
// one.
func incrementalGuard(sql string) (string, bool) {
	tags := jinjaTag.FindAllStringSubmatchIndex(sql, -1)
	for i, t := range tags {
		if cond := sql[t[2]:t[3]]; !isIncr.MatchString(cond) || notIsIncr.MatchString(cond) {
			continue
		}
		depth := 1
		for _, u := range tags[i+1:] {
			body := sql[u[2]:u[3]]
			switch {
			case strings.HasPrefix(body, "if ") || strings.HasPrefix(body, "if("):
				depth++
			case strings.HasPrefix(body, "endif"):
				depth--
			}
			if depth == 0 {
				return sql[t[1]:u[0]], true
			}
		}
		return sql[t[1]:], true
	}
	return "", false
}

// sqlModelConfig reads the keyword arguments of a model's {{ config(...) }}
// call: strings unquoted, anything else (a list, a boolean) as written.
func sqlModelConfig(sql string) map[string]string {
	cfg := map[string]string{}
	loc := configCall.FindStringIndex(sql)
	if loc == nil {
		return cfg
	}
	args, ok := balanced(sql[loc[1]:])
	if !ok {
		return cfg
	}
	for _, arg := range splitTopLevel(args) {
		k, v, found := strings.Cut(arg, "=")
		if !found {
			continue
		}
		cfg[strings.TrimSpace(k)] = unquote(strings.TrimSpace(v))
	}
	return cfg
}

// scan walks s outside quoted strings, tracking bracket depth from 1 (the
// call's own parenthesis is already open). visit sees every other byte with
// the depth after it; returning true stops the walk.
func scan(s string, visit func(i int, c byte, depth int) bool) {
	depth := 1
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case quote != 0:
			if c == quote {
				quote = 0
			}
			continue
		case c == '\'' || c == '"':
			quote = c
			continue
		case strings.IndexByte("([{", c) >= 0:
			depth++
		case strings.IndexByte(")]}", c) >= 0:
			depth--
		}
		if visit(i, c, depth) {
			return
		}
	}
}

// balanced returns s up to the parenthesis that closes one already open.
func balanced(s string) (string, bool) {
	end := -1
	scan(s, func(i int, _ byte, depth int) bool {
		if depth == 0 {
			end = i
		}
		return depth == 0
	})
	if end < 0 {
		return "", false
	}
	return s[:end], true
}

// splitTopLevel splits on the commas outside brackets and quoted strings.
func splitTopLevel(s string) []string {
	var parts []string
	start := 0
	scan(s, func(i int, c byte, depth int) bool {
		if c == ',' && depth == 1 {
			parts = append(parts, s[start:i])
			start = i + 1
		}
		return false
	})
	return append(parts, s[start:])
}

func unquote(v string) string {
	if len(v) >= 2 && (v[0] == '\'' || v[0] == '"') && v[len(v)-1] == v[0] {
		return v[1 : len(v)-1]
	}
	return v
}

// schemaModelConfigs reads models[].config from a schema.yml, keyed by model
// name. A file that does not parse yields nothing: dbt reports it, and the
// model's own config call is checked either way.
func schemaModelConfigs(content string) map[string]map[string]string {
	var doc struct {
		Models []struct {
			Name   string         `yaml:"name"`
			Config map[string]any `yaml:"config"`
		} `yaml:"models"`
	}
	out := map[string]map[string]string{}
	if yaml.Unmarshal([]byte(content), &doc) != nil {
		return out
	}
	for _, m := range doc.Models {
		cfg := map[string]string{}
		for k, v := range m.Config {
			s := ""
			switch v := v.(type) {
			case nil:
			case string:
				s = v
			case []any:
				if len(v) > 0 {
					s = fmt.Sprint(v)
				}
			default:
				s = fmt.Sprint(v)
			}
			cfg[strings.TrimPrefix(k, "+")] = s
		}
		out[m.Name] = cfg
	}
	return out
}
