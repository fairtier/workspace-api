package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
)

// A result may gain fields in a later release, and a client checks results
// against the tools/list it fetched when its session began: no output schema
// may close an object (additionalProperties: false), anywhere in it, or a
// session older than the release fails every call of that tool. Input
// schemas stay closed, and the check makes sure that is still the case, so
// the walk is known to find what it looks for.
func TestMCP_OutputSchemasStayOpen(t *testing.T) {
	env := newTestEnv(t)
	res, err := env.connect(t, env.oauth("customer-acme/alice", "workspace:write")).ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Tools) != len(readTools)+len(writeTools) {
		t.Fatalf("tools/list has %d tools, want every one (%d)", len(res.Tools), len(readTools)+len(writeTools))
	}
	closedInputs := 0
	for _, tool := range res.Tools {
		if tool.OutputSchema == nil {
			t.Errorf("%s: no output schema", tool.Name)
			continue
		}
		for _, path := range closedObjects(t, tool.OutputSchema, "outputSchema") {
			t.Errorf("%s: %s is additionalProperties: false", tool.Name, path)
		}
		if len(closedObjects(t, tool.InputSchema, "inputSchema")) > 0 {
			closedInputs++
		}
	}
	if closedInputs == 0 {
		t.Error("no input schema is closed: the walk finds nothing, or inputs were opened too")
	}
}

// closedObjects lists the paths in a schema whose additionalProperties is
// false.
func closedObjects(t *testing.T, schema any, root string) []string {
	t.Helper()
	raw, err := json.Marshal(schema)
	if err != nil {
		t.Fatal(err)
	}
	var tree any
	if err := json.Unmarshal(raw, &tree); err != nil {
		t.Fatal(err)
	}
	var out []string
	var walk func(v any, path string)
	walk = func(v any, path string) {
		switch n := v.(type) {
		case map[string]any:
			if ap, ok := n["additionalProperties"].(bool); ok && !ap {
				out = append(out, path)
			}
			for k, c := range n {
				walk(c, path+"."+k)
			}
		case []any:
			for i, c := range n {
				walk(c, fmt.Sprintf("%s[%d]", path, i))
			}
		}
	}
	walk(tree, root)
	return out
}
