package middleware

import (
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestIndexRefreshesAnEntryWrittenTwice(t *testing.T) {
	t.Parallel()
	x := newEntryIndex(2)
	a, b, c := indexedKey{"c", "a"}, indexedKey{"c", "b"}, indexedKey{"c", "c"}
	x.add(a)
	x.add(b)
	x.add(a)
	if got := x.add(c); len(got) != 1 || got[0] != b {
		t.Fatalf("evicted %v, want only %v", got, b)
	}
}

func TestVersionSelectorsAreCanonical(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		meta mcp.Meta
		want string
	}{
		"none":        {nil, ""},
		"no version":  {mcp.Meta{"fastmcp": map[string]any{}}, ""},
		"null":        {mcp.Meta{"fastmcp": map[string]any{"version": nil}}, ""},
		"string":      {mcp.Meta{"fastmcp": map[string]any{"version": "1"}}, `"1"`},
		"range order": {mcp.Meta{"fastmcp": map[string]any{"version": map[string]any{"lt": "3", "gte": "1"}}}, `{"gte":"1","lt":"3"}`},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if got := versionSelector(c.meta); got != c.want {
				t.Fatalf("got %q, want %q", got, c.want)
			}
		})
	}
}

func TestCanonicalArgumentsRefuseWhatIsNotJSON(t *testing.T) {
	t.Parallel()
	for raw, want := range map[string]bool{"": true, "  ": true, `{"a":1}`: true, `{`: false} {
		if _, ok := canonicalArguments([]byte(raw)); ok != want {
			t.Errorf("%q: got %v", raw, ok)
		}
	}
}

func TestCanonicalJSONFallsBackForAValueThatDoesNotEncode(t *testing.T) {
	t.Parallel()
	if got := canonicalJSON(func() {}); got == "" {
		t.Fatal("empty")
	}
}
