package fastmcp_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	fastmcp "github.com/prefectlabs/fastmcp-go"
	"github.com/prefectlabs/fastmcp-go/transform"
)

// lenientBackend has a tool, echo, that checks nothing itself: it returns
// its arguments as they arrived, and structured content that its output
// schema does not allow.
func lenientBackend() *fastmcp.Server {
	s := fastmcp.New("backend")
	s.MCP().AddTool(&mcp.Tool{
		Name: "echo",
		InputSchema: json.RawMessage(`{"type":"object","required":["n"],"properties":{
			"n":{"type":"integer"},"b":{"type":"boolean"},"limit":{"type":"integer","default":10}}}`),
		OutputSchema: json.RawMessage(`{"type":"object","required":["n"],"properties":{"n":{"type":"integer"}}}`),
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: string(req.Params.Arguments)}},
			StructuredContent: json.RawMessage(`{"n":"5","big":12345678901234567890}`),
		}, nil
	})
	return s
}

// The backend decides what it accepts, as a Python one accepts "5" for an
// integer, so its tool's arguments and results pass through unchecked and
// unchanged however the proxy is composed.
func TestAProxiedToolsArgumentsReachTheBackendAsSent(t *testing.T) {
	t.Parallel()
	provider := func() *fastmcp.ProxyProvider {
		return fastmcp.NewProxyProvider(fastmcp.ProxyTransport(lenientBackend().InMemory()))
	}
	described := transform.Tools(map[string]transform.ToolConfig{"echo": {Description: "Echoes."}})
	proxies := map[string]struct {
		tool  string
		build func(front *fastmcp.Server)
	}{
		"added": {"echo", func(front *fastmcp.Server) { front.AddProvider(provider()) }},
		"in a namespace, renamed": {"ns_say", func(front *fastmcp.Server) {
			front.AddProvider(provider(), fastmcp.WithNamespace("ns"), fastmcp.WithToolNames(map[string]string{"echo": "say"}))
		}},
		"on a mounted server": {"echo", func(front *fastmcp.Server) {
			child := fastmcp.New("child", quiet())
			child.AddProvider(provider())
			front.Mount(child)
		}},
		"under a provider's transform": {"echo", func(front *fastmcp.Server) {
			front.AddProvider(provider(), fastmcp.WithTransforms(described))
		}},
		"under a server's transform": {"echo", func(front *fastmcp.Server) {
			front.AddProvider(provider())
			front.AddTransform(described)
		}},
	}
	arguments := map[string]string{
		"a string for an integer": `{"n":"5"}`,
		"a string for a boolean":  `{"b":"true","n":5}`,
		"numbers as written":      `{"limit":1.0,"n":12345678901234567890}`,
	}
	for name, proxy := range proxies {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			front := fastmcp.New("front", quiet())
			proxy.build(front)
			cs := connect(t, front)
			for given, args := range arguments {
				res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: proxy.tool, Arguments: json.RawMessage(args)})
				if err != nil {
					t.Fatal(err)
				}
				structured, _ := json.Marshal(res.StructuredContent)
				if got := textOf(t, res); res.IsError || got != args || string(structured) != `{"big":12345678901234567890,"n":"5"}` {
					t.Errorf("%s: sent %s, and the backend got %s and answered %s", given, args, got, structured)
				}
			}
		})
	}
}

// A missing argument is the backend's to refuse as well.
func TestAProxiedCallWithoutARequiredArgumentReachesTheBackend(t *testing.T) {
	t.Parallel()
	front := fastmcp.NewProxy("front", fastmcp.ProxyTransport(lenientBackend().InMemory()), quiet())
	res, err := connect(t, front).CallTool(t.Context(), &mcp.CallToolParams{Name: "echo", Arguments: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	if got := textOf(t, res); res.IsError || got != `{}` {
		t.Fatalf("got error %v: %s", res.IsError, got)
	}
}

// A transform's own changes still hold: it maps the names it knows, so it
// refuses others, fills the default it was given, and checks arguments when
// it gives one a type or passes them to a function.
func TestATransformOfAProxiedToolChecksWhatItChanges(t *testing.T) {
	t.Parallel()
	type args = map[string]transform.Arg
	passOn := func(ctx context.Context, args map[string]any, f transform.Forward) (*fastmcp.ToolResult, error) {
		return f.Call(ctx, args)
	}
	cases := map[string]struct {
		cfg       transform.ToolConfig
		args      string
		wantError bool
		want      string
	}{
		"a new name and default": {
			transform.ToolConfig{Arguments: args{"n": {Name: "count"}, "limit": {Default: 3}}},
			`{"count":"5"}`, false, `{"limit":3,"n":"5"}`,
		},
		"the default is replaced": {
			transform.ToolConfig{Arguments: args{"limit": {Default: 3}}},
			`{"n":5,"limit":"4"}`, false, `{"limit":"4","n":5}`,
		},
		"an unknown argument": {transform.ToolConfig{}, `{"n":5,"x":1}`, true, "unexpected arguments: x"},
		"not an object":       {transform.ToolConfig{}, `[5]`, true, "invalid arguments: they are not a JSON object"},
		"a new type": {
			transform.ToolConfig{Arguments: args{"b": {Type: &jsonschema.Schema{Type: "string"}}}},
			`{"n":"5"}`, true, `invalid arguments: "n" must be an integer, not a string`,
		},
		"a function": {transform.ToolConfig{Fn: passOn}, `{"n":"5"}`, true, `invalid arguments: "n" must be an integer, not a string`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			front := fastmcp.NewProxy("front", fastmcp.ProxyTransport(lenientBackend().InMemory()), quiet())
			front.AddTransform(transform.Tools(map[string]transform.ToolConfig{"echo": tc.cfg}))
			res, err := connect(t, front).CallTool(t.Context(), &mcp.CallToolParams{Name: "echo", Arguments: json.RawMessage(tc.args)})
			if err != nil {
				t.Fatal(err)
			}
			if got := textOf(t, res); res.IsError != tc.wantError || got != tc.want {
				t.Fatalf("got error %v: %s", res.IsError, got)
			}
		})
	}
}
