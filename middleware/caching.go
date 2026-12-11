package middleware

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	fastmcp "github.com/prefectlabs/fastmcp-go"
	"github.com/prefectlabs/fastmcp-go/store"
)

const (
	defaultListTTL    = 5 * time.Minute
	defaultContentTTL = time.Hour
	defaultItemSize   = 1 << 20
	defaultMaxEntries = 10_000
)

// CacheSettings configures the caching of one method.
type CacheSettings struct {
	// TTL is how long a response is served from the cache. Zero means
	// the default: 5 minutes for lists, 1 hour for the other methods.
	TTL time.Duration
	// Disabled turns caching off for the method.
	Disabled bool
}

// CallToolCacheSettings configures the caching of tools/call.
type CallToolCacheSettings struct {
	CacheSettings
	// IncludedTools, when not empty, limits caching to the tools it
	// names.
	IncludedTools []string
	// ExcludedTools names tools whose results are never cached.
	ExcludedTools []string
}

// ResponseCachingOptions configures [ResponseCachingMiddleware]. The zero
// value is Python FastMCP's defaults, with limits it does not have.
type ResponseCachingOptions struct {
	// Store holds the cached responses, in the collections tools/list,
	// resources/list, prompts/list, resources/read, prompts/get, and
	// tools/call. Nil means a new in-memory store. Give each server its
	// own store, or its own [ResponseCachingOptions.Partition]: two
	// servers that share a store would serve each other's responses.
	Store store.Store
	// ListTools, ListResources, and ListPrompts configure the list
	// methods.
	ListTools, ListResources, ListPrompts CacheSettings
	// ReadResource and GetPrompt configure resources/read and
	// prompts/get.
	ReadResource, GetPrompt CacheSettings
	// CallTool configures tools/call.
	CallTool CallToolCacheSettings
	// MaxItemSize is the most bytes of JSON a response may have and be
	// cached; a larger one is returned without being stored. Zero means
	// 1 MiB, and a negative value means no limit.
	MaxItemSize int
	// MaxEntries is the most entries this middleware keeps in the store.
	// When a write passes it, the oldest entries are deleted. Zero means
	// 10,000, and a negative value means no limit. Entries that another
	// process, or an earlier run of this one, wrote to a shared store
	// are not counted, and leave the store when their TTL ends.
	MaxEntries int
	// Partition, when set, returns a name that splits the cache further
	// than the caller does, for a response that depends on more than the
	// caller and the arguments, such as a tenant that a header names.
	Partition func(ctx context.Context) string
	// Live, when set, reports whether a resource must be read each time.
	// The default is true for every skill:// URI, whose files are read
	// from disk.
	Live func(uri string) bool
}

// CacheStatistics counts what the cache did for one method.
type CacheStatistics struct {
	// Hits is how many requests the cache answered, and Misses how many
	// it did not. A store that fails to read counts as a miss.
	Hits, Misses uint64
	// Puts is how many responses it stored.
	Puts uint64
}

// ResponseCachingStatistics holds the statistics of each method.
type ResponseCachingStatistics struct {
	ListTools, ListResources, ListPrompts CacheStatistics
	ReadResource, GetPrompt, CallTool     CacheStatistics
}

// ResponseCachingMiddleware answers repeated requests from a
// [store.Store] for as long as their TTL lasts. It caches tools/call,
// resources/read, prompts/get, tools/list, resources/list, and
// prompts/list, as Python FastMCP's ResponseCachingMiddleware does.
//
// An entry belongs to one caller: the key holds the caller's access
// token and its client ID, issuer, and subject, and requests without a
// token share one entry. It also holds the server's
// [fastmcp.ChangeGeneration], so a change to what callers see, such as
// [fastmcp.Server.Disable], a component added or removed, or a rule a
// caller set with [fastmcp.EnableComponents], makes the next request a
// miss. A request that selects a version in _meta.fastmcp.version, or has
// other arguments, has its own entry.
//
// A response that is an error, a tool result with isError set, a result
// that asks the client for input, the request that answers one, and a
// result of another type, such as a task, is never stored. A store that
// fails to read or write counts as a miss: the request runs and its
// response is returned. A hit is a copy decoded from the store, so what
// a handler returned as a Go value is not what a hit holds, and
// middleware that expects the original values should not run
// after this one.
//
// Add it after the middleware whose results it should keep: a
// middleware added after it, such as [ToolInjectionMiddleware], runs
// only on a miss.
type ResponseCachingMiddleware struct {
	fastmcp.BaseMiddleware
	store     store.Store
	index     *entryIndex
	maxItem   int
	partition func(context.Context) string
	live      func(string) bool
	call      CallToolCacheSettings

	listTools, listResources, listPrompts *cacheArea
	readResource, getPrompt, callTool     *cacheArea
}

// cacheArea is the cache of one method: a collection of the store, a TTL,
// and counters.
type cacheArea struct {
	collection   string
	ttl          time.Duration
	disabled     bool
	hits, misses atomic.Uint64
	puts         atomic.Uint64
}

func (a *cacheArea) statistics() CacheStatistics {
	return CacheStatistics{Hits: a.hits.Load(), Misses: a.misses.Load(), Puts: a.puts.Load()}
}

func newCacheArea(collection string, s CacheSettings, defaultTTL time.Duration) *cacheArea {
	if s.TTL < 0 {
		panic("middleware: NewResponseCachingMiddleware: a TTL must not be negative")
	}
	if s.TTL == 0 {
		s.TTL = defaultTTL
	}
	return &cacheArea{collection: collection, ttl: s.TTL, disabled: s.Disabled}
}

// NewResponseCachingMiddleware returns a [ResponseCachingMiddleware]
// configured by opts. It panics when a TTL is negative.
func NewResponseCachingMiddleware(opts ResponseCachingOptions) *ResponseCachingMiddleware {
	st := opts.Store
	if st == nil {
		st = store.NewMemory()
	}
	maxItem, maxEntries := limitOrDefault(opts.MaxItemSize, defaultItemSize), limitOrDefault(opts.MaxEntries, defaultMaxEntries)
	live := opts.Live
	if live == nil {
		live = func(uri string) bool { return strings.HasPrefix(uri, "skill://") }
	}
	return &ResponseCachingMiddleware{
		store:         st,
		index:         newEntryIndex(maxEntries),
		maxItem:       maxItem,
		partition:     opts.Partition,
		live:          live,
		call:          opts.CallTool,
		listTools:     newCacheArea("tools/list", opts.ListTools, defaultListTTL),
		listResources: newCacheArea("resources/list", opts.ListResources, defaultListTTL),
		listPrompts:   newCacheArea("prompts/list", opts.ListPrompts, defaultListTTL),
		readResource:  newCacheArea("resources/read", opts.ReadResource, defaultContentTTL),
		getPrompt:     newCacheArea("prompts/get", opts.GetPrompt, defaultContentTTL),
		callTool:      newCacheArea("tools/call", opts.CallTool.CacheSettings, defaultContentTTL),
	}
}

// limitOrDefault returns def for zero, and 0, which means no limit, for a
// negative n.
func limitOrDefault(n, def int) int {
	switch {
	case n == 0:
		return def
	case n < 0:
		return 0
	}
	return n
}

// Statistics returns what the cache has done since it was built.
func (m *ResponseCachingMiddleware) Statistics() ResponseCachingStatistics {
	return ResponseCachingStatistics{
		ListTools: m.listTools.statistics(), ListResources: m.listResources.statistics(),
		ListPrompts: m.listPrompts.statistics(), ReadResource: m.readResource.statistics(),
		GetPrompt: m.getPrompt.statistics(), CallTool: m.callTool.statistics(),
	}
}

// OnListTools serves the caller's cached tool list, or lists and keeps it.
func (m *ResponseCachingMiddleware) OnListTools(ctx context.Context, req *mcp.ListToolsRequest, next fastmcp.CallNext[*mcp.ListToolsRequest, *mcp.ListToolsResult]) (*mcp.ListToolsResult, error) {
	return through(ctx, m, m.listTools, m.requestKey(ctx, nil), func() (*mcp.ListToolsResult, error) { return next(ctx, req) }, always)
}

// OnListResources serves the caller's cached resource list, or lists and
// keeps it.
func (m *ResponseCachingMiddleware) OnListResources(ctx context.Context, req *mcp.ListResourcesRequest, next fastmcp.CallNext[*mcp.ListResourcesRequest, *mcp.ListResourcesResult]) (*mcp.ListResourcesResult, error) {
	return through(ctx, m, m.listResources, m.requestKey(ctx, nil), func() (*mcp.ListResourcesResult, error) { return next(ctx, req) }, always)
}

// OnListPrompts serves the caller's cached prompt list, or lists and
// keeps it.
func (m *ResponseCachingMiddleware) OnListPrompts(ctx context.Context, req *mcp.ListPromptsRequest, next fastmcp.CallNext[*mcp.ListPromptsRequest, *mcp.ListPromptsResult]) (*mcp.ListPromptsResult, error) {
	return through(ctx, m, m.listPrompts, m.requestKey(ctx, nil), func() (*mcp.ListPromptsResult, error) { return next(ctx, req) }, always)
}

// OnCallTool serves a cached result for the same tool, version, and
// arguments, or calls the tool and keeps a result that finished without
// an error.
func (m *ResponseCachingMiddleware) OnCallTool(ctx context.Context, req *mcp.CallToolRequest, next fastmcp.CallNext[*mcp.CallToolRequest, mcp.Result]) (mcp.Result, error) {
	args, ok := canonicalArguments(req.Params.Arguments)
	if m.callTool.disabled || !m.callsTool(req.Params.Name) || !ok || req.Params.RequestState != "" || req.Params.InputResponses != nil {
		return next(ctx, req)
	}
	key := m.requestKey(ctx, req.Params.Meta, req.Params.Name, args)
	if hit := new(mcp.CallToolResult); m.get(ctx, m.callTool, key, hit) {
		// The call skips the checks the server makes before a tool
		// runs, so the headers are checked here, as they would be.
		if err := fastmcp.CheckToolCallHeaders(ctx); err != nil {
			return nil, err
		}
		return hit, nil
	}
	res, err := next(ctx, req)
	if result, isResult := res.(*mcp.CallToolResult); err == nil && isResult && result != nil && !result.IsError && !asksForInput(result.NeedsInput(), len(result.InputRequests), result.RequestState) {
		m.put(ctx, m.callTool, key, result)
	}
	return res, err
}

// OnReadResource serves a cached read of the same URI and version, or
// reads and keeps it. A resource that Live names is always read.
func (m *ResponseCachingMiddleware) OnReadResource(ctx context.Context, req *mcp.ReadResourceRequest, next fastmcp.CallNext[*mcp.ReadResourceRequest, *mcp.ReadResourceResult]) (*mcp.ReadResourceResult, error) {
	if m.readResource.disabled || req.Params.RequestState != "" || req.Params.InputResponses != nil || m.live(req.Params.URI) {
		return next(ctx, req)
	}
	return through(ctx, m, m.readResource, m.requestKey(ctx, req.Params.Meta, req.Params.URI), func() (*mcp.ReadResourceResult, error) { return next(ctx, req) },
		func(r *mcp.ReadResourceResult) bool {
			return !asksForInput(r.NeedsInput(), len(r.InputRequests), r.RequestState)
		})
}

// OnGetPrompt serves a cached prompt for the same name, version, and
// arguments, or renders and keeps it.
func (m *ResponseCachingMiddleware) OnGetPrompt(ctx context.Context, req *mcp.GetPromptRequest, next fastmcp.CallNext[*mcp.GetPromptRequest, *mcp.GetPromptResult]) (*mcp.GetPromptResult, error) {
	if m.getPrompt.disabled || req.Params.RequestState != "" || req.Params.InputResponses != nil {
		return next(ctx, req)
	}
	args := canonicalJSON(req.Params.Arguments)
	return through(ctx, m, m.getPrompt, m.requestKey(ctx, req.Params.Meta, req.Params.Name, args), func() (*mcp.GetPromptResult, error) { return next(ctx, req) },
		func(r *mcp.GetPromptResult) bool {
			return !asksForInput(r.NeedsInput(), len(r.InputRequests), r.RequestState)
		})
}

// asksForInput reports whether a result is a request for client input,
// which belongs to one round of one flow and is never a stable answer.
func asksForInput(needsInput bool, requests int, state string) bool {
	return needsInput || requests > 0 || state != ""
}

func always[R any](*R) bool { return true }

// callsTool reports whether the settings allow caching a tool's results.
func (m *ResponseCachingMiddleware) callsTool(name string) bool {
	if len(m.call.IncludedTools) > 0 && !slices.Contains(m.call.IncludedTools, name) {
		return false
	}
	return !slices.Contains(m.call.ExcludedTools, name)
}

// through returns the cached response under key, or the response that
// next returns, which it keeps when storable allows. An error is never
// kept.
func through[R any](ctx context.Context, m *ResponseCachingMiddleware, a *cacheArea, key string, next func() (*R, error), storable func(*R) bool) (*R, error) {
	if a.disabled {
		return next()
	}
	if hit := new(R); m.get(ctx, a, key, hit) {
		return hit, nil
	}
	res, err := next()
	if err == nil && res != nil && storable(res) {
		m.put(ctx, a, key, res)
	}
	return res, err
}

// get decodes the entry under key into into, and reports whether there
// was a usable one. A store that fails, or an entry that does not decode,
// is a miss, never a response.
func (m *ResponseCachingMiddleware) get(ctx context.Context, a *cacheArea, key string, into any) bool {
	entry := indexedKey{a.collection, key}
	raw, found, err := m.store.Get(ctx, a.collection, key)
	if err == nil && found {
		if err = json.Unmarshal(raw, into); err == nil {
			a.hits.Add(1)
			return true
		}
		// An entry that does not decode is dropped, so it is not read
		// again.
		_, _ = m.store.Delete(ctx, a.collection, key)
	}
	if err != nil {
		fastmcp.Logger(ctx).Warn("fastmcp: the response cache could not read an entry; answering without it", "collection", a.collection, "error", err)
	}
	m.index.forget(entry)
	a.misses.Add(1)
	return false
}

// put stores value under key for the area's TTL, unless it is over the
// size limit, and deletes the entries the write pushed over the limit on
// entries. A store that fails to write leaves the response uncached.
func (m *ResponseCachingMiddleware) put(ctx context.Context, a *cacheArea, key string, value any) {
	data, err := json.Marshal(value)
	if err != nil || m.maxItem > 0 && len(data) > m.maxItem {
		return
	}
	if err := m.store.Put(ctx, a.collection, key, data, a.ttl); err != nil {
		fastmcp.Logger(ctx).Warn("fastmcp: the response cache could not write an entry", "collection", a.collection, "error", err)
		return
	}
	a.puts.Add(1)
	for _, old := range m.index.add(indexedKey{a.collection, key}) {
		_, _ = m.store.Delete(ctx, old.collection, old.key)
	}
}
