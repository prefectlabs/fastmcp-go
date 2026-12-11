package middleware

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	fastmcp "github.com/prefectlabs/fastmcp-go"
)

// tasksExtensionID is the identifier of the tasks extension, which the
// tasks package defines as ExtensionID. The package is not imported, so
// that a server without tasks does not link it.
const tasksExtensionID = "io.modelcontextprotocol/tasks"

// keyBuilder hashes the parts of a cache key. Each part is written with
// its length, so no two lists of parts hash the same input.
type keyBuilder struct{ buf bytes.Buffer }

func (k *keyBuilder) add(parts ...string) *keyBuilder {
	for _, p := range parts {
		_ = binary.Write(&k.buf, binary.BigEndian, uint64(len(p)))
		k.buf.WriteString(p)
	}
	return k
}

func (k *keyBuilder) sum() string {
	digest := sha256.Sum256(k.buf.Bytes())
	return hex.EncodeToString(digest[:])
}

// callerPartition names who a cached response belongs to, so a response is
// served only to the caller whose request produced it. Entries are
// partitioned by the access token and the identity it carries, because a
// response can depend on what the caller may see: per-component auth
// checks, scopes, and the rules the caller set for itself. Requests
// without a token share one partition, as they do in Python. partition,
// when set, narrows it further, such as to a tenant that a header names.
func callerPartition(ctx context.Context, partition func(context.Context) string) []string {
	parts := []string{"anonymous"}
	if token, ok := fastmcp.AccessToken(ctx); ok {
		issuer, _ := token.Claims["iss"].(string)
		parts = []string{"token", token.Token, token.ClientID, issuer, token.Subject}
	}
	if partition != nil {
		parts = append(parts, partition(ctx))
	}
	return parts
}

// requestKey returns the cache key of a request. Besides the caller, it
// holds the server's change generation, so that anything that changes
// what a caller sees (a disabled component, a new version filter, a rule
// the caller set) makes the next request a miss instead of a stale hit,
// and the version a request selects, which Python also keys on.
func (m *ResponseCachingMiddleware) requestKey(ctx context.Context, meta mcp.Meta, parts ...string) string {
	b := &keyBuilder{}
	b.add(callerPartition(ctx, m.partition)...)
	// A client that declared the tasks extension may be answered with a
	// task where one that did not is answered at once, so the two never
	// share an entry.
	b.add(strconv.FormatUint(fastmcp.ChangeGeneration(ctx), 10), versionSelector(meta), strconv.FormatBool(fastmcp.ClientSupportsExtension(ctx, tasksExtensionID)))
	return b.add(parts...).sum()
}

// versionSelector returns the version a request names in
// _meta.fastmcp.version, as canonical JSON, so equivalent selectors share
// a key and a string cannot collide with a range.
func versionSelector(meta mcp.Meta) string {
	ns, _ := meta["fastmcp"].(map[string]any)
	version, ok := ns["version"]
	if !ok || version == nil {
		return ""
	}
	return canonicalJSON(version)
}

// canonicalJSON writes v with sorted keys and no spaces.
func canonicalJSON(v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%#v", v)
	}
	return string(data)
}

// canonicalArguments returns the arguments of a call as JSON with sorted
// keys, so the same arguments in another order share a key, and false when
// they are not JSON, which no caller should have been able to send.
func canonicalArguments(raw json.RawMessage) (string, bool) {
	if len(strings.TrimSpace(string(raw))) == 0 {
		return "null", true
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil {
		return "", false
	}
	return canonicalJSON(v), true
}
