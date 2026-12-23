package fastmcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/prefectlabs/fastmcp-go/internal/must"
	"github.com/prefectlabs/fastmcp-go/skills"
)

// proxyClientName is the name the proxy's client reports to its backend.
const proxyClientName = "fastmcp-go-proxy"

// A backendSession is one connection from a proxy to its backend, and the
// front requests it is forwarding now.
//
// A log message from the backend names no request, so it is forwarded only
// while the connection has exactly one front request, and dropped while it
// has more or the backend may still be working on one that ended with no
// answer, because it could then reach another caller's client. A
// connection made for one front request has only that one, so it forwards
// every message. Progress names the token the proxy sent, so it goes to
// the request that token belongs to on any connection.
type backendSession struct {
	cs     *mcp.ClientSession
	tokens atomic.Int64
	// ended is set once reading from a shared connection or writing to it
	// has failed, as it does when the program exits, after which no request
	// can use it.
	ended atomic.Bool
	// answered is set once a request on a shared connection has succeeded.
	// ProxyProvider.mu guards it.
	answered bool

	mu     sync.Mutex
	fronts []*frontCall
	// begun counts the front requests that have entered.
	begun uint64
	// unanswered is the value of begun when a front request last left with
	// no answer from the backend, or 0 once one that began later has had
	// an answer.
	unanswered uint64
	// kill ends the connection at once, such as by killing its program;
	// killed records that it was asked to, in case it was asked before
	// the transport set kill.
	kill   func()
	killed bool
}

// A frontCall is one front request a backend session is forwarding.
type frontCall struct {
	ctx context.Context
	// token is the progress token the proxy sent the backend for this
	// request, or "" when the client asked for no progress.
	token string
	// sent is set once the backend may have read a request made for this
	// one.
	sent atomic.Bool
	// number is how many front requests had entered the session before
	// this one.
	number uint64
}

// connectBackend connects to target for the front request in ctx.
func connectBackend(ctx context.Context, target ProxyTarget) (*backendSession, error) {
	b := &backendSession{}
	if err := b.connect(ctx, target, nil); err != nil {
		return nil, err
	}
	return b, nil
}

// connect connects b to target for the front request in ctx. When
// changed is not nil, the connection listens for the backend's list
// changes and calls changed with each notification's method.
func (b *backendSession) connect(ctx context.Context, target ProxyTarget, changed func(method string)) error {
	opts := &mcp.ClientOptions{
		// Each request declares the front client's capabilities in its
		// _meta (proxyMeta), so the connection declares none of its own.
		Capabilities:                &mcp.ClientCapabilities{},
		LoggingMessageHandler:       b.logged, //nolint:staticcheck // SA1019: 2026-07-28 deprecates logging, but servers still send log messages
		ProgressNotificationHandler: b.progressed,
		// A request for input goes to the front client, which answers it.
		MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
	}
	if changed != nil {
		// go-sdk listens on subscriptions/listen for each kind that has
		// a handler and that the backend says it announces.
		opts.ToolListChangedHandler = func(context.Context, *mcp.ToolListChangedRequest) { changed("notifications/tools/list_changed") }
		opts.ResourceListChangedHandler = func(context.Context, *mcp.ResourceListChangedRequest) {
			changed("notifications/resources/list_changed")
		}
		opts.PromptListChangedHandler = func(context.Context, *mcp.PromptListChangedRequest) { changed("notifications/prompts/list_changed") }
	}
	c := mcp.NewClient(&mcp.Implementation{Name: proxyClientName, Version: Version()}, opts)
	// The client sends skills/list only when it is registered.
	must.OK(mcp.AddSendingCustomMethod[*skills.ListParams, *skills.ListResult](c, "skills/list"))
	cs, err := c.Connect(ctx, target.open(ctx, b), &mcp.ClientSessionOptions{ProtocolVersion: protocolVersion})
	if err != nil {
		return fmt.Errorf("fastmcp: connecting to the proxy's backend: %w", err)
	}
	// go-sdk falls back to the initialize handshake of 2025-11-25 when
	// server/discover fails, and no option turns that off.
	if got := cs.InitializeResult().ProtocolVersion; got != protocolVersion {
		err := fmt.Errorf("fastmcp: the proxy's backend negotiated protocol version %s, and the proxy speaks only %s", got, protocolVersion)
		return errors.Join(err, cs.Close())
	}
	b.cs = cs
	return nil
}

// onKill sets how terminate ends the connection, and ends it now when
// terminate has already been called.
func (b *backendSession) onKill(kill func()) {
	b.mu.Lock()
	killed := b.killed
	b.kill = kill
	b.mu.Unlock()
	if killed {
		kill()
	}
}

// terminate ends the connection at once, without waiting for the backend.
func (b *backendSession) terminate() {
	b.mu.Lock()
	b.killed = true
	kill := b.kill
	b.mu.Unlock()
	if kill != nil {
		kill()
	}
}

// enter records the front request in ctx as one the session is
// forwarding, with a progress token of its own when the client asked for
// progress.
func (b *backendSession) enter(ctx context.Context) *frontCall {
	f := &frontCall{ctx: ctx}
	if _, asked := RequestMeta(ctx)["progressToken"]; asked {
		f.token = "fastmcp-proxy-" + strconv.FormatInt(b.tokens.Add(1), 10)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	f.number = b.begun
	b.begun++
	b.fronts = append(b.fronts, f)
	return f
}

// leave forgets f, whose request ended with err, so nothing more is sent to
// its client.
//
// The backend may still be working on a request that ended with no answer,
// such as a cancelled one, and log for it. The answer to a request that
// began later is the sign that the backend has moved on.
func (b *backendSession) leave(f *frontCall, err error) {
	_, refused := errors.AsType[*jsonrpc.Error](err)
	answered := err == nil || refused
	b.mu.Lock()
	defer b.mu.Unlock()
	b.fronts = slices.DeleteFunc(b.fronts, func(g *frontCall) bool { return g == f })
	switch {
	case !answered:
		b.unanswered = b.begun
	case f.number >= b.unanswered:
		b.unanswered = 0
	}
}

// only returns the front request that a message naming none is for, or nil
// when it could be another's: when there is not exactly one, or the backend
// may still be working on one that left unanswered. A request that needs
// the connection for its own sake, with no client to send messages to,
// would have to enter too, so that the backend's messages about it are not
// taken for another's.
func (b *backendSession) only() *frontCall {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.fronts) != 1 || b.unanswered != 0 {
		return nil
	}
	return b.fronts[0]
}

// busy reports whether the backend has read a front request that is still
// using the connection.
func (b *backendSession) busy() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.ContainsFunc(b.fronts, func(f *frontCall) bool { return f.sent.Load() })
}

// withToken returns the front request whose progress token is token.
func (b *backendSession) withToken(token any) *frontCall {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, f := range b.fronts {
		if f.token != "" && f.token == token {
			return f
		}
	}
	return nil
}

func (b *backendSession) logged(_ context.Context, req *mcp.LoggingMessageRequest) {
	b.forwardLog(req.Params)
}

func (b *backendSession) progressed(_ context.Context, req *mcp.ProgressNotificationClientRequest) {
	b.forwardProgress(req.Params)
}

// forwardLog sends a backend's log message to the client of the only front
// request as the backend sent it, at the level that client asked for, and
// drops it when it could be another request's.
func (b *backendSession) forwardLog(params *mcp.LoggingMessageParams) { //nolint:staticcheck // SA1019: see connectBackend
	f := b.only()
	if f == nil {
		return
	}
	if ss, ok := Session(f.ctx); ok {
		// A message that fails to send does not fail the request, as a
		// handler's own log messages do not.
		_ = ss.Log(f.ctx, params) //nolint:staticcheck // SA1019: see connectBackend
		return
	}
	r, ok := requestFrom(f.ctx)
	if !ok {
		return
	}
	// A detached request logs through its sink, which takes slog records.
	h := r.src.logHandler(f.ctx, params.Logger)
	if h == nil {
		return
	}
	level := mcpLogLevels[params.Level]
	if h.Enabled(f.ctx, level) {
		_ = h.Handle(f.ctx, slog.NewRecord(time.Now(), level, logText(params.Data), 0))
	}
}

// mcpLogLevels maps the protocol's log levels to slog's, as go-sdk's
// logging handler maps them the other way.
var mcpLogLevels = map[mcp.LoggingLevel]slog.Level{ //nolint:staticcheck // SA1019: see connectBackend
	"debug":     mcp.LevelDebug,
	"info":      mcp.LevelInfo,
	"notice":    mcp.LevelNotice,
	"warning":   mcp.LevelWarning,
	"error":     mcp.LevelError,
	"critical":  mcp.LevelCritical,
	"alert":     mcp.LevelAlert,
	"emergency": mcp.LevelEmergency,
}

// logText returns the message of a log message's data: the "msg" of the
// object a FastMCP server sends, or else the data itself, as text or JSON,
// as Python FastMCP's proxy forwards it.
func logText(data any) string {
	if m, ok := data.(map[string]any); ok {
		if msg, ok := m["msg"].(string); ok {
			return msg
		}
	}
	if s, ok := data.(string); ok {
		return s
	}
	text, _ := json.Marshal(data)
	return string(text)
}

// forwardProgress sends a backend's progress to the front request whose
// token it carries.
func (b *backendSession) forwardProgress(params *mcp.ProgressNotificationParams) {
	if f := b.withToken(params.ProgressToken); f != nil {
		Progress(f.ctx, params.Progress, params.Total, params.Message)
	}
}

// go-sdk hands notifications to their handlers on a goroutine of their
// own, so one sent just before a response can reach its handler after
// the call has returned. A connection made for one request waits for
// them when it closes (ProxyProvider.do). A shared connection never
// closes between requests, so notifyingConn reads log messages and
// progress below go-sdk and forwards each before the reader takes the
// next message: one sent before a response is forwarded before the call
// returns. It also marks the session ended when reading or writing fails,
// which is the first the proxy learns of a program that exited, and records
// on the front request whether the program may have read what was sent for
// it. go-sdk's connection for a command keeps no session state, so wrapping
// it loses nothing.
type notifyingConn struct {
	mcp.Connection
	session *backendSession
	// atomicWrite is atomicPipeWrite's size for this system.
	atomicWrite int
}

// Read returns the next message that is not a log message or progress,
// which it forwards instead.
func (c notifyingConn) Read(ctx context.Context) (jsonrpc.Message, error) {
	for {
		msg, err := c.Connection.Read(ctx)
		if err != nil {
			c.session.ended.Store(true)
			return nil, err
		}
		req, ok := msg.(*jsonrpc.Request)
		if !ok || req.IsCall() || !c.session.forwardRaw(req.Method, req.Params) {
			return msg, nil
		}
	}
}

// frontCallKey is the context key of the [frontCall] that a request to a
// shared backend is made for.
type frontCallKey struct{}

// Write sends msg. go-sdk calls it before the request's caller returns, and
// not at all for a request made after the connection failed.
func (c notifyingConn) Write(ctx context.Context, msg jsonrpc.Message) error {
	err := c.Connection.Write(ctx, msg)
	if err != nil && ctx.Err() == nil {
		c.session.ended.Store(true)
	}
	// A cancellation is written on a goroutine of go-sdk's, with the
	// request's context, and says nothing about the request.
	if req, ok := msg.(*jsonrpc.Request); ok && req.IsCall() {
		if f, ok := ctx.Value(frontCallKey{}).(*frontCall); ok && (err == nil || !unwritten(msg, c.atomicWrite)) {
			f.sent.Store(true)
		}
	}
	return err
}

// unwritten reports whether a failed write of msg to a program's input
// certainly put none of it there. A write that succeeds proves nothing,
// since the pipe holds what no one has read, and neither does a long one
// that fails, since the program may have read the part that fitted: all of
// the message but its newline, at worst, which is enough to act on.
func unwritten(msg jsonrpc.Message, atomicWrite int) bool {
	data, err := jsonrpc.EncodeMessage(msg)
	return err == nil && len(data)+len("\n") <= atomicWrite
}

// atomicPipeWrite returns how many bytes a write to a pipe puts there all
// together or not at all: PIPE_BUF, which POSIX requires to be at least 512
// bytes. Windows promises nothing about a write that fails.
func atomicPipeWrite(goos string) int {
	switch goos {
	case "windows":
		return 0
	case "linux":
		return 4096
	}
	return 512
}

// forwardRaw forwards a log message or progress notification, and reports
// whether method is one of them.
func (b *backendSession) forwardRaw(method string, raw json.RawMessage) bool {
	switch method {
	case "notifications/message":
		var params mcp.LoggingMessageParams //nolint:staticcheck // SA1019: see connectBackend
		if json.Unmarshal(raw, &params) == nil {
			b.forwardLog(&params)
		}
		return true
	case "notifications/progress":
		var params mcp.ProgressNotificationParams
		if json.Unmarshal(raw, &params) == nil {
			b.forwardProgress(&params)
		}
		return true
	}
	return false
}
