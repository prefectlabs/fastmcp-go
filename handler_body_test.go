package fastmcp_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	fastmcp "github.com/prefectlabs/fastmcp-go"
)

// A pipeListener serves connections that dial makes in memory, so that a
// synctest bubble's clock runs their deadlines.
type pipeListener struct {
	conns  chan net.Conn
	once   sync.Once
	closed chan struct{}
}

func newPipeListener() *pipeListener {
	return &pipeListener{conns: make(chan net.Conn), closed: make(chan struct{})}
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		return conn, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (*pipeListener) Addr() net.Addr { return pipeAddr{} }

// pipeAddr is a loopback address, as a local server's is.
type pipeAddr struct{}

func (pipeAddr) Network() string { return "tcp" }
func (pipeAddr) String() string  { return "127.0.0.1:8000" }

func (l *pipeListener) dial() net.Conn {
	client, server := net.Pipe()
	l.conns <- server
	return client
}

// client returns an HTTP client whose connections l accepts.
func (l *pipeListener) client(t *testing.T) *http.Client {
	t.Helper()
	transport := ownTransport(t)
	transport.DialContext = func(context.Context, string, string) (net.Conn, error) { return l.dial(), nil }
	return &http.Client{Transport: transport}
}

// bodyServer has a tool that takes ten minutes, a route that reads its
// body, and one auth route that does.
func bodyServer() (*fastmcp.Server, *tokenTable) {
	s := fastmcp.New("slow", withTestStateKey(), quiet())
	fastmcp.AddTool(s, "slow", func(ctx context.Context, _ struct{}) (string, error) {
		select {
		case <-time.After(10 * time.Minute):
			return "done", nil
		case <-ctx.Done():
			return "", context.Cause(ctx)
		}
	})
	read := func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.ReadAll(r.Body); errors.Is(err, os.ErrDeadlineExceeded) {
			w.WriteHeader(http.StatusRequestTimeout)
		}
	}
	s.HandleFunc("/hook", read)
	provider := notesTokens()
	provider.routes = append(provider.routes, fastmcp.AuthRoute{Path: "/token", Handler: http.HandlerFunc(read)})
	return s, provider
}

// serveInBubble serves s in the test's bubble until the test ends, with
// Run, or with a program's own http.Server when own is not nil.
func serveInBubble(t *testing.T, s *fastmcp.Server, own *http.Server, opts ...fastmcp.HandlerOption) *pipeListener {
	t.Helper()
	ln := newPipeListener()
	if own == nil {
		ctx, stop := context.WithCancel(t.Context())
		done := runInBackground(ctx, s, fastmcp.WithListener(ln), fastmcp.WithHandlerOptions(opts...))
		t.Cleanup(func() {
			stop()
			if err := <-done; err != nil {
				t.Error(err)
			}
		})
		return ln
	}
	routes, err := s.Routes(opts...)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/mcp", s.Handler(opts...))
	mux.Handle("/", routes)
	own.Handler = mux
	done := make(chan error, 1)
	go func() { done <- own.Serve(ln) }()
	t.Cleanup(func() {
		_ = own.Close()
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		}
	})
	return ln
}

// servers are the ways a program serves over HTTP: with Run, and with
// Handler and Routes on a server of its own.
var servers = map[string]func() *http.Server{
	"Run":                func() *http.Server { return nil },
	"Handler and Routes": func() *http.Server { return &http.Server{ReadHeaderTimeout: time.Second} },
}

// stalledPost sends the headers of a POST of length bytes to path, and
// one byte of its body, and returns the response's status, when it came,
// and whether the server closed the connection after it.
func stalledPost(t *testing.T, ln *pipeListener, path, length string) (status int, after time.Duration, closed bool) {
	t.Helper()
	begin := time.Now()
	conn := ln.dial()
	defer func() { _ = conn.Close() }()
	go func() {
		_, _ = io.WriteString(conn, "POST "+path+" HTTP/1.1\r\nHost: 127.0.0.1:8000\r\nContent-Type: application/json\r\nContent-Length: "+length+"\r\n\r\n{")
	}()
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	after = time.Since(begin)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	_, err = reader.ReadByte()
	return resp.StatusCode, after, errors.Is(err, io.EOF)
}

func TestABodyThatNeverFinishesEndsAtTheTimeout(t *testing.T) {
	t.Parallel()
	paths := map[string]struct {
		path string
		opts []fastmcp.HandlerOption
		want time.Duration
	}{
		"the endpoint":  {"/mcp", nil, 30 * time.Second},
		"a route":       {"/hook", nil, 30 * time.Second},
		"an auth route": {"/token", nil, 30 * time.Second},
		"a set timeout": {"/mcp", []fastmcp.HandlerOption{fastmcp.RequestBodyTimeout(time.Minute)}, time.Minute},
	}
	for serving, own := range servers {
		for name, c := range paths {
			t.Run(serving+"/"+name, func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) {
					s, provider := bodyServer()
					opts := c.opts
					if c.path == "/token" {
						opts = append(opts, fastmcp.Auth(provider))
					}
					ln := serveInBubble(t, s, own(), opts...)

					status, after, closed := stalledPost(t, ln, c.path, "1000")

					if status != http.StatusRequestTimeout || after != c.want || !closed {
						t.Fatalf("got %d after %v, connection closed: %v", status, after, closed)
					}
				})
			})
		}
	}
}

func TestAuthRoutesTimesOutABodyThatNeverFinishes(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, provider := bodyServer()
		ln := newPipeListener()
		srv := &http.Server{Handler: fastmcp.AuthRoutes(provider, "/mcp"), ReadHeaderTimeout: time.Second}
		done := make(chan error, 1)
		go func() { done <- srv.Serve(ln) }()
		defer func() {
			_ = srv.Close()
			if err := <-done; !errors.Is(err, http.ErrServerClosed) {
				t.Error(err)
			}
		}()

		status, after, closed := stalledPost(t, ln, "/token", "1000")

		if status != http.StatusRequestTimeout || after != 30*time.Second || !closed {
			t.Fatalf("got %d after %v, connection closed: %v", status, after, closed)
		}
	})
}

// The server answers a request without a token before it reads the body: at
// once when the body is too large to skip, and otherwise when net/http has
// waited for a body it can skip.
func TestAStalledBodyWithoutATokenIsRefusedUnread(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		length string
		want   time.Duration
	}{
		"a small body": {"1000", 30 * time.Second},
		"a large body": {"4000000", 0},
	}
	for serving, own := range servers {
		for name, c := range cases {
			t.Run(serving+"/"+name, func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) {
					s, provider := bodyServer()
					ln := serveInBubble(t, s, own(), fastmcp.Auth(provider))

					status, after, closed := stalledPost(t, ln, "/mcp", c.length)

					if status != http.StatusUnauthorized || after != c.want || !closed {
						t.Fatalf("got %d after %v, connection closed: %v", status, after, closed)
					}
				})
			})
		}
	}
}

func TestTheBodyTimeoutDoesNotCutOffASlowCallOrALaterRequest(t *testing.T) {
	t.Parallel()
	for serving, own := range servers {
		t.Run(serving, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, _ := bodyServer()
				ln := serveInBubble(t, s, own())
				client := ln.client(t)
				dials := 0
				transport, _ := client.Transport.(*http.Transport)
				// A request waits for the connection that the one before it used,
				// and gets another only if the server closed that one.
				transport.MaxConnsPerHost = 1
				dial := transport.DialContext
				transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
					dials++
					return dial(ctx, network, addr)
				}
				cs := connectHTTPWith(t, "http://127.0.0.1:8000/mcp", client)

				for range 2 {
					res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "slow"})
					if err != nil || res.IsError {
						t.Fatalf("got %v, %v", res, err)
					}
				}

				if dials != 1 {
					t.Fatalf("dialed %d connections, want 1", dials)
				}
			})
		})
	}
}

func TestTheBodyTimeoutDoesNotCutOffAListen(t *testing.T) {
	t.Parallel()
	for serving, own := range servers {
		t.Run(serving, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, _ := bodyServer()
				acked := listenAcks(s)
				ln := serveInBubble(t, s, own())
				got := make(events, 8)
				c := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "0"}, got.options())
				transport := &mcp.StreamableClientTransport{Endpoint: "http://127.0.0.1:8000/mcp", MaxRetries: -1, HTTPClient: ln.client(t)}
				cs, err := c.Connect(t.Context(), transport, &mcp.ClientSessionOptions{ProtocolVersion: "2026-07-28"})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = cs.Close() }()
				<-acked

				time.Sleep(time.Hour)
				fastmcp.AddTool(s, "new", func(context.Context, struct{}) (string, error) { return "", nil })

				if event := <-got; event != "tools" {
					t.Fatalf("got %q", event)
				}
			})
		})
	}
}

// A program's own http.Server may have a ReadTimeout, which the handlers
// leave in force.
func TestTheBodyTimeoutLeavesAServersOwnReadTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, _ := bodyServer()
		ln := serveInBubble(t, s, &http.Server{ReadTimeout: 5 * time.Second})

		status, after, closed := stalledPost(t, ln, "/mcp", "1000")

		if status != http.StatusRequestTimeout || after != 5*time.Second || !closed {
			t.Fatalf("got %d after %v, connection closed: %v", status, after, closed)
		}
	})
}

// Over HTTP/2 the deadline is one stream's, so the others on the
// connection go on.
func TestTheBodyTimeoutEndsOneHTTP2Stream(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, _ := bodyServer()
		var protocols http.Protocols
		protocols.SetUnencryptedHTTP2(true)
		ln := serveInBubble(t, s, &http.Server{ReadHeaderTimeout: time.Second, Protocols: &protocols})
		client := ln.client(t)
		transport, _ := client.Transport.(*http.Transport)
		transport.Protocols = &protocols
		cs := connectHTTPWith(t, "http://127.0.0.1:8000/mcp", client)
		slow := make(chan error, 1)
		go func() {
			_, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "slow"})
			slow <- err
		}()
		body, unfinished := io.Pipe()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://127.0.0.1:8000/mcp", io.MultiReader(strings.NewReader("{"), body))
		if err != nil {
			t.Fatal(err)
		}

		begin := time.Now()
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		after := time.Since(begin)
		// Closing the response waits for the transport to stop sending.
		_ = unfinished.Close()
		_ = resp.Body.Close()
		slowErr := <-slow

		if resp.StatusCode != http.StatusRequestTimeout || resp.ProtoMajor != 2 || after != 30*time.Second || slowErr != nil {
			t.Fatalf("got %s %d after %v, and %v from the slow call", resp.Proto, resp.StatusCode, after, slowErr)
		}
	})
}

func TestRequestBodyTimeoutPanicsWithoutAPositiveTime(t *testing.T) {
	t.Parallel()
	for name, d := range map[string]time.Duration{"zero": 0, "negative": -1} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if !panics(func() { fastmcp.RequestBodyTimeout(d) }) {
				t.Fatal("no panic")
			}
		})
	}
}
