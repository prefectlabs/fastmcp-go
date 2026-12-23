package fastmcp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// stuckTarget is a shared target whose backend connects and never
// answers, as a hung program does. Each connection sends itself on
// started, and killing it ends it.
func stuckTarget(started chan<- *stuckConn, timeout time.Duration) ProxyTarget {
	return ProxyTarget{shared: true, startTimeout: timeout, open: func(_ context.Context, b *backendSession) mcp.Transport {
		return stuckTransport{session: b, started: started}
	}}
}

type stuckTransport struct {
	session *backendSession
	started chan<- *stuckConn
}

func (t stuckTransport) Connect(context.Context) (mcp.Connection, error) {
	c := &stuckConn{closed: make(chan struct{})}
	t.session.onKill(c.end)
	t.started <- c
	return c, nil
}

type stuckConn struct {
	once   sync.Once
	closed chan struct{}
}

func (c *stuckConn) end() { c.once.Do(func() { close(c.closed) }) }

func (c *stuckConn) Read(context.Context) (jsonrpc.Message, error) {
	<-c.closed
	return nil, io.EOF
}

func (*stuckConn) Write(context.Context, jsonrpc.Message) error { return nil }

func (c *stuckConn) Close() error {
	c.end()
	return nil
}

func (*stuckConn) SessionID() string { return "" }

func TestARequestThatGivesUpOnAStartLeavesItToTheOthers(t *testing.T) {
	t.Parallel()
	started := make(chan *stuckConn, 1)
	p := NewProxyProvider(stuckTarget(started, 0))
	first, cancelFirst := context.WithCancel(t.Context())
	second, cancelSecond := context.WithCancel(t.Context())
	firstDone, secondDone := make(chan error), make(chan error)
	go func() { _, err := p.ListTools(first); firstDone <- err }()
	conn := <-started
	go func() { _, err := p.ListTools(second); secondDone <- err }()

	cancelSecond()
	secondErr := <-secondDone
	p.mu.Lock()
	stillStarting := p.starting != nil
	p.mu.Unlock()
	cancelFirst()
	firstErr := <-firstDone
	<-conn.closed

	if !errors.Is(secondErr, context.Canceled) || !stillStarting || !errors.Is(firstErr, context.Canceled) {
		t.Fatalf("got %v, %v, and still starting %v", secondErr, firstErr, stillStarting)
	}
}

func TestAProgramThatDoesNotStartInTimeIsKilled(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		started := make(chan *stuckConn, 1)
		p := NewProxyProvider(stuckTarget(started, time.Second))
		begin := time.Now()
		_, err := p.ListTools(t.Context())
		conn := <-started
		<-conn.closed
		if err == nil || !strings.Contains(err.Error(), "did not start within 1s") || time.Since(begin) != time.Second {
			t.Fatalf("got %v after %v", err, time.Since(begin))
		}
	})
}

func TestStopKillsAProgramThatIsStarting(t *testing.T) {
	t.Parallel()
	started := make(chan *stuckConn, 1)
	p := NewProxyProvider(stuckTarget(started, 0))
	listed := make(chan error)
	go func() { _, err := p.ListTools(t.Context()); listed <- err }()
	conn := <-started

	stopErr := p.Stop(t.Context())
	listErr := <-listed
	<-conn.closed
	_, stoppedErr := p.ListTools(t.Context())

	if stopErr != nil || !errors.Is(listErr, context.Canceled) || !errors.Is(stoppedErr, errProxyStopped) {
		t.Fatalf("got %v, %v, and %v", stopErr, listErr, stoppedErr)
	}
}

// failingTarget is a shared target whose connections all fail, and
// which counts them in attempts.
func failingTarget(attempts *atomic.Int32) ProxyTarget {
	return ProxyTarget{shared: true, open: func(context.Context, *backendSession) mcp.Transport {
		attempts.Add(1)
		return failingTransport{}
	}}
}

type failingTransport struct{}

func (failingTransport) Connect(context.Context) (mcp.Connection, error) {
	return nil, errors.New("no such program")
}

// A restart attempt is one request's work: the requests that arrive while
// the program waits to start again fail at once, without a start.
func TestARequestDuringTheRestartDelayFailsAtOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int32
		p := NewProxyProvider(failingTarget(&attempts))
		begin := time.Now()
		var got []string
		for _, wait := range []time.Duration{0, 0, 0, 100 * time.Millisecond, 0} {
			time.Sleep(wait)
			_, err := p.ListTools(t.Context())
			got = append(got, fmt.Sprintf("%d %v", attempts.Load(), err))
		}
		const failed = "fastmcp: connecting to the proxy's backend: no such program"
		want := []string{
			"1 " + failed,
			"2 " + failed,
			"2 fastmcp: the proxy's backend failed to start; the proxy starts it again in 100ms",
			"3 " + failed,
			"3 fastmcp: the proxy's backend failed to start; the proxy starts it again in 200ms",
		}
		if !slices.Equal(got, want) || time.Since(begin) != 100*time.Millisecond {
			t.Fatalf("got %q after %v", got, time.Since(begin))
		}
	})
}

// program is a shared target that reaches s as a program does, over a
// connection that exit ends from the program's side.
type program struct {
	s *Server

	mu     sync.Mutex
	starts int
	conn   mcp.Connection
	pipe   *programPipe
}

func (g *program) target() ProxyTarget {
	return ProxyTarget{shared: true, open: func(_ context.Context, b *backendSession) mcp.Transport {
		return programTransport{program: g, session: b}
	}}
}

func (g *program) exit() {
	g.mu.Lock()
	defer g.mu.Unlock()
	_ = g.conn.Close()
}

func (g *program) started() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.starts
}

type programTransport struct {
	program *program
	session *backendSession
}

func (t programTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.program.s.InMemory().Connect(ctx)
	if err != nil {
		return nil, err
	}
	t.program.mu.Lock()
	defer t.program.mu.Unlock()
	t.program.starts++
	t.program.conn = conn
	t.program.pipe = &programPipe{Connection: conn}
	return notifyingConn{Connection: t.program.pipe, session: t.session, atomicWrite: 4096}, nil
}

// A programPipe is the proxy's end of a program's input. Once the program
// has exited, a write to it fails, or when buffered is set succeeds and is
// lost, until the reader sees that the output has ended.
type programPipe struct {
	mcp.Connection
	exited   atomic.Bool
	buffered atomic.Bool
}

func (c *programPipe) Write(ctx context.Context, msg jsonrpc.Message) error {
	switch {
	case !c.exited.Load():
		return c.Connection.Write(ctx, msg)
	case c.buffered.Load():
		return c.Close()
	}
	return syscall.EPIPE
}

// exitUnseen ends the program without the proxy's reader seeing it yet, and
// returns the pipe that is left.
func (g *program) exitUnseen() *programPipe {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.pipe.exited.Store(true)
	return g.pipe
}

// front returns a client of a proxy to g, which is shut down when the test
// ends.
func (g *program) front(t *testing.T) *mcp.ClientSession {
	t.Helper()
	front := New("front")
	front.AddProvider(NewProxyProvider(g.target()))
	if err := front.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = front.Shutdown(context.Background()) })
	return connectInternal(t, front, nil)
}

func TestARequestStartsAProgramThatExitedWhileIdle(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		backend := New("backend")
		AddTool(backend, "ping", func(context.Context, struct{}) (string, error) { return "pong", nil })
		g := &program{s: backend}
		cs := g.front(t)
		begin := time.Now()
		var got []string
		for range 5 {
			res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "ping"})
			got = append(got, fmt.Sprintf("%v %v", err, err == nil && !res.IsError))
			g.exit()
			synctest.Wait()
		}
		if want := slices.Repeat([]string{"<nil> true"}, 5); !slices.Equal(got, want) || g.started() != 5 || time.Since(begin) != 0 {
			t.Fatalf("got %q after %d starts and %v", got, g.started(), time.Since(begin))
		}
	})
}

// A program that starts and exits without answering a request keeps
// failing, so its restarts are delayed.
func TestAProgramThatExitsUnusedIsStartedAgainWithADelay(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := &program{s: New("backend", WithInstructions("hello"))}
		p := NewProxyProvider(g.target())
		var got []string
		for _, wait := range []time.Duration{0, 0, 0, 100 * time.Millisecond, 0} {
			time.Sleep(wait)
			got = append(got, fmt.Sprintf("%d %q", g.started(), p.instructions(t.Context())))
			g.exit()
			synctest.Wait()
		}
		want := []string{`0 "hello"`, `1 "hello"`, `2 ""`, `2 "hello"`, `3 ""`}
		if !slices.Equal(got, want) {
			t.Fatalf("got %q, want %q", got, want)
		}
	})
}

// A request in progress when the program exits may have reached it, so it
// fails and is not sent again, and the one that comes meanwhile starts the
// program.
func TestARequestInProgressWhenTheProgramExitsIsNotSentAgain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		backend := New("backend")
		var calls atomic.Int32
		AddTool(backend, "wait", func(ctx context.Context, _ struct{}) (string, error) {
			calls.Add(1)
			<-ctx.Done()
			return "", ctx.Err()
		})
		g := &program{s: backend}
		cs := g.front(t)
		called := make(chan bool)
		go func() {
			res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "wait"})
			called <- err != nil || res.IsError
		}()
		synctest.Wait()

		g.exit()
		failed := <-called
		tools, err := cs.ListTools(t.Context(), nil)

		if !failed || calls.Load() != 1 || err != nil || len(tools.Tools) != 1 || g.started() != 2 {
			t.Fatalf("failed: %v after %d calls; then %v after %d starts", failed, calls.Load(), err, g.started())
		}
	})
}

// echoProgram is a program with a tool that returns its argument, and
// counts its calls.
func echoProgram() (*program, *atomic.Int32) {
	backend := New("backend")
	var calls atomic.Int32
	AddTool(backend, "echo", func(_ context.Context, a struct {
		Text string `json:"text"`
	},
	) (string, error) {
		calls.Add(1)
		return a.Text, nil
	})
	return &program{s: backend}, &calls
}

// The reader of a program's output may learn after a request is sent that
// the program has exited. When the write fails, the program read none of
// the request, so a new one gets it.
func TestARequestThatNoProgramReadGoesToANewProgram(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		text     string
		buffered bool
		starts   int
	}{
		"refused by the pipe":                    {text: "hi", starts: 2},
		"left in the pipe, or read":              {text: "hi", buffered: true, starts: 1},
		"too long for a write of all or nothing": {text: strings.Repeat("a", 1<<20), starts: 1},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			g, calls := echoProgram()
			p := NewProxyProvider(g.target())
			t.Cleanup(func() { _ = p.Stop(context.Background()) })
			req := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: "echo", Arguments: []byte(`{"text":"first"}`)}}
			if _, _, err := p.CallTool(t.Context(), req); err != nil {
				t.Fatal(err)
			}
			g.exitUnseen().buffered.Store(tc.buffered)

			req.Params.Arguments = []byte(`{"text":"` + tc.text + `"}`)
			_, _, err := p.CallTool(t.Context(), req)

			if retried := tc.starts == 2; (err == nil) != retried || g.started() != tc.starts || int(calls.Load()) != tc.starts {
				t.Fatalf("got %v after %d starts and %d calls, want %d of each", err, g.started(), calls.Load(), tc.starts)
			}
		})
	}
}

// echoAfter is a backendOp that calls the program's tool, after before.
func echoAfter(before func()) backendOp {
	return func(ctx context.Context, b *backendSession, _ *frontCall) error {
		before()
		_, err := b.cs.CallTool(ctx, &mcp.CallToolParams{Name: "echo", Arguments: map[string]any{"text": "hi"}})
		return err
	}
}

// The program may exit after a request has taken the connection and before
// it sends anything. go-sdk then sends nothing.
func TestARequestThatWasNeverSentIsRetriedOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g, calls := echoProgram()
		p := NewProxyProvider(g.target())
		exit := func() {
			g.exit()
			synctest.Wait()
		}
		begin := time.Now()
		var got []string
		record := func(err error) {
			got = append(got, fmt.Sprintf("%v after %d starts and %d calls", err == nil, g.started(), calls.Load()))
		}
		record(p.do(t.Context(), echoAfter(func() {})))
		record(p.do(t.Context(), echoAfter(sync.OnceFunc(exit))))
		// The second program has exited too, and there is no third try.
		record(p.do(t.Context(), echoAfter(exit)))
		err := p.do(t.Context(), echoAfter(func() {}))
		record(err)
		want := []string{
			"true after 1 starts and 1 calls",
			"true after 2 starts and 2 calls",
			"false after 3 starts and 2 calls",
			"true after 4 starts and 3 calls",
		}
		if !slices.Equal(got, want) || time.Since(begin) != 0 {
			t.Fatalf("got %q after %v, and %v", got, time.Since(begin), err)
		}
		_ = p.Stop(context.Background())
	})
}

// Requests that hold the connection of a program that has exited share one
// new start, whichever finds out first.
func TestRequestsThatWereNeverSentShareARetry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g, calls := echoProgram()
		p := NewProxyProvider(g.target())
		if err := p.do(t.Context(), echoAfter(func() {})); err != nil {
			t.Fatal(err)
		}
		// Both hold the first program's connection when it exits. The first
		// to go on starts the new program while the second still waits.
		goOn := []chan struct{}{make(chan struct{}), make(chan struct{})}
		results := make(chan error, 2)
		for _, wait := range goOn {
			go func() { results <- p.do(t.Context(), echoAfter(func() { <-wait })) }()
		}
		synctest.Wait()
		g.exit()
		synctest.Wait()
		for i, wait := range goOn {
			close(wait)
			if err := <-results; err != nil || g.started() != 2 || int(calls.Load()) != i+2 {
				t.Fatalf("request %d: got %v after %d starts and %d calls", i, err, g.started(), calls.Load())
			}
		}
		_ = p.Stop(context.Background())
	})
}

// A retry waits for no start, and leaves the delay as it finds it.
func TestARetryKeepsTheRestartDelay(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g, calls := echoProgram()
		p := NewProxyProvider(g.target())
		p.failures = 1
		exit := func() {
			g.exit()
			synctest.Wait()
		}
		err := p.do(t.Context(), echoAfter(exit))
		if err == nil || !strings.Contains(err.Error(), "starts it again in 100ms") || g.started() != 1 || calls.Load() != 0 || p.failures != 2 {
			t.Fatalf("got %v after %d starts, %d calls, and %d failures", err, g.started(), calls.Load(), p.failures)
		}
	})
}

// A program that dies with a request in progress has failed, even when a
// request that sent it nothing is the first to notice.
func TestACrashIsCountedBeforeItsRequestLeaves(t *testing.T) {
	t.Parallel()
	g, _ := echoProgram()
	p := NewProxyProvider(g.target())
	call := echoAfter(func() {})
	if err := p.do(t.Context(), call); err != nil {
		t.Fatal(err)
	}
	b := p.session
	sentGo, unsentGo, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	entered, done := make(chan struct{}, 2), make(chan error, 2)
	go func() {
		done <- p.do(context.Background(), func(ctx context.Context, b *backendSession, f *frontCall) error {
			defer close(returned)
			f.sent.Store(true)
			entered <- struct{}{}
			<-sentGo
			return call(ctx, b, f)
		})
	}()
	go func() {
		done <- p.do(context.Background(), echoAfter(func() {
			entered <- struct{}{}
			<-unsentGo
		}))
	}()
	<-entered
	<-entered
	g.exit()
	for !b.ended.Load() {
		time.Sleep(time.Millisecond)
	}
	// The unsent request takes the lock first, after the other's operation
	// has returned.
	p.mu.Lock()
	close(unsentGo)
	time.Sleep(50 * time.Millisecond)
	close(sentGo)
	<-returned
	time.Sleep(50 * time.Millisecond)
	p.mu.Unlock()
	first, second := <-done, <-done
	if p.retryAt.IsZero() || (first == nil) == (second == nil) {
		t.Errorf("next start at %v; the requests got %v and %v, want one error", p.retryAt, first, second)
	}
	_ = p.Stop(context.Background())
}

// An operation of several requests is not run again once the program has
// read one of them.
func TestAnOperationTheProgramHasReadPartOfIsNotRunAgain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g, calls := echoProgram()
		p := NewProxyProvider(g.target())
		call := echoAfter(func() {})
		err := p.do(t.Context(), func(ctx context.Context, b *backendSession, f *frontCall) error {
			if err := call(ctx, b, f); err != nil {
				return err
			}
			g.exit()
			synctest.Wait()
			return call(ctx, b, f)
		})
		if err == nil || g.started() != 1 || calls.Load() != 1 {
			t.Fatalf("got %v after %d starts and %d calls", err, g.started(), calls.Load())
		}
	})
}

func TestAtomicPipeWrite(t *testing.T) {
	t.Parallel()
	for goos, want := range map[string]int{"linux": 4096, "darwin": 512, "windows": 0} {
		if got := atomicPipeWrite(goos); got != want {
			t.Errorf("%s: got %d, want %d", goos, got, want)
		}
	}
}

// Shutdown stops a start that a request waits on when it begins, so the
// request returns and Shutdown need not wait out its deadline.
func TestShutdownDoesNotWaitForAProgramThatNeverStarts(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		started := make(chan *stuckConn, 1)
		front := New("front")
		front.AddProvider(NewProxyProvider(stuckTarget(started, 0)))
		if err := front.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		cs := connectInternal(t, front, nil)
		go func() { _, _ = cs.ListTools(t.Context(), nil) }()
		conn := <-started

		begin := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		err := front.Shutdown(ctx)
		<-conn.closed

		if err != nil || time.Since(begin) != 0 {
			t.Fatalf("got %v after %v", err, time.Since(begin))
		}
	})
}

func TestRestartDelay(t *testing.T) {
	t.Parallel()
	cases := map[int]time.Duration{
		0:   0,
		1:   0,
		2:   100 * time.Millisecond,
		3:   200 * time.Millisecond,
		10:  25600 * time.Millisecond,
		11:  30 * time.Second,
		100: 30 * time.Second,
	}
	for failures, want := range cases {
		if got := restartDelay(failures); got != want {
			t.Errorf("restartDelay(%d) = %v, want %v", failures, got, want)
		}
	}
}

// slowClosingTarget is a shared target that reaches s, whose connections
// close only once they are killed.
func slowClosingTarget(s *Server) ProxyTarget {
	return ProxyTarget{shared: true, open: func(_ context.Context, b *backendSession) mcp.Transport {
		return slowClosingTransport{inner: s.InMemory(), session: b}
	}}
}

type slowClosingTransport struct {
	inner   mcp.Transport
	session *backendSession
}

func (t slowClosingTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	killed := make(chan struct{})
	var once sync.Once
	t.session.onKill(func() { once.Do(func() { close(killed) }) })
	return slowClosingConn{Connection: conn, killed: killed}, nil
}

type slowClosingConn struct {
	mcp.Connection
	killed chan struct{}
}

func (c slowClosingConn) Close() error {
	<-c.killed
	return c.Connection.Close()
}

func TestStopKillsAProgramThatDoesNotExitBeforeItsDeadline(t *testing.T) {
	t.Parallel()
	p := NewProxyProvider(slowClosingTarget(New("backend")))
	if _, err := p.ListTools(t.Context()); err != nil {
		t.Fatal(err)
	}
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	if err := p.Stop(ended); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

func TestAStartedProviderStartsItsProgramAgainAfterStop(t *testing.T) {
	t.Parallel()
	p := NewProxyProvider(slowClosingTarget(New("backend")))
	t.Cleanup(func() {
		ended, cancel := context.WithCancel(context.Background())
		cancel()
		_ = p.Stop(ended)
	})
	if err := p.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := p.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ListTools(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// Discovery waits a few seconds for a program that is starting, then
// answers without its instructions and leaves the start running for the
// requests that follow.
func TestDiscoveryDoesNotWaitLongForAProgramThatIsStarting(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		started := make(chan *stuckConn, 1)
		p := NewProxyProvider(stuckTarget(started, 0))
		front := New("front")
		front.AddProvider(p)
		front.AddMiddleware(proxyInstructions{provider: p})

		begin := time.Now()
		cs := connectInternal(t, front, nil)
		waited := time.Since(begin)
		conn := <-started
		p.mu.Lock()
		stillStarting := p.starting != nil
		p.mu.Unlock()
		_ = p.Stop(t.Context())
		<-conn.closed

		if waited != proxyDiscoverWait || cs.InitializeResult().Instructions != "" || !stillStarting {
			t.Fatalf("waited %v for %q; still starting %v", waited, cs.InitializeResult().Instructions, stillStarting)
		}
	})
}
