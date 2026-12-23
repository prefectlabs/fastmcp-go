package fastmcp_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	fastmcp "github.com/prefectlabs/fastmcp-go"
	"github.com/prefectlabs/fastmcp-go/fastmcptest"
)

// blockingServer has a tool that reports on started when it begins, then
// waits for its request's context to end and reports why on ended.
func blockingServer(started chan<- struct{}, ended chan<- error) *fastmcp.Server {
	s := fastmcp.New("blocking", withTestStateKey(), quiet())
	fastmcp.AddTool(s, "block", func(ctx context.Context, _ struct{}) (string, error) {
		started <- struct{}{}
		<-ctx.Done()
		ended <- ctx.Err()
		return "", ctx.Err()
	})
	return s
}

// logLevels sends the level of each message that hides an error.
type logLevels struct {
	slog.Handler
	levels chan slog.Level
}

func (logLevels) Enabled(context.Context, slog.Level) bool { return true }

func (l logLevels) Handle(_ context.Context, r slog.Record) error {
	if strings.Contains(r.Message, "hidden from the client") {
		l.levels <- r.Level
	}
	return nil
}

// Over every transport, what a cancelled call made its handler return is
// logged at Info, since the caller did it.
func TestACancelledCallIsNotLoggedAsAnError(t *testing.T) {
	t.Parallel()
	for _, tr := range fastmcptest.Transports() {
		t.Run(tr.Name, func(t *testing.T) {
			t.Parallel()
			started, levels := make(chan struct{}, 1), make(chan slog.Level, 1)
			logger := slog.New(logLevels{slog.DiscardHandler, levels})
			s := fastmcp.New("masked", withTestStateKey(), fastmcp.WithMaskErrorDetails(), fastmcp.WithLogger(logger))
			fastmcp.AddTool(s, "block", func(ctx context.Context, _ struct{}) (string, error) {
				started <- struct{}{}
				<-ctx.Done()
				return "", ctx.Err()
			})
			c := tr.Connect(t, s)
			ctx, cancel := context.WithCancel(t.Context())
			go func() {
				<-started
				cancel()
			}()

			_, _ = c.CallTool(ctx, "block", nil)

			if got := <-levels; got != slog.LevelInfo {
				t.Fatalf("logged at %v, want INFO", got)
			}
		})
	}
}

func TestCancelingACallCancelsTheHandlerOnEveryTransport(t *testing.T) {
	t.Parallel()
	for _, tr := range fastmcptest.Transports() {
		t.Run(tr.Name, func(t *testing.T) {
			t.Parallel()
			started, ended := make(chan struct{}, 1), make(chan error, 1)
			c := tr.Connect(t, blockingServer(started, ended))
			ctx, cancel := context.WithCancel(t.Context())
			called := make(chan error, 1)
			go func() {
				_, err := c.CallTool(ctx, "block", nil)
				called <- err
			}()

			<-started
			cancel()

			if err := <-called; !errors.Is(err, context.Canceled) {
				t.Fatalf("call returned %v", err)
			}
			if err := <-ended; !errors.Is(err, context.Canceled) {
				t.Fatalf("handler's context ended with %v", err)
			}
		})
	}
}
