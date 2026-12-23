package fastmcp

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestVisibleLogsTheErrorItHides(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	s := New("s", WithMaskErrorDetails(), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))

	err := &failure{call: binding{Method: "tools/call", Name: "login"}, err: errors.New("password=hunter2")}

	got := s.visible(t.Context(), err, err, true)

	if strings.Contains(got.Error(), "hunter2") || !strings.Contains(logs.String(), "hunter2") {
		t.Fatalf("client sees %q; server logged %q", got, logs.String())
	}
}

// What a caller's hang-up makes a handler return is no fault of the
// server's. A cancellation or deadline of any other kind is.
func TestAHiddenErrorIsAnErrorUnlessTheCallerHungUp(t *testing.T) {
	t.Parallel()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	cutOff, cut := context.WithCancelCause(t.Context())
	cut(errStdioCutOff)
	stopping := make(chan struct{})
	close(stopping)
	cutToStop := context.WithValue(canceled, stoppingKey{}, (<-chan struct{})(stopping))
	call := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: "login"}}
	failed := &failure{call: binding{Method: "tools/call", Name: "login"}, err: context.Canceled}
	cases := map[string]struct {
		ctx  context.Context
		req  mcp.Request
		err  error
		want string
	}{
		"the caller hung up on a tool":               {canceled, call, failed, "INFO"},
		"the caller hung up on a list":               {canceled, &mcp.ListToolsRequest{}, context.Canceled, "INFO"},
		"a cancellation while the caller waits":      {t.Context(), call, failed, "ERROR"},
		"a deadline while the caller waits":          {t.Context(), call, &failure{call: failed.call, err: context.DeadlineExceeded}, "ERROR"},
		"the shutdown timeout ended the call":        {cutOff, call, failed, "ERROR"},
		"the server cut the connection to shut down": {cutToStop, call, failed, "ERROR"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var logs bytes.Buffer
			s := New("s", WithMaskErrorDetails(), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))

			_, _ = s.chainError(tc.ctx, tc.req, tc.err)

			if got := logs.String(); !strings.Contains(got, "level="+tc.want+" ") {
				t.Fatalf("logged %s, want it at %s", got, tc.want)
			}
		})
	}
}

func TestErrorResponseMasksWithoutLogging(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	s := New("s", WithMaskErrorDetails(), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	err := &failure{call: binding{Method: "tools/call", Name: "login"}, err: errors.New("password=hunter2")}

	res, rpcErr := s.ErrorResponse(&mcp.CallToolRequest{}, err)

	want := errorResult(errors.New("Error calling tool 'login'"))
	if rpcErr != nil || !reflect.DeepEqual(res, want) || logs.Len() != 0 {
		t.Fatalf("response %+v, %v; server logged %q", res, rpcErr, logs.String())
	}
}

func TestErrorNamesUsePythonQuoting(t *testing.T) {
	t.Parallel()
	for name, want := range map[string]string{
		"雪":                    "'雪'",
		"it's":                 "\"it's\"",
		"it's \"cold\"":        "'it\\'s \"cold\"'",
		"\\\n\r\t":             "'\\\\\\n\\r\\t'",
		"\x07\u200b\U000e0001": "'\\x07\\u200b\\U000e0001'",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if got := errorName(name); got != want {
				t.Errorf("got %q, want %q", got, want)
			}
		})
	}
}
