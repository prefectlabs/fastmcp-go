package fastmcp_test

import (
	"bufio"
	"errors"
	"io"
	"net/http"
	"testing"
	"testing/synctest"
	"time"
)

// Run closes a keep-alive connection that has been idle for 620 seconds. A
// program's own http.Server keeps the timeouts the program gave it.
func TestAnIdleConnectionIsClosed(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		own  *http.Server
		want time.Duration
	}{
		"under Run":                            {nil, 620 * time.Second},
		"under a server with its own timeout":  {&http.Server{ReadHeaderTimeout: time.Second, IdleTimeout: time.Minute}, time.Minute},
		"under a server that sets no idle one": {&http.Server{ReadHeaderTimeout: time.Second}, 0},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, _ := bodyServer()
				conn := serveInBubble(t, s, tc.own).dial()
				defer func() { _ = conn.Close() }()
				_, err := io.WriteString(conn, "GET /hook HTTP/1.1\r\nHost: 127.0.0.1:8000\r\n\r\n")
				if err != nil {
					t.Fatal(err)
				}
				answered := bufio.NewReader(conn)
				resp, err := http.ReadResponse(answered, nil)
				if err != nil || resp.StatusCode != http.StatusOK {
					t.Fatalf("got %v, %v", resp, err)
				}
				_ = resp.Body.Close()
				idle := time.Now()
				_ = conn.SetReadDeadline(idle.Add(time.Hour))

				_, err = answered.ReadByte()

				var got time.Duration
				if errors.Is(err, io.EOF) {
					got = time.Since(idle)
				}
				if got != tc.want {
					t.Fatalf("closed after %v with %v, want %v", got, err, tc.want)
				}
			})
		})
	}
}
