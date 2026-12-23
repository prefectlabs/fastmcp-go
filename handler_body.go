package fastmcp

import (
	"cmp"
	"fmt"
	"net/http"
	"time"
)

// defaultBodyTimeout is the default of [RequestBodyTimeout]. The default
// body limit, 4 MiB, arrives in it at 1.2 Mbit/s.
const defaultBodyTimeout = 30 * time.Second

// RequestBodyTimeout sets how long a request's body may take to arrive once
// its headers have, 30 seconds by default, so a client that never finishes
// one cannot hold the connection and what the server has read of it. The
// MCP endpoint and the oauth package's routes answer a body that is late
// with 408 Request Timeout, any other handler gets an error that wraps
// [os.ErrDeadlineExceeded] from its read, and the connection closes. Raise
// it with [MaxRequestBodyBytes] for a server that takes large bodies.
//
// The time runs only until the body has arrived, so it cuts off neither a
// call that runs longer nor an open subscriptions/listen stream. The
// handlers of [Server.Handler] and [Server.Routes] apply it too, and
// [AuthRoutes] applies the default, unless the program's own [http.Server]
// has a ReadTimeout, which they leave in force.
//
// RequestBodyTimeout panics when d is not positive.
func RequestBodyTimeout(d time.Duration) HandlerOption {
	if d <= 0 {
		panic(fmt.Sprintf("fastmcp: RequestBodyTimeout: %v is not positive", d))
	}
	return func(c *handlerConfig) { c.bodyTimeout = d }
}

// timed returns h with a limit on how long each request's body may take to
// arrive, which is a read deadline on the connection, or over HTTP/2 on the
// stream. net/http lifts it when the body ends, so it does not reach the
// work that follows, and sets its own for a connection's next request. When
// the handler leaves the body unread, it bounds net/http's own wait for the
// rest before it answers.
func (c handlerConfig) timed(h http.Handler) http.Handler {
	timeout := cmp.Or(c.bodyTimeout, defaultBodyTimeout)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		srv, ok := r.Context().Value(http.ServerContextKey).(*http.Server)
		if r.ContentLength != 0 && (!ok || srv.ReadTimeout <= 0) {
			// A writer without deadlines, such as one wrapped by
			// middleware that has no Unwrap, leaves the body untimed.
			_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(timeout))
		}
		h.ServeHTTP(w, r)
	})
}
