//go:build unix

package fastmcp_test

import (
	"context"
	"testing"

	fastmcp "github.com/prefectlabs/fastmcp-go"
	"github.com/prefectlabs/fastmcp-go/fastmcptest"
)

// The program has closed its input, so the pipe refuses the next request, but
// it still runs, so nothing has told the proxy so. Windows does not say
// whether a refused request went in, so there the call fails.
func TestACommandProxySendsARequestThePipeRefusedToANewProgram(t *testing.T) {
	t.Parallel()
	proxy := fastmcp.NewProxy("proxy", fastmcp.ProxyCommand(testBinary(t), []string{deafenArg}))
	t.Cleanup(func() { _ = proxy.Shutdown(context.Background()) })
	c := fastmcptest.Connect(t, proxy)
	if _, err := c.CallTool(t.Context(), "deafen", nil); err != nil {
		t.Fatal(err)
	}
	res, err := c.CallTool(t.Context(), "work", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := textOf(t, res); got != "worked" {
		t.Fatalf("got %q", got)
	}
}
