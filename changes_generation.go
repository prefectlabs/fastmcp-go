package fastmcp

import "context"

// countGeneration is a change bus listener that counts every change, so
// [ChangeGeneration] moves whenever what a request sees may have changed.
// It runs in the publisher's goroutine, so the count has moved by the time
// the call that made the change returns.
func (s *Server) countGeneration(changeSet) { s.generation.Add(1) }

// ChangeGeneration returns how many times the lists of the server that
// runs the request in ctx have changed, or 0 when ctx is not in a
// request. It moves on every change that can alter what a caller sees:
// [Server.Enable], [Server.Disable], and [Server.EnableOnly], adding or
// removing a component or provider, [Server.AddTransform], [Server.AddVersionFilter], the Notify
// methods, [EnableComponents], [DisableComponents], and [ResetVisibility],
// and any of these on a server mounted on it. The value means nothing
// except by comparison: middleware that keeps something it computed for a
// request, such as a response cache, stores the generation beside it and
// drops it when the generation differs.
//
// It counts changes made in this process. A rule another process writes
// to a shared session store does not move it.
func ChangeGeneration(ctx context.Context) uint64 {
	s, err := ownerOf(ctx)
	if err != nil {
		return 0
	}
	return s.generation.Load()
}
