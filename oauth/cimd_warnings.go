package oauth

import (
	"log/slog"
	"sync"
	"time"
)

// Limits on the warnings about client ID metadata documents and
// assertions. Any request can cause one, so without a limit a stranger
// could fill the log.
const (
	cimdMaxWarnings      = 10
	cimdWarningsInterval = time.Minute
)

// limitedWarnings logs each message at most cimdMaxWarnings times in a
// cimdWarningsInterval, and says in the next one how many it left out. Its
// messages are constants. It is safe for concurrent use.
type limitedWarnings struct {
	logger *slog.Logger
	now    func() time.Time

	mu     sync.Mutex
	counts map[string]*warningCount
}

// warningCount counts a message since a time.
type warningCount struct {
	since              time.Time
	logged, suppressed int
}

func newLimitedWarnings(logger *slog.Logger, now func() time.Time) *limitedWarnings {
	return &limitedWarnings{logger: logger, now: now, counts: map[string]*warningCount{}}
}

// warn logs message with args. A caller shortens what a stranger wrote.
func (l *limitedWarnings) warn(message string, args ...any) {
	l.mu.Lock()
	now := l.now()
	count := l.counts[message]
	if count == nil {
		count = &warningCount{since: now}
		l.counts[message] = count
	}
	suppressed := 0
	if now.Sub(count.since) >= cimdWarningsInterval {
		suppressed = count.suppressed
		*count = warningCount{since: now}
	}
	if count.logged >= cimdMaxWarnings {
		count.suppressed++
		l.mu.Unlock()
		return
	}
	count.logged++
	l.mu.Unlock()
	if suppressed > 0 {
		args = append(args, "suppressed", suppressed)
	}
	l.logger.Warn(message, args...)
}
