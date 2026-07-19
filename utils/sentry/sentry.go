// Package sentryutil wraps sentry-go for error monitoring in connector drivers.
// It must not import the logger package (logger imports this package).
package sentryutil

import (
	"fmt"
	"os"
	"regexp"
	"time"

	"github.com/getsentry/sentry-go"
)

var (
	// scrubbers redact credentials and query text from anything sent to Sentry.
	uriCredsRe = regexp.MustCompile(`://[^/@\s]+@`)
	awsKeyRe   = regexp.MustCompile(`AKIA[A-Z0-9]{16}`)
	queryRe    = regexp.MustCompile(`(?i)(query|statement):[^\n]*`)
)

func scrub(s string) string {
	s = uriCredsRe.ReplaceAllString(s, "://***@")
	s = awsKeyRe.ReplaceAllString(s, "AKIA****************")
	s = queryRe.ReplaceAllString(s, "$1: [REDACTED]")
	return s
}

// Init initializes Sentry. It is a no-op when SENTRY_DSN is not set.
func Init() {
	dsn := os.Getenv("SENTRY_DSN")
	if dsn == "" {
		return
	}

	err := sentry.Init(sentry.ClientOptions{
		Dsn:              dsn,
		Environment:      os.Getenv("SENTRY_ENVIRONMENT"),
		Release:          os.Getenv("DRIVER_VERSION"),
		AttachStacktrace: true,
		TracesSampleRate: 0,
		BeforeSend: func(event *sentry.Event, _ *sentry.EventHint) *sentry.Event {
			event.Message = scrub(event.Message)
			for i := range event.Exception {
				event.Exception[i].Value = scrub(event.Exception[i].Value)
			}
			return event
		},
	})
	if err != nil {
		// logger is unavailable here (import cycle); stderr is the best we can do.
		fmt.Fprintf(os.Stderr, "sentry init failed: %s\n", err)
	}
}

// CaptureError sends err to Sentry with optional tags. No-op if Sentry is not initialized.
func CaptureError(err error, tags map[string]string) {
	if err == nil {
		return
	}
	sentry.WithScope(func(scope *sentry.Scope) {
		if len(tags) > 0 {
			scope.SetTags(tags)
		}
		sentry.CaptureException(err)
	})
}

// CaptureAndFlush captures err and flushes with a 2s timeout. Use on fatal paths
// where the process exits immediately after.
func CaptureAndFlush(err error, tags map[string]string) {
	CaptureError(err, tags)
	sentry.Flush(2 * time.Second)
}

// Flush waits up to 2s for buffered events to be sent.
func Flush() {
	sentry.Flush(2 * time.Second)
}
