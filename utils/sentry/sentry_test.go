package sentryutil

import "testing"

func TestScrub(t *testing.T) {
	cases := map[string]string{
		"postgres://user:pass@host:5432/db":         "postgres://***@host:5432/db",
		"key AKIAIOSFODNN7EXAMPLE leaked":           "key AKIA**************** leaked",
		"failed query: SELECT ssn FROM users\nnext": "failed query: [REDACTED]\nnext",
		"Statement: INSERT INTO t VALUES (1)":       "Statement: [REDACTED]",
		"plain error message":                       "plain error message",
	}
	for in, want := range cases {
		if got := scrub(in); got != want {
			t.Errorf("scrub(%q) = %q, want %q", in, got, want)
		}
	}
}
