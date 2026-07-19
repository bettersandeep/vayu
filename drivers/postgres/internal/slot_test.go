package driver

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestPublicationsHint(t *testing.T) {
	if got := publicationsHint("mydb", nil); got != "no publication exists on this database" {
		t.Errorf("empty list: got %q", got)
	}
	if got := publicationsHint("mydb", []string{"pub_a", "pub_b"}); got != "available publications on mydb: [pub_a, pub_b]" {
		t.Errorf("non-empty list: got %q", got)
	}
}

func TestMapSlotCreateError(t *testing.T) {
	tests := []struct {
		code     string
		expected string
	}{
		{"42501", "REPLICATION attribute"},
		{"53400", "max_replication_slots"},
		{"55000", "wal_level=logical"},
		{"XX000", "failed to create replication slot"}, // unmapped falls through
	}
	for _, tt := range tests {
		// wrapped, as database/sql returns it
		err := fmt.Errorf("exec failed: %w", &pgconn.PgError{Code: tt.code, Message: "server detail"})
		mapped := mapSlotCreateError(err, "test_slot")
		if !strings.Contains(mapped.Error(), tt.expected) {
			t.Errorf("code %s: expected %q in %q", tt.code, tt.expected, mapped.Error())
		}
		if !strings.Contains(mapped.Error(), "test_slot") {
			t.Errorf("code %s: slot name missing from %q", tt.code, mapped.Error())
		}
	}

	plain := mapSlotCreateError(errors.New("connection reset"), "test_slot")
	if !strings.Contains(plain.Error(), "connection reset") {
		t.Errorf("non-pg error not preserved: %q", plain.Error())
	}
}
