package abstract

import (
	"context"
	"testing"
)

// stubs satisfy DriverInterface via nil embedding; only the optional
// interfaces under test are implemented.
type plainDriver struct{ DriverInterface }

type warningDriver struct {
	DriverInterface
	warnings []string
}

func (w warningDriver) Warnings() []string { return w.warnings }

func TestAbstractDriverWarnings(t *testing.T) {
	ctx := context.Background()

	if got := NewAbstractDriver(ctx, plainDriver{}).Warnings(); got != nil {
		t.Errorf("driver without Warnings: expected nil, got %v", got)
	}

	want := []string{"slot created"}
	got := NewAbstractDriver(ctx, warningDriver{warnings: want}).Warnings()
	if len(got) != 1 || got[0] != want[0] {
		t.Errorf("expected %v, got %v", want, got)
	}
}
