package abstract

import (
	"context"
	"errors"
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

type namedDriver struct{ DriverInterface }

func (namedDriver) Type() string { return "stub" }

type slotDropDriver struct {
	DriverInterface
	err error
}

func (s slotDropDriver) DropReplicationSlot(context.Context) error { return s.err }

func TestAbstractDriverDropReplicationSlot(t *testing.T) {
	ctx := context.Background()

	err := NewAbstractDriver(ctx, namedDriver{}).DropReplicationSlot(ctx)
	if err == nil || err.Error() != "driver stub does not support replication slot drop" {
		t.Errorf("driver without support: unexpected error %v", err)
	}

	if err := NewAbstractDriver(ctx, slotDropDriver{}).DropReplicationSlot(ctx); err != nil {
		t.Errorf("supported driver: expected forwarded nil, got %v", err)
	}

	want := errors.New("slot busy")
	if err := NewAbstractDriver(ctx, slotDropDriver{err: want}).DropReplicationSlot(ctx); !errors.Is(err, want) {
		t.Errorf("expected forwarded error %v, got %v", want, err)
	}
}
