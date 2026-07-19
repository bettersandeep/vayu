package driver

import (
	"testing"

	"github.com/datazip-inc/olake/pkg/waljs"
	"github.com/jackc/pglogrepl"
	"github.com/stretchr/testify/require"
)

// Witness fixtures. LSN ordering: lsn10 < lsn20 < lsn30.
const (
	lsn10 = "0/10000000"
	lsn20 = "0/20000000"
	lsn30 = "0/30000000"
)

var (
	idA = serverIdentity{SystemID: "7543110704482908946", Timeline: 1}
	idB = serverIdentity{SystemID: "7543110704482908946", Timeline: 2} // same cluster, WAL fork
	idC = serverIdentity{SystemID: "9999999999999999999", Timeline: 1} // different cluster
)

func lsn(t *testing.T, s string) pglogrepl.LSN {
	t.Helper()
	parsed, err := pglogrepl.ParseLSN(s)
	require.NoError(t, err)
	return parsed
}

func state(lsnStr string, id serverIdentity) waljs.WALState {
	return waljs.WALState{LSN: lsnStr, SystemID: id.SystemID, Timeline: id.Timeline}
}

func meta(entries map[string]waljs.WALState) map[string]waljs.WALState { return entries }

func TestReconcileNormalRun(t *testing.T) {
	// S == F, M == F: witnesses agree.
	d, err := reconcileCDCState(state(lsn20, idA), lsn(t, lsn20), idA,
		meta(map[string]waljs.WALState{"public.t1": state(lsn20, idA)}))
	require.NoError(t, err)
	require.Equal(t, healNone, d.Heal)

	// S == F, no metadata at all (fresh streams).
	d, err = reconcileCDCState(state(lsn20, idA), lsn(t, lsn20), idA, nil)
	require.NoError(t, err)
	require.Equal(t, healNone, d.Heal)
}

func TestReconcileCaseB_CrashAfterCommitBeforeAck(t *testing.T) {
	// M > F: destination holds data the slot has not acknowledged. Replay.
	d, err := reconcileCDCState(state(lsn10, idA), lsn(t, lsn10), idA,
		meta(map[string]waljs.WALState{"public.t1": state(lsn30, idA)}))
	require.NoError(t, err)
	require.Equal(t, healReplay, d.Heal)
	require.Equal(t, lsn(t, lsn30), d.ReplayUntil)
}

func TestReconcileCaseC_StaleState(t *testing.T) {
	// F > S and M == F: ack landed, only the state save was lost. Adopt, no replay.
	d, err := reconcileCDCState(state(lsn10, idA), lsn(t, lsn20), idA,
		meta(map[string]waljs.WALState{"public.t1": state(lsn20, idA)}))
	require.NoError(t, err)
	require.Equal(t, healStaleState, d.Heal)
	require.Zero(t, d.ReplayUntil)
}

func TestReconcileCaseC_StaleStateWithNilMetadataStream(t *testing.T) {
	// A stream with no metadata never had a committed record; it must not
	// block the stale-state heal (the ack only fires after full commit).
	d, err := reconcileCDCState(state(lsn10, idA), lsn(t, lsn20), idA,
		meta(map[string]waljs.WALState{"public.t1": state(lsn20, idA)})) // t2 absent = nil metadata
	require.NoError(t, err)
	require.Equal(t, healStaleState, d.Heal)
}

func TestReconcileCaseCPrime_UnverifiableWindow(t *testing.T) {
	// F > S and no destination witness at all.
	d, err := reconcileCDCState(state(lsn10, idA), lsn(t, lsn20), idA, nil)
	require.NoError(t, err)
	require.Equal(t, healUnverifiableWindow, d.Heal)
}

func TestReconcileCaseD_WALGap(t *testing.T) {
	// F > S and M < F: the slot was advanced past the destination by an
	// external actor. Continue, but report the exact per-stream lost window.
	d, err := reconcileCDCState(state(lsn10, idA), lsn(t, lsn30), idA,
		meta(map[string]waljs.WALState{"public.t1": state(lsn20, idA)}))
	require.NoError(t, err)
	require.Equal(t, healWALGap, d.Heal)
	require.Equal(t, "(0/20000000, 0/30000000]", d.LostWindows["public.t1"])
}

func TestReconcileCaseE_SlotBehindState(t *testing.T) {
	// S > F: slot recreated at an older position or ack lost after state save.
	d, err := reconcileCDCState(state(lsn30, idA), lsn(t, lsn10), idA,
		meta(map[string]waljs.WALState{"public.t1": state(lsn20, idA)}))
	require.NoError(t, err)
	require.Equal(t, healReplay, d.Heal)
	require.Equal(t, lsn(t, lsn30), d.ReplayUntil, "replay bound must be max(S, M)")
}

func TestReconcileCaseF_InstanceChanged(t *testing.T) {
	// Different system identifier: cross-instance LSNs are never compared,
	// even when numerically "ahead" - the old machinery would have treated
	// this stale metadata as a recovery target.
	d, err := reconcileCDCState(state(lsn30, idC), lsn(t, lsn10), idA,
		meta(map[string]waljs.WALState{"public.t1": state(lsn30, idC)}))
	require.NoError(t, err)
	require.Equal(t, healInstanceChanged, d.Heal)
	require.Zero(t, d.ReplayUntil)
}

func TestReconcileCaseF_TimelineFork(t *testing.T) {
	// Same sysid, different timeline (promotion, PITR, blue/green switchover).
	d, err := reconcileCDCState(state(lsn20, idA), lsn(t, lsn20), idB, nil)
	require.NoError(t, err)
	require.Equal(t, healInstanceChanged, d.Heal)
}

func TestReconcileStaleInstanceMetadataIsNoEvidence(t *testing.T) {
	// F > S with metadata stamped by another instance: the witness is dropped
	// (not treated as false evidence), leaving an unverifiable window.
	d, err := reconcileCDCState(state(lsn10, idA), lsn(t, lsn20), idA,
		meta(map[string]waljs.WALState{"public.t1": state(lsn30, idC)}))
	require.NoError(t, err)
	require.Equal(t, healUnverifiableWindow, d.Heal)
}

func TestReconcileLegacyStateWithoutIdentity(t *testing.T) {
	// States and metadata written before identity stamping have empty
	// identities and must keep plain LSN semantics (no spurious Case F).
	legacy := waljs.WALState{LSN: lsn10}
	d, err := reconcileCDCState(legacy, lsn(t, lsn20), idA,
		meta(map[string]waljs.WALState{"public.t1": {LSN: lsn20}}))
	require.NoError(t, err)
	require.Equal(t, healStaleState, d.Heal)
}

func TestReconcileBadStateLSN(t *testing.T) {
	_, err := reconcileCDCState(waljs.WALState{LSN: "garbage"}, lsn(t, lsn20), idA, nil)
	require.Error(t, err)
}
