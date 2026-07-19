package driver

import (
	"fmt"

	"github.com/datazip-inc/olake/pkg/waljs"
	"github.com/jackc/pglogrepl"
)

// serverIdentity is the WAL coordinate system an LSN belongs to. LSNs are
// byte offsets in one cluster's WAL history line: a different system
// identifier (new cluster: pg_upgrade, dump/restore, recreated instance) or a
// different timeline (WAL fork: PITR, snapshot restore, standby promotion)
// makes numeric comparison meaningless.
type serverIdentity struct {
	SystemID string
	Timeline int32
}

func (s serverIdentity) String() string {
	if s.SystemID == "" {
		return "unknown"
	}
	return fmt.Sprintf("sysid=%s timeline=%d", s.SystemID, s.Timeline)
}

// matches treats an empty identity (recorded before identity stamping) as
// matching, so pre-existing states and metadata keep plain LSN semantics.
func (s serverIdentity) matches(other serverIdentity) bool {
	if s.SystemID == "" {
		return true
	}
	return s.SystemID == other.SystemID && s.Timeline == other.Timeline
}

// healAction doubles as the mismatch_type tag on heal audit records.
type healAction string

const (
	healNone               healAction = ""
	healStaleState         healAction = "stale_state"
	healUnverifiableWindow healAction = "unverifiable_window"
	healWALGap             healAction = "wal_gap"
	healReplay             healAction = "replay"
	healInstanceChanged    healAction = "instance_changed"
)

type reconcileDecision struct {
	Heal healAction
	// ReplayUntil is set for healReplay: records at or below this position are
	// re-deliveries and must dedupe on _olake_id even in append-op mode.
	ReplayUntil pglogrepl.LSN
	// LostWindows maps streamID to the LSN window Postgres has already
	// recycled (healWALGap): unrecoverable from the slot, repair is an
	// operator-owned targeted re-load.
	LostWindows map[string]string
	Detail      string
}

// reconcileCDCState classifies any disagreement between the three cursor
// witnesses and decides how the run continues. It replaces the old strict
// state==confirmed_flush_lsn equality check, which failed the sync on every
// mismatch regardless of direction or cause.
//
// Witnesses:
//
//	S - state cursor (a cache; lost by any crash before process end)
//	F - slot confirmed_flush_lsn (what Postgres will never resend)
//	M - per-stream LSN committed atomically with data in Iceberg (olake_2pc)
//
// The run always resumes streaming from F; the classification only determines
// what the disagreement means, whether replayed records must force dedup, and
// how loudly to report. No case fails the sync and no case triggers a
// backfill: where WAL is gone the heal reports the exact lost window and
// continues (repair is an explicit, separate activity).
func reconcileCDCState(state waljs.WALState, slotFlushLSN pglogrepl.LSN, current serverIdentity, metadata map[string]waljs.WALState) (reconcileDecision, error) {
	// Case F: instance changed. The stored cursor belongs to another WAL
	// coordinate system; no arithmetic on it is meaningful. Auto re-anchor at
	// the slot's position and reset the cursor lineage.
	stateID := serverIdentity{SystemID: state.SystemID, Timeline: state.Timeline}
	if !stateID.matches(current) {
		return reconcileDecision{
			Heal: healInstanceChanged,
			Detail: fmt.Sprintf("source instance changed [%s -> %s]: cursor lineage reset, adopting slot position %s; "+
				"data between the old instance's last committed position and the new slot's creation is unverifiable - "+
				"none is lost if writes were stopped across the migration (bracket rule)", stateID, current, slotFlushLSN),
		}, nil
	}

	stateLSN, err := pglogrepl.ParseLSN(state.LSN)
	if err != nil {
		return reconcileDecision{}, fmt.Errorf("failed to parse state lsn[%s]: %s", state.LSN, err)
	}

	// Collect the destination witness. Metadata stamped by a different
	// instance is excluded from the comparison (no evidence, not false
	// evidence); the Iceberg data itself is untouched.
	perStream := make(map[string]pglogrepl.LSN, len(metadata))
	var maxMeta pglogrepl.LSN
	hasMeta := false
	for streamID, m := range metadata {
		metaID := serverIdentity{SystemID: m.SystemID, Timeline: m.Timeline}
		if !metaID.matches(current) {
			continue
		}
		metaLSN, err := pglogrepl.ParseLSN(m.LSN)
		if err != nil {
			return reconcileDecision{}, fmt.Errorf("failed to parse metadata lsn[%s] of stream[%s]: %s", m.LSN, streamID, err)
		}
		perStream[streamID] = metaLSN
		maxMeta = max(maxMeta, metaLSN)
		hasMeta = true
	}

	switch {
	// Witnesses agree: normal run.
	case stateLSN == slotFlushLSN && (!hasMeta || maxMeta <= slotFlushLSN):
		return reconcileDecision{}, nil

	// Case B/E: the slot is behind what state or the destination already
	// recorded (crash between Iceberg commit and ack, slot recreated at an
	// older position, ack lost after state save). Postgres will resend the
	// window; re-deliveries dedupe on _olake_id.
	case stateLSN > slotFlushLSN || (hasMeta && maxMeta > slotFlushLSN):
		replayUntil := max(stateLSN, maxMeta)
		return reconcileDecision{
			Heal:        healReplay,
			ReplayUntil: replayUntil,
			Detail: fmt.Sprintf("slot[%s] is behind the committed position[%s]: replaying the window; "+
				"re-delivered records are deduplicated on _olake_id (append streams may hold duplicates for downstream dedup)",
				slotFlushLSN, replayUntil),
		}, nil

	// Remaining cases all have slot ahead of state (F > S): the previous run
	// died after acknowledging the slot. The destination witness tells us
	// what the un-persisted window contained.

	// Case C: destination committed exactly up to F - only the state save was
	// lost. Adopting F loses nothing and replays nothing.
	case hasMeta && maxMeta == slotFlushLSN:
		return reconcileDecision{
			Heal: healStaleState,
			Detail: fmt.Sprintf("state[%s] is stale, destination already committed up to slot position[%s]: adopting it; no data loss, no replay",
				stateLSN, slotFlushLSN),
		}, nil

	// Case C': no destination witness at all. The ack only fires after every
	// writer committed, so streams without metadata provably had zero records
	// - but with nothing to cross-check, say so at a higher severity.
	case !hasMeta:
		return reconcileDecision{
			Heal: healUnverifiableWindow,
			Detail: fmt.Sprintf("state[%s] is behind slot position[%s] and no destination metadata exists to verify the window: adopting the slot position; "+
				"if the acknowledging run committed normally (commit strictly precedes ack) nothing was lost", stateLSN, slotFlushLSN),
		}, nil

	// Case D: the slot moved past what the destination has (external
	// consumer, manual advance, recreated slot). Postgres has recycled that
	// WAL; nothing can replay it. Continue and report the exact loss.
	default:
		lost := make(map[string]string, len(perStream))
		for streamID, metaLSN := range perStream {
			if metaLSN < slotFlushLSN {
				lost[streamID] = fmt.Sprintf("(%s, %s]", metaLSN, slotFlushLSN)
			}
		}
		return reconcileDecision{
			Heal:        healWALGap,
			LostWindows: lost,
			Detail: fmt.Sprintf("slot position[%s] is ahead of the destination's committed position[%s] and the WAL between them has been discarded by Postgres: "+
				"continuing from the slot position; the lost windows below need an operator-driven targeted re-load", slotFlushLSN, maxMeta),
		}, nil
	}
}
