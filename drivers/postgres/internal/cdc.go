package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/pkg/waljs"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/logger"
	sentryutil "github.com/datazip-inc/olake/utils/sentry"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jmoiron/sqlx"
)

func (p *Postgres) prepareWALJSConfig(streams ...types.StreamInterface) (*waljs.Config, error) {
	if !p.CDCSupport {
		return nil, fmt.Errorf("invalid call; %s not running in CDC mode", p.Type())
	}

	tlsConfig, err := p.config.buildTLSConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to build tls config for wal replication: %s", err)
	}

	return &waljs.Config{
		Connection:          *p.config.Connection,
		SSHClient:           p.sshClient,
		ReplicationSlotName: p.cdcConfig.ReplicationSlot,
		InitialWaitTime:     time.Duration(p.cdcConfig.InitialWaitTime) * time.Second,
		Tables:              types.NewSet(streams...),
		TLSConfig:           tlsConfig,
		Publication:         p.cdcConfig.Publication,
	}, nil
}

func (p *Postgres) ChangeStreamConfig() (bool, bool, bool) {
	return true, false, false // sequential change stream
}

func (p *Postgres) PreCDC(ctx context.Context, streams []types.StreamInterface) error {
	// Deferred slot creation: create the configured slot on the first job run
	// (or after it was dropped) rather than at source validation, so WAL
	// retention only starts when a job actually consumes the slot. Idempotent.
	if p.cdcConfig.CreateSlotIfMissing {
		exists, err := doesReplicationSlotExists(ctx, p.client, p.cdcConfig.ReplicationSlot, p.cdcConfig.Publication, p.config.Database)
		if err != nil && !strings.Contains(err.Error(), "sql: no rows in result set") {
			return fmt.Errorf("failed to check replication slot '%s': %s", p.cdcConfig.ReplicationSlot, err)
		}
		if !exists {
			if err := p.createReplicationSlot(ctx, p.client, &p.cdcConfig); err != nil {
				return err
			}
			logger.Infof("created replication slot '%s' at job start (plugin pgoutput)", p.cdcConfig.ReplicationSlot)
		}
	}

	slot, err := waljs.GetSlotPosition(ctx, p.client, p.cdcConfig.ReplicationSlot)
	if err != nil {
		return fmt.Errorf("failed to get slot position: %s", err)
	}

	globalState := p.state.GetGlobal()
	if globalState == nil || globalState.State == nil {
		allStrictCDC := len(streams) > 0
		for _, stream := range streams {
			if stream.GetStream().SyncMode != types.STRICTCDC {
				allStrictCDC = false
				break
			}
		}
		if allStrictCDC {
			// CDC-only job: anchor at the slot's confirmed_flush instead of
			// advancing to the current WAL position. There is no backfill to
			// cover the window between slot creation and first run, so slot
			// creation is the deterministic handoff point for any external
			// historical load.
			p.state.SetGlobal(waljs.WALState{LSN: slot.LSN.String()})
			p.state.ResetStreams()
		} else {
			p.state.SetGlobal(waljs.WALState{LSN: slot.CurrentLSN.String()})
			p.state.ResetStreams()
			if err := waljs.AdvanceLSN(ctx, p.client, p.cdcConfig.ReplicationSlot, slot.CurrentLSN.String()); err != nil {
				return err
			}
		}
	}
	p.streams = streams
	return nil
}

func (p *Postgres) StreamChanges(ctx context.Context, _ int, metadataStates map[string]any, callback abstract.CDCMsgFn) (any, error) {
	var postgresGlobalState waljs.WALState
	rawGlobalState := p.state.GetGlobal()
	if err := utils.Unmarshal(rawGlobalState.State, &postgresGlobalState); err != nil {
		return nil, fmt.Errorf("failed to unmarshal global state: %s", err)
	}

	// Parse the destination witness: per-stream LSNs committed atomically with
	// the data in Iceberg (olake_2pc). Streams with nil metadata never had a
	// CDC record committed.
	metadata := make(map[string]waljs.WALState, len(metadataStates))
	for streamID, rawMtState := range metadataStates {
		if rawMtState == nil {
			continue
		}
		stMtState, ok := rawMtState.(string)
		if !ok {
			return nil, fmt.Errorf("failed to typecast metadata state of type[%T] to string", rawMtState)
		}
		var mtState waljs.WALState
		if err := json.Unmarshal([]byte(stMtState), &mtState); err != nil {
			return nil, fmt.Errorf("failed to unmarshal metadata state: %s", err)
		}
		metadata[streamID] = mtState
	}

	config, err := p.prepareWALJSConfig(p.streams...)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare wal config: %s", err)
	}

	slot, err := waljs.GetSlotPosition(ctx, p.client, p.cdcConfig.ReplicationSlot)
	if err != nil {
		return nil, fmt.Errorf("failed to get slot position: %s", err)
	}

	replicator, err := waljs.NewReplicator(ctx, config, slot, p.dataTypeConverter)
	if err != nil {
		return nil, fmt.Errorf("failed to create wal connection: %s", err)
	}

	// persist replicator for post cdc
	p.replicator = replicator
	socket := replicator.Socket()

	// Reconcile the three cursor witnesses instead of demanding strict
	// state == confirmed_flush_lsn equality. Streaming always resumes from the
	// slot's confirmed_flush position; the decision only controls replay
	// dedup and how the disagreement is reported.
	decision, err := reconcileCDCState(
		postgresGlobalState,
		slot.LSN,
		serverIdentity{SystemID: socket.SystemID, Timeline: socket.Timeline},
		metadata,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to reconcile cdc state: %s", err)
	}
	applyHeal(decision, socket)

	err = p.replicator.StreamChanges(ctx, p.client, callback)
	if err != nil {
		return nil, err
	}

	return waljs.WALState{
		LSN:      socket.ClientXLogPos.String(),
		SystemID: socket.SystemID,
		Timeline: socket.Timeline,
	}, nil
}

// applyHeal reports a self-heal decision (job log + Sentry, tagged with the
// mismatch type) and arms the replay window on the socket. Heals are loud by
// design: a silent correction would hide the one time it papers over a real
// problem.
func applyHeal(decision reconcileDecision, socket *waljs.Socket) {
	if decision.Heal == healNone {
		return
	}
	if decision.Heal == healReplay {
		socket.ReplayUntil = decision.ReplayUntil
	}
	msg := fmt.Sprintf("cdc self-heal [%s]: %s", decision.Heal, decision.Detail)
	for streamID, window := range decision.LostWindows {
		msg += fmt.Sprintf("; stream[%s] lost window %s", streamID, window)
	}
	logger.Warn(msg)
	sentryutil.CaptureError(fmt.Errorf("%s", msg), map[string]string{"mismatch_type": string(decision.Heal)})
}

func (p *Postgres) PostCDC(ctx context.Context, _ int) error {
	if p.replicator == nil {
		return nil
	}
	defer waljs.Cleanup(ctx, p.replicator.Socket())
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		socket := p.replicator.Socket()
		// Persist state BEFORE acknowledging the slot: a crash between the two
		// leaves state ahead of the slot, which the next run replays safely
		// (re-deliveries dedupe on _olake_id). The reverse order left the slot
		// ahead of state, which needs the Iceberg witness to prove no data was
		// skipped.
		p.state.SetGlobal(waljs.WALState{
			LSN:      socket.ClientXLogPos.String(),
			SystemID: socket.SystemID,
			Timeline: socket.Timeline,
		})
		return waljs.AcknowledgeLSN(ctx, p.client, socket, false)
	}
}

func listPublications(ctx context.Context, conn *sqlx.DB) ([]string, error) {
	var publications []string
	err := conn.SelectContext(ctx, &publications, `SELECT pubname FROM pg_publication ORDER BY pubname`)
	return publications, err
}

// publicationsHint tells the user what publications exist; OLake only lists
// publications, it never creates or suggests SQL for them.
func publicationsHint(database string, publications []string) string {
	if len(publications) == 0 {
		return "no publication exists on this database"
	}
	return fmt.Sprintf("available publications on %s: [%s]", database, strings.Join(publications, ", "))
}

// mapSlotCreateError translates pg_create_logical_replication_slot SQLSTATEs
// into actionable messages.
func mapSlotCreateError(err error, slotName string) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "42501": // insufficient_privilege
			return fmt.Errorf("failed to create replication slot '%s': user lacks the REPLICATION attribute (on RDS/Aurora grant the rds_replication role): %s", slotName, pgErr.Message)
		case "53400": // configuration_limit_exceeded
			return fmt.Errorf("failed to create replication slot '%s': all replication slots are in use; drop an unused slot or raise max_replication_slots: %s", slotName, pgErr.Message)
		case "55000": // object_not_in_prerequisite_state
			return fmt.Errorf("failed to create replication slot '%s': logical decoding requires wal_level=logical; update postgresql.conf and restart the server: %s", slotName, pgErr.Message)
		}
	}
	return fmt.Errorf("failed to create replication slot '%s': %s", slotName, err)
}

// mapSlotDropError translates pg_drop_replication_slot SQLSTATEs into
// actionable messages.
func mapSlotDropError(err error, slotName string) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "42501": // insufficient_privilege
			return fmt.Errorf("failed to drop replication slot '%s': user must be a superuser or the slot's owner (on RDS/Aurora grant the rds_replication role): %s", slotName, pgErr.Message)
		case "55006": // object_in_use
			return fmt.Errorf("replication slot '%s' is in use - cancel running syncs and retry: %s", slotName, pgErr.Message)
		}
	}
	return fmt.Errorf("failed to drop replication slot '%s': %s", slotName, err)
}

// validateSlotCreationPrereqs checks everything required to create a pgoutput
// slot without creating it, so source validation (`check`) can confirm a slot
// is creatable while deferring the actual creation to the first job run.
func (p *Postgres) validateSlotCreationPrereqs(ctx context.Context, conn *sqlx.DB, cdc *CDC) error {
	publications, err := listPublications(ctx, conn)
	if err != nil {
		return fmt.Errorf("failed to list publications: %s", err)
	}
	hint := publicationsHint(p.config.Database, publications)
	if cdc.Publication == "" {
		return fmt.Errorf("publication required for pgoutput slot creation; %s", hint)
	}
	if !slices.Contains(publications, cdc.Publication) {
		return fmt.Errorf("publication '%s' not found; %s", cdc.Publication, hint)
	}
	return nil
}

// createReplicationSlot creates a pgoutput logical replication slot after
// verifying the configured publication exists.
func (p *Postgres) createReplicationSlot(ctx context.Context, conn *sqlx.DB, cdc *CDC) error {
	if err := p.validateSlotCreationPrereqs(ctx, conn, cdc); err != nil {
		return err
	}

	if _, err := conn.ExecContext(ctx, `SELECT pg_create_logical_replication_slot($1, 'pgoutput')`, cdc.ReplicationSlot); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "42710" { // duplicate_object: lost a concurrent creation race, slot exists now
			logger.Infof("replication slot '%s' was created concurrently, treating as existing", cdc.ReplicationSlot)
			return nil
		}
		return mapSlotCreateError(err, cdc.ReplicationSlot)
	}
	logger.Infof("created replication slot '%s' with plugin pgoutput", cdc.ReplicationSlot)
	return nil
}

func doesReplicationSlotExists(ctx context.Context, conn *sqlx.DB, slotName string, publication string, database string) (bool, error) {
	var exists bool
	err := conn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1 AND database = current_database())`, slotName).Scan(&exists)
	if err != nil {
		return false, err
	}

	return exists, validateReplicationSlot(ctx, conn, slotName, publication)
}

func validateReplicationSlot(ctx context.Context, conn *sqlx.DB, slotName string, publication string) error {
	slot := waljs.ReplicationSlot{}
	err := conn.GetContext(ctx, &slot, fmt.Sprintf(waljs.ReplicationSlotTempl, slotName))
	if err != nil {
		return err
	}

	if slot.SlotType != "logical" {
		return fmt.Errorf("only logical slots are supported: %s", slot.SlotType)
	}

	logger.Debugf("replication slot[%s] with pluginType[%s] found", slotName, slot.Plugin)
	if slot.Plugin == "pgoutput" && publication == "" {
		return fmt.Errorf("publication is required for pgoutput")
	}
	return nil
}

