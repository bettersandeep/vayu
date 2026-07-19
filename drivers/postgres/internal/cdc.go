package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/pkg/waljs"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/logger"
	"github.com/jackc/pglogrepl"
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
	slot, err := waljs.GetSlotPosition(ctx, p.client, p.cdcConfig.ReplicationSlot)
	if err != nil {
		return fmt.Errorf("failed to get slot position: %s", err)
	}

	globalState := p.state.GetGlobal()
	if globalState == nil || globalState.State == nil {
		p.state.SetGlobal(waljs.WALState{LSN: slot.CurrentLSN.String()})
		p.state.ResetStreams()
		if err := waljs.AdvanceLSN(ctx, p.client, p.cdcConfig.ReplicationSlot, slot.CurrentLSN.String()); err != nil {
			return err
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

	var metadataCommittedLSN string
	var finishedStreams []string

	for streamID, rawMtState := range metadataStates {
		if rawMtState == nil {
			// No previous CDC state for this stream (fresh run), skip recovery check.
			continue
		}
		if stMtState, ok := rawMtState.(string); ok {
			var mtState waljs.WALState
			if err := json.Unmarshal([]byte(stMtState), &mtState); err != nil {
				return nil, fmt.Errorf("failed to unmarshal metadata state: %s", err)
			}

			// Recovery is only needed when metadata is strictly AHEAD of state .
			parsedMetaLSN, err := pglogrepl.ParseLSN(mtState.LSN)
			if err != nil {
				return nil, fmt.Errorf("failed to parse metadata LSN %q: %s", mtState.LSN, err)
			}
			parsedStateLSN, err := pglogrepl.ParseLSN(postgresGlobalState.LSN)
			if err != nil {
				return nil, fmt.Errorf("failed to parse global state LSN %q: %s", postgresGlobalState.LSN, err)
			}
			if parsedMetaLSN > parsedStateLSN {
				// metadata ahead of state: genuine crash-recovery path
				metadataCommittedLSN = mtState.LSN
				finishedStreams = append(finishedStreams, streamID)
			}
			// state >= metadata: blank sync scenario — stream forward normally
		} else {
			return nil, fmt.Errorf("failed to typecast metadata state of type[%T] to string", rawMtState)
		}
	}

	var remainingStreams []types.StreamInterface
	// recoveryLSN is non-nil only when we need a bounded recovery sync; in the
	// normal path it stays nil so NewReplicator uses the live IdentifySystem LSN.
	var recoveryLSN *pglogrepl.LSN

	if len(finishedStreams) > 0 {
		// recovery sync required: read up to the LSN stored in the Iceberg metadata
		parsed, err := pglogrepl.ParseLSN(metadataCommittedLSN)
		if err != nil {
			return nil, fmt.Errorf("failed to parse recovery LSN %q: %s", metadataCommittedLSN, err)
		}
		recoveryLSN = &parsed

		finishedStreamSet := types.NewSet(finishedStreams...)
		_ = utils.ForEach(p.streams, func(stream types.StreamInterface) error {
			if exists := finishedStreamSet.Exists(stream.ID()); !exists {
				logger.Infof("Running recovery sync for stream[%s]", stream.ID())
				remainingStreams = append(remainingStreams, stream)
			}
			return nil
		})
	} else {
		remainingStreams = p.streams
	}

	config, err := p.prepareWALJSConfig(remainingStreams...)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare wal config: %s", err)
	}

	slot, err := waljs.GetSlotPosition(ctx, p.client, p.cdcConfig.ReplicationSlot)
	if err != nil {
		return nil, fmt.Errorf("failed to get slot position: %s", err)
	}

	replicator, err := waljs.NewReplicator(ctx, config, slot, recoveryLSN, p.dataTypeConverter)
	if err != nil {
		return nil, fmt.Errorf("failed to create wal connection: %s", err)
	}

	// persist replicator for post cdc
	p.replicator = replicator

	// validateGlobalState ensures slot and state agree before WAL replay begins.
	// Skip when remainingStreams is empty (all streams already committed in Iceberg), or
	// when slot.confirmed_flush_lsn already equals the metadata-committed recovery LSN —
	// the prior sync ack'd the slot but crashed before saving state, so all syncs were already committed
	slotAtMetadataLSN := recoveryLSN != nil && slot.LSN == *recoveryLSN
	if len(remainingStreams) > 0 && !slotAtMetadataLSN {
		if err := validateGlobalState(postgresGlobalState, slot.LSN); err != nil {
			return nil, fmt.Errorf("%s: invalid global state: %s", constants.ErrNonRetryable, err)
		}
	} else {
		logger.Infof("all streams already committed in destination, skipping state LSN validation")
	}

	// choose replicator via factory based on OutputPlugin config (default wal2json)
	err = p.replicator.StreamChanges(ctx, p.client, callback)
	if err != nil {
		return nil, err
	}

	// In recovery mode the replicator exits as soon as ClientXLogPos >= recoveryLSN,
	// which means ClientXLogPos may overshoot (e.g. land on the next WAL boundary or a
	// keepalive ServerWALEnd).  If we let that overshoot propagate, PostCDC will
	// acknowledge the slot past the recovery target, permanently skipping any WAL
	// records that fall between the target and the overshoot.
	// Fix: pin ClientXLogPos to the exact recovery LSN so that both the Iceberg
	// metadata state (returned here) and the PostCDC slot acknowledgement land on
	// the same position that Iceberg already committed.
	if recoveryLSN != nil {
		p.replicator.Socket().ClientXLogPos = *recoveryLSN
		return waljs.WALState{LSN: metadataCommittedLSN}, nil
	}

	finalLSN := p.replicator.Socket().ClientXLogPos.String()
	return waljs.WALState{LSN: finalLSN}, nil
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
		finalLSN := socket.ClientXLogPos.String()
		// Acknowledge the replication slot BEFORE writing the state file.
		// If the ack fails the state stays at its old value, so both the slot and
		// the state file remain consistent and the next run can simply retry.
		if err := waljs.AcknowledgeLSN(ctx, p.client, socket, false); err != nil {
			return err
		}
		p.state.SetGlobal(waljs.WALState{LSN: finalLSN})
		return nil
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

// createReplicationSlot creates a pgoutput logical replication slot after
// verifying the configured publication exists.
func (p *Postgres) createReplicationSlot(ctx context.Context, conn *sqlx.DB, cdc *CDC) error {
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

func validateGlobalState(postgresGlobalState waljs.WALState, confirmedFlushLSN pglogrepl.LSN) error {
	// global state exist check for cursor and cursor mismatch
	if postgresGlobalState.LSN == "" {
		return fmt.Errorf("%w: lsn is empty, please proceed with clear destination", constants.ErrNonRetryable)
	} else {
		parsed, err := pglogrepl.ParseLSN(postgresGlobalState.LSN)
		if err != nil {
			return fmt.Errorf("failed to parse stored lsn[%s]: %s", postgresGlobalState.LSN, err)
		}
		// failing sync when lsn mismatch found (from state and confirmed flush lsn), as otherwise on backfill, duplication of data will occur
		// suggesting to proceed with clear destination
		if parsed != confirmedFlushLSN {
			return fmt.Errorf("%w: lsn mismatch, please proceed with clear destination. lsn saved in state [%s] current lsn [%s]", constants.ErrNonRetryable, parsed, confirmedFlushLSN)
		}
	}
	return nil
}
