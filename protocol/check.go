package protocol

import (
	"context"
	"fmt"
	"strings"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/logger"
	"github.com/spf13/cobra"
)

var dropReplicationSlot bool

func init() {
	checkCmd.Flags().BoolVar(&dropReplicationSlot, "drop-replication-slot", false, "Drop the configured replication slot instead of testing the connection (idempotent)")
}

// checkCmd represents the check command
var checkCmd = &cobra.Command{
	Use:   "check",
	Short: "check command",
	PreRunE: func(_ *cobra.Command, _ []string) error {
		// If connector is not set, we are checking the destination
		if destinationConfigPath == "not-set" && configPath == "not-set" {
			return fmt.Errorf("no connector config or destination config provided")
		}

		if dropReplicationSlot && configPath == "not-set" {
			return fmt.Errorf("--drop-replication-slot requires --config")
		}

		// check for destination config
		if destinationConfigPath != "not-set" {
			destinationConfig = &types.WriterConfig{}
			return utils.UnmarshalFile(destinationConfigPath, destinationConfig, true)
		}

		// check for source config
		if configPath != "not-set" {
			return utils.UnmarshalFile(configPath, connector.GetConfigRef(), true)
		}

		return nil
	},
	Run: func(cmd *cobra.Command, _ []string) {
		err := func() error {
			// If connector is not set, we are checking the destination
			if destinationConfigPath != "not-set" {
				// NewWriterPool initializes destination resources and runs Check;
				// close immediately since a check has no further work.
				pool, err := destination.NewWriterPool(cmd.Context(), destinationConfig, nil, batchSize)
				if err != nil {
					return err
				}
				pool.Shutdown(context.Background())
				return nil
			}

			if configPath != "not-set" {
				if dropReplicationSlot {
					return connector.DropReplicationSlot(cmd.Context())
				}
				return connector.Setup(cmd.Context())
			}

			return nil
		}()

		// log success
		message := types.Message{
			Type: types.ConnectionStatusMessage,
			ConnectionStatus: &types.StatusRow{
				Status: types.ConnectionSucceed,
			},
		}
		if err != nil {
			message.ConnectionStatus.Message = err.Error()
			message.ConnectionStatus.Status = types.ConnectionFailed
		} else if configPath != "not-set" {
			// surface non-fatal driver warnings (e.g. auto-created replication slot) on success
			if warnings := connector.Warnings(); len(warnings) > 0 {
				message.ConnectionStatus.Message = strings.Join(warnings, "; ")
			}
		}
		logger.Info(message)
	},
}
