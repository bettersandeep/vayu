# Changelog

All notable vayu-fork changes are documented here. Format based on
[Keep a Changelog](https://keepachangelog.com/); versions follow `vayu-<X.Y.Z>+olake<base>`.

## [vayu-0.1.0+olake0.8.2] - 2026-07-19

First tagged release of the vayu fork (based on upstream olake `v0.8.2`).

### Added
- Optional Postgres replication-slot creation on `check` (`create_slot_if_missing`) + publication listing.
- Idempotent replication-slot drop via `check --drop-replication-slot`.
- `create_slot_if_missing` checkbox in the Postgres CDC UI schema.
- CDC LSN self-healing reconciliation (state / slot / Iceberg witnesses), state-before-ack ordering,
  and `(system_identifier, timeline)` stamping to prevent cross-instance LSN comparison.
- Sentry integration (fatal hook, sync-panic capture) with credential scrubbing.

### Changed
- Destination keys taken from a fresh discover rather than the saved catalog.
- `catalog_name` pattern allows digits.
