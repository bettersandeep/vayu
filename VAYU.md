# Vayu fork

Vayu is a customized fork of [datazip-inc/olake](https://github.com/datazip-inc/olake).
This document tracks what the fork adds on top of upstream; the base OLake docs still apply.

**Upstream base:** olake `v0.8.2`

## Custom features

- **Optional replication-slot creation (deferred)** - with `create_slot_if_missing`, the slot is
  created on the first job run rather than at source validation, so WAL retention only starts when
  a job actually consumes it. `check` validates that the slot is creatable (publication exists) and
  reports that it will be created at job start; PreCDC creates it idempotently and recreates it if
  it was dropped between runs. Publications are listed but never created.
- **Idempotent slot drop** - `check --drop-replication-slot` drops the configured slot; safe to
  re-run.
- **CDC UI schema** - renders the `create_slot_if_missing` checkbox in the Postgres CDC config.
- **CDC LSN self-healing reconciliation** - replaces the strict `state == confirmed_flush_lsn`
  check with a classifier over three witnesses (state cursor, slot `confirmed_flush_lsn`, and the
  per-stream Iceberg `olake_2pc` LSN). It classifies every disagreement (stale state, WAL gap,
  replay, instance change) and continues from the slot position with an audit trail instead of
  failing the sync. State is persisted before the slot ack, and `(system_identifier, timeline)`
  is stamped so cross-instance LSNs are never compared.
- **Destination keys from fresh discover** - takes `source_defined_primary_key` from a fresh
  discover instead of the saved catalog, keeping destination-key selection correct.
- **Sentry integration** - fatal hook + sync-panic capture, with credential/query scrubbing.
- **catalog_name** - allow digits in the pattern.

## Versioning

- Release tags: `vayu-<X.Y.Z>+olake<upstream-base>` (e.g. `vayu-0.1.0+olake0.8.2`). The `+olake…`
  half records the upstream base; the vayu half is this fork's own SemVer line.
- Container image tags map `+` → `-` (Docker tags cannot contain `+`):
  git `vayu-0.1.0+olake0.8.2` → image `vayu-0.1.0-olake0.8.2`.
- The cross-component set that deploys together is pinned in
  [`vayu-release.yaml`](https://github.com/bettersandeep/vayu-helm/blob/vayu-main/vayu-release.yaml)
  (in the vayu-helm repo), tagged `vayu-platform-<X.Y.Z>`.

## Branch model & contributing

- `upstream` / `master` - pristine mirror of upstream OLake; used as the merge base for syncs.
  Never commit here.
- `vayu-main` - the protected integration/release branch. **Direct pushes are blocked**; all
  changes land via pull requests.
- `feature/*` - branch off `vayu-main`, open a PR back into it. Update `VAYU.md` and
  `CHANGELOG.md` as part of the PR.
- Sync upstream by merging `upstream` into `vayu-main` (never rebase the shared release branch).
