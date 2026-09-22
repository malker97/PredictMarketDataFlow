# Stop and catalog checks

## Explicit identities

Both commands require a freshly observed validator `timestamp-PID` run ID and
marketdata `InvocationID`. There are no historical run/PID defaults. The current
validator must hold writable descriptors for both raw and reference output inodes, the first complete rows
must belong to the requested run, and its run timestamp must be within the current
process's startup. A changed/missing identity refuses the operation.

```sh
python3 stop_for_release.py vm "$EXPECTED_RUN" "$EXPECTED_MD_INV" "$STOP_RECEIPT_DIR"
python3 check_catalog.py vm "$EXPECTED_RUN" "$EXPECTED_MD_INV" "$CATALOG_RECEIPT_DIR"
```

Use `aws` for the AWS local profile. Receipt directories must be new. These commands
are executed on the selected host, not through SSH by either script. Run
`check_catalog.py` after the validator has started its warmup and written both run
outputs; it is not a pre-validator-start health check.

## Stop behavior

1. Record identities, full current raw/reference prefix lengths and SHA256, and
   immutable START/RUN/window/continuity/breach/baseline controls. `BEFORE.json` also
   records initial properties for all four timer classes before any stop action;
   the caller can restore only the timers that were originally active. No unit is
   disabled and this helper never auto-restarts a timer.
2. Stop storage, recording-retention and native health/verdict **timers**. Wait for
   their already-running oneshots and the archive oneshot to finish normally. No
   oneshot is killed; the default common waiting budget is 600 seconds.
3. Recheck process identities; stop validator, then marketdata, then dashboard.
   Redis is untouched. The marketdata subprocess gets 660 seconds, exceeding the
   current unit's 10-minute recorder close budget; validator/dashboard retain
   their separate limits. Validate normal service exit and matching raw/reference FINAL.
4. Verify original byte prefixes and controls remain intact; record final full-file
   SHA256/lengths. Leave every file in place for the caller's full archive. No
   truncate, delete, rewrite, rollback start, or history reset is performed.

Native `SOAK-VERDICT.txt` and `health-log.jsonl` may finish updating during the
oneshot drain; they are frozen and checked after that drain. Immutable controls are
checked before and after, including any breach newly produced during drain.

T3.1p can legitimately write a FINAL with `latest_round.complete=false` after an
explicit stop. This is retained, never converted into acceptance. Freeze and audit
the **latest** completed-window boundary before requesting a warmup stop. At the
four-hour boundary, use `latest_round.completed_at_ms` (not a repeated summary's
`generated_at_ms`), freeze exact raw/reference prefixes, and keep services running
if desired. Full later tails and any STOP partial/FINAL belong in the full archive.

If an old binary is killed by its systemd stop timeout, omits FINAL, or a oneshot
fails, the command exits nonzero and retains the files and STOP.json failure receipt.
It does not continue stopping later data services after an earlier failure. The
receipt records which timers/services were already stopped; it does not auto-restart
anything. `success` means normal stop and byte preservation, not a canary verdict.

## Catalog and P1 readiness

`check_catalog.py` uses the installed collector's unchanged `--validate-comparison`
criterion. It reads the source's Redis primary role, producer epoch, source gate and
catalog before/after the per-asset checks. Normal heartbeat/publication timestamps
may advance. The producer/global epoch/raw-gap/writer/state token, producer epoch,
and complete asset-to-condition membership must remain stable.

For every catalog asset it atomically MGETs live top, snapshot, reference evidence
and lifecycle. The three documents must describe one version/book and the lifecycle
must bind that version to the current producer epoch. Evidence must contain an
untruncated Complete positive causal root, consistent verified states and recovery token,
healthy raw/journal writers, durable equal accepted/persisted checkpoints, and a
completed ingress fence. The comparison's locator must identify the same producer
and root. Reference evidence has no `state` field: its existence and these fields
express Ready, while `state=ready` belongs to the source gate.

The named journal/index inodes must be open for writing in the current MD process; the journal's
complete tail must name that producer. The active journal ending in an in-progress
partial line is a safe refusal; retry after it is flushed. This readiness check does
not scan/replay the entire recording or replace the proof verifier.

Defaults are a 90-second gate freshness and 150-second asset publication freshness.
`--redis-url` defaults to local port 6379. Keep credentials in `REDISCLI_AUTH`, not a
password-bearing URL. Only ROLE/GET/MGET commands are permitted. All responses and
failure receipts are retained in the selected audit directory; running data is not
modified. A healthy comparison or zero candidates never sets an actual proof verdict:
`actual_reconciliation_proven=false`, `reconciliation_coverage=not_evaluated` remain
explicit even when `proof_readiness_pass=true`.

## Focused local tests

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s infra/release -p 'test_stop_for_release.py'
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s infra/release -p 'test_check_catalog.py'
```

The readiness address checks now follow T1.4d's explicit `root_input` plus
`replay_dependency` model. The two new fields must be paired non-null objects with
known fields and strict unsigned integer types:

- With both fields absent, legacy rules are unchanged: positive raw root/tail,
  `root_raw <= tail_raw <= max_raw <= persisted_raw`.
- `main_raw {raw_record_id}` must exactly match the descriptor's real positive
  `root_raw_record_id`. The dependency minimum is not substituted for that receipt.
- `journal_commit {causal_seq}` must exactly match the positive causal root; its
  descriptor has no raw root. No zero sentinel or other raw ID is manufactured.
- Causal bounds are `origin <= root <= tail <= persisted_causal`. Concrete raw
  dependencies have their own `min_raw <= max_raw <= persisted_raw` bounds; every
  present root/tail raw address lies inside that range. A modern raw tail may be
  absent, and later causal work may refer to an earlier raw ID, so no raw root/tail
  ordering is inferred for modern records.
- A standalone journal-only root follows exactly `ReferenceLineageDescriptor::is_journal_only`:
  Complete/nontruncated, `journal_commit.causal_seq == root == dependency.origin`,
  and root raw, tail raw, max raw and dependency min raw are all None. Half-empty
  dependencies, zero placeholders, a borrowed raw ID or an earlier origin refuse
  readiness. The journal must still be durable through the actual tail.
- A journal-only lineage does not imply that the source's global raw checkpoint is
  zero. Its independent raw writer, accepted/persisted counts, gap and completed
  ingress fence must remain healthy/stable. Later main-WS input can add real min/max
  raw bounds while the same journal root remains unchanged.

The tests contain producer-derived target shapes inside explicitly mocked publication
and process envelopes. They validate readiness contracts; actual graph replay is
covered by the marketdata/validator and portable native proof regressions.
