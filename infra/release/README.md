# Exact-source releases and bounded VM windows

Run these Python 3.11+ tools on the selected Linux host. They use the standard
library and the project's existing native collectors. They require explicit paths
and identities; none connects over SSH or infers a replacement validator run.

1. `package_release.py REPO FULL_COMMIT NEW_RELEASE --target-dir CACHE` exports the
   exact commit, builds all four Linux binaries offline with one Cargo job, checks
   ELF architecture, and atomically publishes the source archive and hash manifest.
   The build cache is external. No host installation or service change occurs.
2. `stop_for_release.py vm RUN MD_INV NEW_RECEIPT` drains checker/storage oneshots,
   normally stops validator → marketdata → dashboard, and records original and final
   byte hashes. Redis is untouched. Inspect the durable receipt if it fails; it does
   not continue the transition after an abnormal stop.
3. `install_release.py install vm NEW_RELEASE` requires the relevant services and
   timers stopped, verifies existing environment policy, prepares a complete rollback
   receipt before changes, installs files atomically, initializes sysusers/tmpfiles,
   verifies units and hashes, then changes the current release link. It starts nothing.
   `install_release.py rollback ABSOLUTE_RECEIPT` restores only recorded destinations,
   refuses unrelated changes, and works even if the new release package is damaged.
4. Start the approved marketdata/dashboard units, verify their actual identities and
   health, then start a separate validator warmup. Run
   `check_catalog.py vm RUN MD_INV NEW_RECEIPT` against that running warmup. This
   verifies publication/readiness and the unchanged deployment comparison gate;
   `actual_reconciliation_proven=false` remains explicit. Capture the latest warmup
   boundary before stopping; preserve its entire later FINAL and archive as well.
5. After normal warmup archival, start a new validator. Bind it with
   `bind_window.py vm ABSOLUTE_RELEASE --window vm-canary-4h`. This writes exclusive
   controls from the actual process/run and existing pre-window metrics, checks
   release/live/process hashes, archive completion and enough marketdata runtime.
   It never backdates a start or starts a service. Default `strict-24h` remains
   86,400 seconds; the VM-only canary requires 14,400 seconds.
6. Use `capture_prefix.capture` to preserve matching raw/reference byte prefixes.
   The duration ends at the latest actual completed-round timestamp, not at a later
   summary reprint. Captures alone are not verdicts. Run the full unchanged native
   verifier with actual process/clock probes and retain all failures. Follow
   `finalize_window.py --help` for the fixed-window native assessment. Its successful
   result is only `NATIVE_WINDOW_PASS`; `complete_canary_acceptance_pending=true`
   explicitly leaves the remaining checks to the caller.

After that native assessment, preserve and verify the captured artifact hashes. Run
`infra/aws/audit-validator-rounds.py FROZEN_VALIDATION --run-id FIXED_RUN` separately
for strict historical raw-data criteria; this whole-file auditor can run locally on
a verified copy to avoid consuming VM memory. Run the final `check_catalog.py` once
on the same live identities, and assess actual health, clock, resource and
marketdata metric deltas against the immutable pre-window baseline. Report the raw
audit and reference-v2 proof verdict separately; neither overwrites the other.

Restore only the previously active storage/checker timers recorded by the stop
receipt, plus the explicitly approved new window's native monitoring. Preserve the
existing 75% apply policy and protected historical archives. Service start, transient
four-hour scheduling, and final outcome remain explicit deployment steps.

The native result, full-history strict counters, complete latest catalog, duration,
process continuity, and production reconciliation coverage are separate conditions.
A final good round does not erase earlier failures; zero candidates means the real
reconciliation path was not observed. A four-hour canary is not a 24-hour/M1 pass.

Tests run without remote access or actual system mutations:

```sh
python3 -m unittest discover -s infra/release -p 'test_*.py'
```
