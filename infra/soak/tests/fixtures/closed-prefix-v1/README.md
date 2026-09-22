This is the actual producer → ClosedPrefixV1 → independent Rust RECONCILED
output of `closed_prefix_preserves_multiple_target_events_in_one_raw_frame`.
The source payload, raw index and journal bytes are unchanged. The candidate and
proof retain the original timestamps, S/T/C and classification witnesses; only
absolute fixture paths use `__FIXTURE_ROOT__` for portability. The test copies
these files and refreshes device/inode/range fingerprints for that copy.

S was really Applied before convergence observation; T extends S and C closes
the root afterwards. One physical WS frame has two target events, so four target
events map to three raw records. This is a consumer regression fixture, not a
production acceptance window or a synthesized process-continuity proof.
