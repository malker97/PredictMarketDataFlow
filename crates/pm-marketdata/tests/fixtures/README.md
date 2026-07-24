# Market-data fixtures

The Gamma discovery responses are hand-written contract fixtures. They were not downloaded from
Gamma and tests must not treat them as proof of the live API schema.

They deliberately cover JSON-encoded and native outcome/token arrays, camelCase and snake_case
field spellings, event-level temperature slug inheritance, `accepting_orders = false`, and an
unrelated slug. `crypto-hourly.json` and `crypto-hourly-page-2.json` also form two deliberately
short keyset pages: the first has a cursor despite returning fewer events than the requested
limit, and the second terminates pagination without a cursor. Live tag contents and
close/settlement timestamp fields still need verification against the real Gamma API.

`same-timestamp-rest-prefix.json` is different: its `rest` object is the exact direct CLOB `/book`
response captured during the 2026-07-24 incident (source SHA-256 retained in the fixture). The
fixture records the later same-timestamp WS hash and the single changed ask size needed to rebuild
and independently verify both full states.
