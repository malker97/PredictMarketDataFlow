# Gamma discovery fixtures

These responses are hand-written contract fixtures. They were not downloaded from Gamma and
tests must not treat them as proof of the live API schema.

They deliberately cover JSON-encoded and native outcome/token arrays, camelCase and snake_case
field spellings, event-level temperature slug inheritance, `accepting_orders = false`, and an
unrelated slug. `crypto-hourly.json` and `crypto-hourly-page-2.json` also form two deliberately
short keyset pages: the first has a cursor despite returning fewer events than the requested
limit, and the second terminates pagination without a cursor. Live tag contents and
close/settlement timestamp fields still need verification against the real Gamma API.
