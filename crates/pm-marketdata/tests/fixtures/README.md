# Gamma discovery fixtures

These three responses are hand-written contract fixtures. They were not downloaded from Gamma and
tests must not treat them as proof of the live API schema.

They deliberately cover JSON-encoded and native outcome/token arrays, camelCase and snake_case
field spellings, event-level temperature slug inheritance, `accepting_orders = false`, and an
unrelated slug. The endpoint response envelope, cursor termination behavior, live tag contents,
and close/settlement timestamp fields still need verification against the real Gamma API.
