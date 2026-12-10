<!-- SHARED TEMPLATE: generated from ai/registry/shared-pull-request-template.md. Do not edit; add this repo's own sections below the end marker. -->
## Summary
<what changed & why, 1–3 sentences>
Linear: THE-123   (list every ticket this PR covers)

## API, contract and data model changes
<each endpoint, contract type, IoT message, served config, table, column or migration added, changed or removed; whether it breaks a deployed client or stored data; which repos must follow — or "None">

## Testing
<how verified — tests added + CI/local green; manual steps if any>

## Decisions
<every choice made without asking and its trade-off, every assumption, ticket filed, correction recorded and recorded decision flagged — or "None">

## Backlog / Follow-ups
<deferred work — each item links a ticket, or "None">

## Checklist
- [ ] The repo's full gate (the command in its `CLAUDE.md`) green locally
- [ ] Coverage per repo policy; regression test for any fix
- [ ] Docs updated (README / INDEX / ADR) or `docs-exempt`
- [ ] No secrets; lockfiles in sync

## Review (starts itself on a PR that changes code: the other model finds → the implementing model resolves, and its call is final)
- [ ] `theia-review` findings posted by the other model, or "no code change, review skipped"
- [ ] `theia-resolve` replied on every finding: fixed (✅), disagreed (🔵), or deferred to a cited ticket
- [ ] The resolver summary read before merge, its disagreements first
<!-- END SHARED TEMPLATE -->
