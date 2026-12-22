# AGENTS.md

`checkout-service` owns the short-lived checkout session, its funnel state,
price snapshot, address, shipping and payment-token selections, tax rules,
promo codes and redemptions, and the confirm idempotency ledger. It re-checks
prices and stock before handing off to `order-service`, the only writer of
orders. Cart contents, catalog prices, stock, shipping rates and payment
authorisation belong to other services. This file holds what is true of this
repository; the shared Go rules live in the
[duynhlab plugin](https://github.com/duynhlab/skills) (`go-*` skills).

## Contract

- **Canonical contract:** [`homelab/docs/api/checkout.md`](https://github.com/duynhlab/homelab/blob/main/docs/api/checkout.md);
  shared rules in [`api.md`](https://github.com/duynhlab/homelab/blob/main/docs/api/api.md).
- This repository implements the contract and does not define it. When the two
  disagree, classify the mismatch with
  [Resolving a mismatch](https://github.com/duynhlab/homelab/blob/main/docs/api/README.md#resolving-a-mismatch)
  before changing either side. An implementation that violates the intended
  contract blocks the release tag; this service decides what a shopper is
  charged.
- The contract and this code change together, in one change set or a PR pair;
  designed but undeployed behaviour is marked `Planned` in the contract.
- No route, RPC, payload or error inventory belongs here. Manifests, gateway
  routing, NetworkPolicy and database topology live in
  [homelab](https://github.com/duynhlab/homelab).

Keep the funnel-state inventory out of this file too.

## Build, test, lint

CI runs these; a green local run means a green pipeline.

```bash
go build ./...
go vet ./...
go test -race ./...
go test -tags=integration ./internal/core/repository/...   # needs Docker (testcontainers)
golangci-lint run
```

Run the local-stack e2e audit in homelab when the change affects the request
path.

Sonar new-code coverage must be ≥80%. The shared Sonar workflow excludes
`**/cmd/**`, `**/internal/core/database.go`, `**/db/migrations/**` and mocks;
repository code counts through the merged integration coverage, so a new
repository method needs an integration test.

To build against an unreleased `pkg`, add one commented `replace` line per
`pkg` module, as the trailer in `go.mod` shows.

## Architecture

Three layers, dependencies one way: transport (`internal/web/v1/` HTTP) →
logic (`internal/logic/v1/` funnel FSM, confirm path, promo rules and metrics)
→ core (`internal/core/` session domain and Postgres repositories). There is
**no gRPC server**. This service is a gRPC **client** of five others through
the adapters in `internal/clients/`.

The separate workflow package (`internal/workflow/`) holds the Temporal
abandoned-checkout timer. See the determinism invariant below.

One binary, three modes: serve (no argument), `worker`, `migrate`. There is no
`seed` — checkout has no demo data.

## Invariants

Rules an implementer can violate at the keyboard. Most of them decide whether a
shopper is charged the right amount, or can escape a stuck session at all.

- **The FSM is single-source and forward-only, and unknown states have no
  edges.** Edits re-enter the same or an earlier state, never a forward jump; a
  price change at confirm drops back for a requote; terminal states have no
  outgoing edges. Fail closed on anything unrecognised.
- **Lazy expiry is the correctness backstop; the timer is only the janitor.** A
  session past its deadline is treated as expired on *every* read and mutation,
  regardless of what the workflow has done. The predicate's answer never depends
  on a write succeeding, which is why an infrastructure blip cannot resurrect a
  dead session.
- **The confirm deadline must stay below a quarter of the idempotency-key
  takeover window,** and startup exits non-zero if it is not. A takeover is a
  *proof* the previous owner is dead; shrinking that margin makes two live
  executions under one key possible. A configuration gate has to exit non-zero
  so orchestrators see it.
- **The attempt sentinel means a requote can never coexist with an existing
  order.** Once the marker is set, revalidation is skipped forever after —
  requoting past a possible order would lie about it.
- **A price change or a stock shortage requotes and does *not* burn the
  idempotency key.** Failure only delays the retry; the session drops back a
  state so the shopper has somewhere to go.
- **Fail closed on inventory: a timeout is never a shortage.** Transport errors
  propagate as upstream failures, never as out-of-stock. The dependency is
  required at construction rather than optional, so a missing one fails loudly at
  wiring time instead of degrading into a read that cannot be right.
- **Definite versus degraded is decided on whether the upstream answered, not on
  how many rows came back.** A one-line basket whose only SKU went unsellable
  once produced an empty result that was reported as retryable — an instruction
  the shopper could never satisfy, on a session with no way out. A definite
  answer must requote, not retry.
- **An unknown SKU escapes the confirming state instead of parking in it.** The
  transport branch is right for a hung upstream and catastrophic for a condition
  that lasts until an operator seeds a missing balance row: the shopper would be
  unable to confirm, unable to cancel and unable to start again. The requote uses
  snapshot values so no line is falsely flagged.
- **Promo lock contention must surface as a visible 500, not a fake 503.** The
  statement-scoped lock timeout sits below the query deadline on purpose;
  without it, waiters die at the query deadline and the classifier reads that as
  the datastore being unavailable, so a hot promo code manufactures fake failover
  alerts. Transaction-scoped is also the only form safe through a transaction
  pooler.
- **Promo redemption is atomic, exactly once per session, and never counted at
  apply time.** Apply is a preview; the authoritative gate is at confirm.
  Rejection is shaped like a price change so a same-key retry lands on an invalid
  transition, never a silent full-price order.
- **The abandoned-checkout workflow treats the database deadline as the only
  clock, and a workflow-code change is a determinism hazard.** The TTL is fixed
  per run so a configuration change reaches running sessions only through the
  deadline; signals are drained before every return; losing a signal can delay
  expiry, never mis-expire. Editing the command sequence breaks replay of
  in-flight histories.
- **Money is integer minor units end to end.** Dollars exist only on the
  browser-facing wire. Rounding is floor division in the shopper's favour, with
  an overflow guard, and the discount is clamped.
- **A foreign session is indistinguishable from a missing one** — both answer
  not-found. Expired answers gone.
- **Card-shaped payment input is rejected before persistence**, counting total
  digits rather than the longest run, so a token-shaped string cannot smuggle a
  PAN into the session table or the order handoff.
- **Only a short list of database error codes becomes a 503; anything that could
  be our bug stays a 500.** The classifier runs from a deferred call on every
  exported repository method so no query site can forget it, and a cancelled
  context is explicitly *not* ours — a closed browser tab must not burn the error
  budget.
- **One active session per user is enforced by a partial unique index**, not by
  application checks.
- **Pooler-safe database settings live in `pkg/dbx`.** One DSN serves the app and
  migrations so both connect identically.
- **Graceful-shutdown ordering is load-bearing:** readiness 503 → drain delay →
  HTTP shutdown → pool close → OTel last.

## Repository map

- `cmd/main.go` — wiring, the three modes, graceful shutdown
- `config/config.go` — env config and validation, including the startup gates above
- `internal/clients/` — the cart, product, inventory, shipping and order adapters
- `internal/web/v1/` — HTTP handlers and the browser-facing response shapes
- `internal/logic/v1/` — the FSM, the confirm path, promo rules, metrics, errors
- `internal/core/domain/` — session and payment-token models, sentinel errors
- `internal/core/repository/postgres/` — session, promo and idempotency repositories, and the error classifier
- `internal/workflow/` — the abandoned-checkout workflow and its helpers
- `db/migrations/` — forward-only golang-migrate SQL, embedded
- `middleware/` — tracing and logging only

## Gotchas

- The availability metric has **four** outcomes, not three: the unknown-SKU case
  is its own value precisely because it is neither a clean result nor a transport
  error.
- `user_id` is the OIDC token subject: an opaque string, never an integer
  (ADR-042). It scopes sessions and the idempotency claim. `subject_id` beside it
  in `idempotency_keys` stays numeric because it holds an order id, not an
  identity — do not parse a subject anywhere.
- Product is asked for prices through the batch price RPC. It is not a catalog
  listing call, and it is not cached on product's side — that is deliberate.
- The worker is the service image under the `worker` argument.

## Contribution workflow

- **Integrate on `dev`.** Branch from `dev`, open the PR into `dev`, and
  squash-merge it once CI is green. `main` only takes release promotions
  ([branching and release](https://github.com/duynhlab/homelab/blob/main/docs/platform/ci-cd/branching-and-release.md)).
  Never push to `dev` or `main` directly.
- **One logical change per PR.** Branch names are `<type>/<short-desc>`
  with a prefix CI accepts: `feat/`, `fix/`, `docs/`, `chore/`, `refactor/`,
  `perf/`, `test/`, `ci/`, `build/`.
- **Commits follow [Conventional Commits 1.0.0](https://www.conventionalcommits.org/en/v1.0.0/)**
  with the `@commitlint/config-conventional` types: `build`, `chore`, `ci`,
  `docs`, `feat`, `fix`, `perf`, `refactor`, `revert`, `style`, `test`.
  The header is `type(scope): description`: an optional scope, a lower-case
  imperative description, no trailing period, at most 72 characters. Mark a
  breaking change with `!` after the type or scope. The body explains what
  and why, wrapped at 72 characters.
- **Author every commit** as
  `duynhne <108656040+duynhne@users.noreply.github.com>` (pass `--author`;
  agent machines default to the bot) and end the message with exactly one
  trailer, `Co-Authored-By: duynhbot <bot@duynh.me>`. No other attribution
  trailer, issue reference or `@`-mention goes in a commit; put issue links
  in the PR description.
- Agents with the [duynhlab plugin](https://github.com/duynhlab/skills)
  follow its `git-pr` skill and Ship runbook for the rest.
