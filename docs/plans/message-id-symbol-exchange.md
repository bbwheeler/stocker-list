# Composite MessageId (Symbol, Exchange) Implementation Plan

**Goal:** A stock's unique identity is the pair `(symbol, exchange)`, not the symbol alone —
many listings share a ticker across exchanges. Today the producer sets the AMQP `MessageId`
to only `msg.Symbol`, so two different stocks can publish messages with the same `MessageId`,
which breaks consumer-side dedupe/upsert keyed on that property. This plan changes
`MessageId` to encode both `Symbol` and `Exchange` through one shared helper, and updates the
tests and docs that pin the old symbol-only value.

**Architecture:** `internal/rabbitmq/producer.go` builds an `amqp.Publishing` in
`PublishStockUpdate`. The `MessageId` field currently reads `msg.Symbol`. We add one small
unexported helper, `stockMessageID`, that formats a `*stockstorev1.Stock` into a single
composite string, and call it from the publishing struct. The `symbol`/`exchange` headers,
routing key, delivery mode, content type, and confirm/retry logic are all unchanged.

**Tech Stack:** Go 1.25, `github.com/rabbitmq/amqp091-go`, `google.golang.org/protobuf`.
Standard library only; no new dependencies.

**Spec:** This document.

## Global Constraints

- Change only the `MessageId` property value in `internal/rabbitmq/producer.go`. Do not touch
  the producer's exchange declaration, publisher-confirms logic, retry/backoff behavior,
  routing key, `DeliveryMode`, `ContentType`, headers, or timestamp.
- No new third-party dependencies; standard library only.
- Do not change any provider endpoint, the `provider.Provider` interface, or the producer's
  public API surface (no new exported symbols are required; the identity pair is already
  available on `msg`).
- Do not weaken tests. Assertions that pinned the old symbol-only `MessageId` are updated to
  the correct composite value, not removed or loosened.
- Every step must leave the module buildable and the full gate green:
  `gofmt -l cmd internal`, `go build ./...`, `go vet ./...`, `go test ./... -count=1`.
- Follow the repository's existing style: small, focused change; table-driven where useful;
  documentation mirrors code exactly.
- Do not push; this branch is committed locally only.

## Affected Code

| File | Symbol / location | Current behavior | Change |
|---|---|---|---|
| `internal/rabbitmq/producer.go` | new helper `stockMessageID` | does not exist | Add a helper that formats `(Symbol, Exchange)` into one string. |
| `internal/rabbitmq/producer.go` | `PublishStockUpdate`, `amqp.Publishing{...}` (line 166) | `MessageId: msg.Symbol` | `MessageId: stockMessageID(msg)`. |
| `internal/rabbitmq/producer_test.go` | `TestPublishMessageMetadata` (lines 440-441) | asserts `pub.MessageId == "AC"` | Assert the composite value (via the shared helper, so producer and test agree). |
| `internal/rabbitmq/integration_test.go` | `TestProducerIntegration` (lines 108-109) | asserts `delivery.MessageId == "AC"` | Assert the composite wire value `"AC:TSX"` (test message is `{Symbol:"AC", Exchange:"TSX"}`). |
| `README.md` | line 38 | "The stock symbol rides as the `MessageId`" | State that the `(symbol, exchange)` identity rides as the `MessageId`. |
| `docs/design-kubernetes-deployment.md` | lines 104-105 | "`MessageId` is the stock symbol ... upsert/dedupe by symbol" | "`MessageId` is the `(symbol, exchange)` identity ... upsert/dedupe by `(symbol, exchange)`". |
| `docs/design-kubernetes-deployment.md` | line 284 | failure-semantics row "consumers upsert by symbol" | "consumers upsert by `(symbol, exchange)`". |
| `docs/plan-kubernetes-deployment.md` | lines 1317-1319 | smoke-test expects "a symbol message ID" | Expect "a `(symbol, exchange)` message ID". |
| `design.md` | after line 15 | message contract never mentions `MessageId` | Add one sentence defining `MessageId` as the `(symbol, exchange)` identity. |

## Proposed Fix

### 1. Separator format

The composite `MessageId` is `SYMBOL` + `:` + `EXCHANGE`, e.g. `AC:TSX`.

Justification:

- Ticker symbols and exchange codes never contain a colon (symbols are alphanumeric; exchange
  codes are alphabetic, e.g. `TSX`, `NASDAQ`). The colon therefore cannot collide with either
  component, so the string round-trips unambiguously.
- It stays human-readable in broker tooling (`rabbitmqadmin get`, management UI) and log lines.
- It is the shortest change: a single `fmt.Sprintf("%s:%s", s.Symbol, s.Exchange)`.

### 2. The shared helper

Add to `internal/rabbitmq/producer.go` (near the other package constants/helpers), unexported
so it does not widen the public API:

```go
// stockMessageID returns the AMQP MessageId for a stock update. A stock's unique
// identity is the (symbol, exchange) pair, so the MessageId encodes both, joined
// with ':' (e.g. "AC:TSX"). The separator cannot appear in a ticker or exchange
// code, so the value round-trips.
func stockMessageID(s *stockstorev1.Stock) string {
	return fmt.Sprintf("%s:%s", s.Symbol, s.Exchange)
}
```

`fmt` is already imported in `producer.go`, so no import changes are needed.

### 3. Producer change

In `PublishStockUpdate`, change the one field:

```go
MessageId: stockMessageID(msg),
```

Everything else in the `amqp.Publishing` literal is unchanged.

### 4. Why this is safe

- The identity pair is already on `msg` (`stockstorev1.Stock` has `Symbol` and `Exchange`),
  and on `provider.Company` upstream, so no function signatures change.
- `MessageId` is an opaque broker property; changing its value does not affect routing
  (routing key is unchanged), delivery mode, content type, or confirms.
- The headers already carry `symbol` and `exchange` separately, so consumers that need the
  raw components still have them.

## Test Plan

### Updated tests

| Test | File | Before | After |
|---|---|---|---|
| `TestPublishMessageMetadata` | `internal/rabbitmq/producer_test.go` (in-package `rabbitmq`) | `pub.MessageId == "AC"` | `pub.MessageId == stockMessageID(msg)` (helper call, so producer and test share one source of truth). For `testMessage()` (`{AC, TSX}`) this is `AC:TSX`. |
| `TestProducerIntegration` | `internal/rabbitmq/integration_test.go` (external `rabbitmq_test`) | `delivery.MessageId == "AC"` | `delivery.MessageId == "AC:TSX"` (the helper is unexported, so the external test asserts the literal wire value for the same `{AC, TSX}` message). |

All other assertions in both tests (routing key, content type, delivery mode, `Type`,
headers, timestamp, protobuf round-trip, retry behavior) are unchanged and must keep passing.

### Verification gates

1. `gofmt -l cmd internal` — expect no output.
2. `go build ./...` — succeeds.
3. `go vet ./...` — expect no output.
4. `go test ./... -count=1` — all packages pass.
5. Optional (requires a broker): `RABBITMQ_TEST_URL=... go test ./internal/rabbitmq -run TestProducerIntegration -count=1`
   — confirms the composite `MessageId` survives a real round-trip.

## Implementation Steps

### Step 1: Add the `stockMessageID` helper and change the producer

**Files:**
- Modify: `internal/rabbitmq/producer.go`

**Do:**

1. In `internal/rabbitmq/producer.go`, add the `stockMessageID` helper (see Proposed Fix §2),
   placed near the other unexported helpers (e.g. after `redactURLError`).
2. In `PublishStockUpdate`, replace `MessageId: msg.Symbol,` with `MessageId: stockMessageID(msg),`
   (currently line 166).
3. Confirm `fmt` is imported (it already is) and no other field in the `amqp.Publishing`
   literal changed.

**Verify:**

```
gofmt -l cmd internal
go build ./...
go vet ./...
```

**Done when:** `producer.go` sets `MessageId: stockMessageID(msg)`; the helper exists and is
unexported; the build, `gofmt`, and `go vet` are clean.

---

### Step 2: Update the in-package producer test

**Files:**
- Modify: `internal/rabbitmq/producer_test.go`

**Do:**

1. In `TestPublishMessageMetadata`, replace the block at lines 440-441:

   ```go
   if pub.MessageId != "AC" {
       t.Errorf("MessageId = %q, want %q", pub.MessageId, "AC")
   }
   ```

   with:

   ```go
   if pub.MessageId != stockMessageID(msg) {
       t.Errorf("MessageId = %q, want %q", pub.MessageId, stockMessageID(msg))
   }
   ```

   (`msg` is the `testMessage()` value defined at line 409 in this test; `stockMessageID` is
   reachable because this file is `package rabbitmq`.)

**Verify:**

```
gofmt -l cmd internal
go test ./internal/rabbitmq -run TestPublishMessageMetadata -count=1
```

**Done when:** `TestPublishMessageMetadata` passes and asserts the composite `MessageId`
(`AC:TSX`) via the shared helper.

---

### Step 3: Update the integration test

**Files:**
- Modify: `internal/rabbitmq/integration_test.go`

**Do:**

1. In `TestProducerIntegration`, replace the block at lines 108-109:

   ```go
   if delivery.MessageId != "AC" {
       t.Errorf("MessageId = %q, want %q", delivery.MessageId, "AC")
   }
   ```

   with:

   ```go
   if delivery.MessageId != "AC:TSX" {
       t.Errorf("MessageId = %q, want %q", delivery.MessageId, "AC:TSX")
   }
   ```

   The test message is `&stockstorev1.Stock{Symbol: "AC", Exchange: "TSX"}` (line 81), so the
   expected composite wire value is `AC:TSX`. This file is `package rabbitmq_test`, so it
   asserts the literal value rather than calling the unexported helper.

**Verify:**

```
gofmt -l cmd internal
go vet ./...
go test ./internal/rabbitmq -run TestProducerIntegration -count=1
```

(The integration test skips itself when `RABBITMQ_TEST_URL` is unset; the skip is the
expected result in CI without a broker.)

**Done when:** The integration test compiles, skips cleanly without a broker, and (when run
against a broker) asserts the composite `MessageId`.

---

### Step 4: Update the README

**Files:**
- Modify: `README.md`

**Do:**

1. In the RabbitMQ bullet at line 38, change:

   > The stock symbol rides as the `MessageId` (plus `symbol`/`exchange` headers)

   to:

   > The `(symbol, exchange)` identity rides as the `MessageId` (plus `symbol`/`exchange`
   > headers)

   Keep the rest of the sentence intact.

**Verify:**

```
grep -n "rides as the" README.md
git diff --stat
```

**Done when:** The README states that the `(symbol, exchange)` identity rides as the
`MessageId`, and the diff shows only that line changed.

---

### Step 5: Update the Kubernetes deployment design doc

**Files:**
- Modify: `docs/design-kubernetes-deployment.md`

**Do:**

1. At lines 104-105, change:

   > `MessageId` is the stock symbol and the body is deterministic for a given
   > symbol/exchange pair, so consumers should **upsert/dedupe by symbol**.

   to:

   > `MessageId` is the `(symbol, exchange)` identity and the body is deterministic for a
   > given symbol/exchange pair, so consumers should **upsert/dedupe by `(symbol, exchange)`**.

2. At line 284 (failure-semantics table), change:

   > At-least-once delivery; consumers upsert by symbol

   to:

   > At-least-once delivery; consumers upsert by `(symbol, exchange)`

**Verify:**

```
grep -n "upsert/dedupe\|upsert by symbol\|MessageId" docs/design-kubernetes-deployment.md
```

**Done when:** Both locations reference the `(symbol, exchange)` identity, and no stale
"upsert by symbol" remains.

---

### Step 6: Update the deployment smoke-test expectation

**Files:**
- Modify: `docs/plan-kubernetes-deployment.md`

**Do:**

1. At lines 1317-1319, change:

   > Expected: at least one message body (protobuf) with `stock.update.v1` type and
   > a symbol message ID.

   to:

   > Expected: at least one message body (protobuf) with `stock.update.v1` type and
   > a `(symbol, exchange)` message ID.

**Verify:**

```
grep -n "message ID" docs/plan-kubernetes-deployment.md
```

**Done when:** The smoke-test expectation references a `(symbol, exchange)` message ID.

---

### Step 7: Document the MessageId in the design contract

**Files:**
- Modify: `design.md`

**Do:**

1. In the `## RabbitMQ` section, after the paragraph that describes the `Symbol`/`Exchange`
   payload and headers (line 15), add one sentence defining `MessageId`:

   > The AMQP `MessageId` is set to the stock's `(symbol, exchange)` identity (joined as
   > `SYMBOL:EXCHANGE`, e.g. `AC:TSX`), so consumers can dedupe or upsert on a unique key
   > rather than the symbol alone.

**Verify:**

```
grep -n "MessageId" design.md
```

**Done when:** `design.md` documents `MessageId` as the `(symbol, exchange)` identity.

---

### Step 8: Full verification and commit

**Files:** No further source changes in this step.

**Do:**

1. Run the full gate:

   ```
   gofmt -l cmd internal
   go build ./...
   go vet ./...
   go test ./... -count=1
   ```

   Expected: `gofmt -l cmd internal` prints nothing; build and vet are clean; all tests pass.

2. Run the targeted tests explicitly:

   ```
   go test ./internal/rabbitmq -run 'TestPublishMessageMetadata|TestProducerIntegration' -count=1 -v
   ```

   Expected: `TestPublishMessageMetadata` passes with `MessageId` `AC:TSX`;
   `TestProducerIntegration` skips (no broker) or passes.

3. Commit only the changed files:

   ```
   git add internal/rabbitmq/producer.go internal/rabbitmq/producer_test.go \
           internal/rabbitmq/integration_test.go \
           README.md design.md \
           docs/design-kubernetes-deployment.md docs/plan-kubernetes-deployment.md
   git commit -m "fix: encode (symbol, exchange) in AMQP MessageId"
   ```

   Do **not** push.

**Verify:** `git status --short` is clean; `go test ./... -count=1` still passes;
`git log -1 --oneline` shows the commit.

**Done when:** The full verification passes and the change is committed to the current branch
without pushing.

## Out of Scope

- Consumer-side dedupe/upsert implementation. Consumers live in the `stocker-store` repo; this
  plan only makes the producer publish a unique `MessageId`.
- Cross-provider symbol dedup in the refresher (collapsing identical symbols across the TSX
  and US providers before publishing).
- Changing `backoffLimit`, `activeDeadlineSeconds`, `concurrencyPolicy`, or any Kubernetes
  Job/CronJob scheduling field.
- Changing provider endpoints, the `provider.Provider` interface, or the producer's
  exchange/confirm/retry behavior.
- Adding an exported helper or any new public API to the `rabbitmq` package.
- Changing the routing key, `DeliveryMode`, `ContentType`, headers, or `Timestamp`.
