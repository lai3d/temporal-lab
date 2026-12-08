# temporal-lab: cross-border transfer saga on Temporal (Go)

A practice project for learning Temporal through a banking-shaped problem: a cross-border payment
that debits a customer, converts FX, credits a beneficiary at a partner bank, and notifies.
Everything runs locally. No cloud resources are used.

- Go 1.27.2, Temporal Go SDK `v1.52.0`
- Temporal CLI 1.10.1 dev server (Server 1.32.2, UI 2.56.4), with SQLite persistence in `logs/temporal.db`
- Mock bank: a separate HTTP process, so its state survives worker crashes

## Architecture

```mermaid
flowchart LR
    client["cmd/client<br/>start · approve signal · status query"]

    subgraph temporal["Temporal dev server · :7233 · UI :8233"]
        tq[["task queue<br/>cross-border-transfer"]]
        hist[("event history<br/>SQLite")]
    end

    subgraph worker["cmd/worker · stateless, kill any time"]
        wf["workflow code<br/>deterministic orchestration only"]
        act["activities<br/>all side effects + Idempotency-Key"]
    end

    subgraph bank["cmd/mockbank · :8099 · separate process"]
        ledger["ledger balances"]
        fx["FX desk"]
        partner["partner bank"]
        notify["notifications"]
        idem[("idempotency-key cache")]
    end

    client -- "gRPC: start / signal / query" --> temporal
    worker -. "long-poll workflow + activity tasks" .-> tq
    wf -- "commands: schedule activity, timer" --> hist
    act -- "HTTP + Idempotency-Key" --> bank
```

Workflow steps (`internal/transfer/workflow.go`):

```mermaid
flowchart TD
    start(["start: TransferInput"]) --> ver{"GetVersion<br/>sanctions-screening"}
    ver -- "v1 (new runs)" --> screen["ScreenSanctions"]
    ver -- "DefaultVersion (old histories)" --> amt
    screen -- "SANCTIONS_HIT" --> sfail(["SCREENING_FAILED"])
    screen --> amt{"amount ≥ SGD 50,000?"}
    amt -- "yes" --> wait["wait for signal 'approval'<br/>or 24h timer"]
    wait -- "reject / timeout" --> rejected(["REJECTED"])
    wait -- "approved" --> debit
    amt -- "no" --> debit["DebitAccount"]
    debit -- "INSUFFICIENT_FUNDS / INVALID_ACCOUNT" --> dfail(["DEBIT_FAILED<br/>nothing to compensate"])
    debit --> fxc["ConvertFX"]
    fxc --> credit["CreditBeneficiary<br/>(partner bank)"]
    fxc -- "fail" --> refund
    credit -- "permanent fail or retries exhausted" --> refund["RefundDebit<br/>compensation · unlimited retries · disconnected ctx"]
    refund --> comp(["FAILED_COMPENSATED"])
    credit --> notif["SendNotification<br/>best effort, 3 attempts"]
    notif --> done(["COMPLETED"])

    classDef ok fill:#d4f7dc,stroke:#2e7d32
    classDef bad fill:#fde2e1,stroke:#c62828
    classDef compen fill:#fff3cd,stroke:#b8860b
    class done ok
    class sfail,rejected,dfail bad
    class refund,comp compen
```

Crash-and-resume (demo 4), as it actually happened:

```mermaid
sequenceDiagram
    autonumber
    participant S as Temporal server
    participant W1 as worker (pid A)
    participant B as mock bank
    participant W2 as worker (pid B)
    S->>W1: activity task CreditBeneficiary (attempt 1)
    W1->>B: POST /partner/credits  key=TX-1004:credit
    Note over W1: kill -9
    B-->>B: 6s later: credit applied, response cached by key
    Note over S: StartToCloseTimeout 10s expires
    W2->>S: (restarted) poll task queue
    S->>W2: activity task CreditBeneficiary (attempt 2)
    W2->>B: POST /partner/credits  key=TX-1004:credit
    B-->>W2: 200 cached (Idempotent-Replay: true, NOT re-applied)
    W2->>S: activity completed
    S->>W2: workflow task (after sticky-queue timeout ~5s)
    Note over W2: replay history 1–27, then schedule Notify
    W2->>S: workflow completed
```

<details>
<summary>Plain-text version</summary>

```
                       ┌───────────────────────────── Temporal dev server (:7233, UI :8233) ──┐
 cmd/client ──start──▶ │  workflow CrossBorderTransfer  ──event history (SQLite)──            │
   (start / approve    │  task queue "cross-border-transfer"                                  │
    signal / status    └───────────────▲──────────────────────────────────────────────────────┘
    query)                             │ long-poll workflow + activity tasks
                                       │
                             cmd/worker (stateless; kill it any time)
                             ├─ workflow code: deterministic orchestration only
                             └─ activities: all side effects, each with an Idempotency-Key
                                       │ HTTP
                                       ▼
                             cmd/mockbank (:8099)
                             ledger balances · FX desk · partner bank · notifications
                             idempotency-key cache · failure injection by beneficiary prefix
```

Workflow steps (`internal/transfer/workflow.go`):

```
[v1 only] ScreenSanctions  (behind workflow.GetVersion)
   │
amount ≥ SGD 50,000? ──yes──▶ wait for signal "approval" (24h timer) ──reject/timeout──▶ REJECTED
   │
DebitAccount ──fail──▶ DEBIT_FAILED (nothing to compensate)
   │
ConvertFX ──fail──┐
   │              ├──▶ RefundDebit (compensation, unlimited retries, disconnected ctx) ──▶ FAILED_COMPENSATED
CreditBeneficiary ┘
   │
SendNotification (best effort, 3 attempts, never fails the transfer) ──▶ COMPLETED
```

</details>

- **Idempotency:** each activity sends `Idempotency-Key = <TransferID>:<step>`, for example `TX-1004:credit`. The key comes from business identity, never from the attempt number, so every retry of a step reuses the same key. The mock bank caches the response by key and does not re-apply the side effect. 5xx responses are not cached, so a retry recomputes them.
- **Retries and timeouts:** every activity has `StartToCloseTimeout` (one attempt) and `ScheduleToCloseTimeout` (10 min, across all attempts). Retries start at 1s, back off ×2, cap at 30s, and stop after 10 attempts.
- **Error mapping** (in `Activities.post`): a network error or 5xx returns a plain error, which is retried. A 422 business error returns `NonRetryableApplicationError` with `Type` set to the bank's code (`ACCOUNT_CLOSED`, `INSUFFICIENT_FUNDS`, …), which fails fast. The same codes are also listed in `RetryPolicy.NonRetryableErrorTypes`.
- **Workflow ID = TransferID:** Temporal rejects a second start with the same ID, which deduplicates at the API edge.
- **Signal and query:** the `approval` signal carries `{Approved, Approver}`. The `status` query returns stage, transaction IDs, the error, and whether compensation ran. The query also works on closed workflows.

Failure injection by beneficiary account: `FLAKY-*` returns 503 for the first 2 attempts per key; `CLOSED-*` returns 422 `ACCOUNT_CLOSED`; `SLOW-*` makes the partner take 6s.

## Run it

```bash
brew install temporal            # already installed here
go build -o bin/ ./cmd/...
temporal server start-dev --db-filename logs/temporal.db   # UI: http://localhost:8233
./bin/mockbank                                             # :8099, GET /v1/state for balances
./bin/worker -mode v1                                      # v0 | v1-unsafe | v1
./bin/client start -id TX-1 -to US-ACME-001 -amount 100000 # amount in minor units
./bin/client approve -id TX-1 [-reject]   |   ./bin/client status -id TX-1
go test ./...                     # workflow unit tests + replay tests
./bin/determinism-demo -n 50      # needs the dev server
```

## What was actually run (2026-12-08, local, measured)

Raw output for each demo is in `logs/demo*.txt` (gitignored; regenerate with the commands below).

### Unit and replay tests: `go test -v ./...`: 8/8 pass

```
--- PASS: TestReplay_V0History
--- PASS: TestReplay_V1History
--- PASS: TestHappyPath
--- PASS: TestTransientCreditFailureIsRetried
--- PASS: TestPermanentCreditFailureCompensates
--- PASS: TestInsufficientFundsFailsWithoutCompensation
--- PASS: TestLargeTransferWaitsForApproval
--- PASS: TestApprovalTimesOutAfter24h          # 24h timer skipped instantly by the test env's virtual clock
ok   temporal-lab/internal/transfer  0.495s
```

The unit tests use the SDK's `testsuite` with the **real** activities, which call an `httptest` mock bank. Retries really happen; the test clock skips only the backoff waits.

### 1. Happy path: TX-1001, SGD 1,000.00 → USD 740.00, 0.55s end to end

```
workflow result: OK
"Stage": "COMPLETED", "SanctionsChecked": true,
"DebitTxn": "DBT-TX-1001:debit", "FXQuote": "FXQ-TX-1001:fx", "TargetAmount": 74000, "CreditTxn": "CRD-TX-1001:credit"
```

### 2. Transient failure, retried automatically: TX-1002 → FLAKY-US-002, 3.09s end to end

The mock bank log shows the exponential backoff in practice (1s, then 2s):

```
15:56:08.874 [credit] key=TX-1002:credit attempt=1 -> 503 PARTNER_UNAVAILABLE
15:56:09.884 [credit] key=TX-1002:credit attempt=2 -> 503 PARTNER_UNAVAILABLE   (+1.0s)
15:56:11.891 [credit] key=TX-1002:credit attempt=3 -> 200 CRD-TX-1002:credit   (+2.0s)
workflow result: OK   Stage: COMPLETED
```

The workflow code contains no retry loop; this behaviour comes entirely from `RetryPolicy`.

### 3. Permanent failure, compensation runs: TX-1003 → CLOSED-US-003, 0.08s

```
15:56:11.976 [credit] key=TX-1003:credit attempt=1 -> 422 ACCOUNT_CLOSED     (non-retryable: exactly 1 attempt)
15:56:11.981 [refund] key=TX-1003:refund attempt=1 -> 200 RFD-TX-1003:refund
15:56:11.985 [notify] key=TX-1003:notify-failed attempt=1 -> 200
workflow result: FAILED ... FAILED_COMPENSATED: ACCOUNT_CLOSED: beneficiary account is closed
"Stage": "FAILED_COMPENSATED", "RefundTxn": "RFD-TX-1003:refund"
```

The ledger reconciles after demos 1–3. SG-OPS-001 went from 1,000,000,000 to 999,650,000: only TX-1001 (100,000) and TX-1002 (250,000) were debited, and the 300,000 for TX-1003 was refunded.

### 4. Kill -9 the worker mid-activity, restart, and it resumes: TX-1004 → SLOW-US-004

```
[15:56:32] start TX-1004 -> SLOW-US-004 (partner takes 6s; credit StartToCloseTimeout=10s)
[15:56:35] status while credit in flight: "Stage": "CREDITING"
[15:56:35] kill -9 worker
[15:56:36] server: Pending Activities: 1
[15:56:43] restarting worker (fresh process, empty memory)
[15:56:49] workflow result: OK  Stage: COMPLETED  CreditTxn: CRD-TX-1004:credit
```

The mock bank shows why idempotency keys matter here:

```
15:56:33.271 [credit] key=TX-1004:credit attempt=1 slow partner, sleeping 6s
15:56:39.272 [credit] key=TX-1004:credit attempt=1 -> 200      # partner DID credit; the worker was already dead and never heard
15:56:44.280 [credit] key=TX-1004:credit attempt=2 -> idempotent replay (side effect NOT re-applied)
state: partner_credited SLOW-US-004 = 296000 (once), idempotent_replays = 1
```

What happened, according to the event history (`temporal workflow show -w TX-1004`):

- The server noticed nothing at the moment of the crash. Attempt 1 of the activity timed out on `StartToCloseTimeout` (10s), and the server scheduled attempt 2 after the 1s backoff, at 15:56:44.
- Debit and FX were **not** re-run. The new worker rebuilt the workflow state by replaying history events 1–21.
- History event 29 is `WorkflowTaskTimedOut` at 15:56:49. The next workflow task had gone to the dead worker's *sticky* queue, and it took about 5s to time out and fall back to the normal task queue. That accounts for the extra 5s before the result.
- Lesson: for long activities, use `HeartbeatTimeout` so a crashed worker is detected in seconds rather than after the full `StartToCloseTimeout`. This was not implemented here.

### 5a. Determinism gotcha: `time.Now` / `rand` in workflow code: `./bin/determinism-demo -n 50`

Each workflow ran once against the real server. Its history was downloaded and replayed 50 times through the same code with `worker.WorkflowReplayer`.

```
workflow               live run   replays failing (of 50)
RandWorkflow           step=B     27      # branches on rand.Intn(2)
    first error: [TMPRL1100] nondeterministic workflow: history event is ActivityTaskScheduled: (ActivityType: StepB ...
WallClockWorkflow      step=B     23      # branches on time.Now()
SideEffectWorkflow     step=A     0       # rand inside workflow.SideEffect: recorded in history, read back on replay
WorkflowClockWorkflow  step=B     0       # workflow.Now(ctx): time of the workflow task, taken from history
```

In production this bug hides. A worker usually keeps the workflow cached (the sticky cache), so the code never replays until a worker restarts, a deploy happens, or the cache evicts the workflow. At that point about 50% of the in-flight workflows get stuck.

### 5b. Versioning while workflows are running, demonstrated live

v1 adds a `ScreenSanctions` activity at the start of the workflow. Three builds of the same workflow type are selected with `-mode`:

```
[15:57:10] worker running CODE v0. Start TX-2001 (SGD 80,000 >= threshold)   -> Stage AWAITING_APPROVAL
[15:57:14] deployed CODE v1-unsafe (screening added, NO GetVersion). Approve TX-2001
[15:57:18] worker log: [TMPRL1100] During replay, a matching Timer command was expected in history
           event position 5. However, the replayed code did not produce that ...
           mock bank calls for TX-2001 so far: 0
[15:57:20] deployed CODE v1 (screening behind workflow.GetVersion)
[15:57:24] TX-2001: COMPLETED, SanctionsChecked=false   (old path, no marker)
[15:57:24] TX-2002 (new, on v1): COMPLETED, SanctionsChecked=true, 1 MarkerRecorded event
```

TX-2001 history: `5 TimerStarted`, `6 WorkflowExecutionSignaled`, `9 WorkflowTaskFailed`, and then after about 10s `12 WorkflowTaskCompleted` on the v1 worker.

- A nondeterminism error does **not** fail the workflow. The workflow *task* fails and the server keeps retrying it. The workflow is stuck, not lost, until fixed code is deployed. This is the right behaviour for money: no half-executed side effect occurred.
- `GetVersion("sanctions-screening", DefaultVersion, 1)` returns `DefaultVersion` when replaying an old history, so the old path is kept. A new execution records a marker and gets 1. Once no open workflows remain on version -1, the old branch can be deleted; `GetVersion` itself is removed in a later cleanup step.
- **Replay tests as a CI gate** (`internal/transfer/replay_test.go`). The real histories from this demo are saved in `testdata/`:
  - The v0 history replays OK on v0 and on v1, and fails on v1-unsafe.
  - The v1 history replays OK on v1 and **fails on v0**. This shows that rolling back is also unsafe while v1 workflows are open.

## Mapping: a hand-written Go state machine → Temporal

| Hand-written state machine (e.g. a cross-chain swap) | Temporal |
|---|---|
| `state` column + `switch state {}` loop, persisted after every step | **Workflow** function; progress is the **event history**, appended by the server |
| Retry loop with backoff, attempt counter in DB | Activity **RetryPolicy** (initial, backoff, max interval, max attempts, non-retryable types) |
| Cron / sweeper that picks up rows stuck in `PENDING` too long | **Timeouts** (StartToClose, ScheduleToClose, Heartbeat) and server-side timers |
| Worker pool reading jobs from a queue or a `SELECT ... FOR UPDATE SKIP LOCKED` | **Task queue** plus **workers** that long-poll; scale horizontally, stateless |
| On restart, reload the row and resume at `state` | **Replay**: re-run workflow code against history; completed steps return recorded results |
| Rollback steps coded per failure state | **Saga compensation** as ordinary Go code in the workflow (`compensate()`) |
| Admin endpoint to read and update status | **Query** to read live state; **Signal** to push input (approval) |
| `sleep`-until-deadline via a scheduled job row | `workflow.NewTimer` / `workflow.Sleep`: durable for days or months |
| Idempotency keys toward chains and bridges | Still required. Temporal gives at-least-once **activity** execution, so idempotency remains the activity's job, as TX-1004 shows. |

What Temporal does *not* remove: idempotent side effects, choosing timeouts, deciding which errors are retryable, and designing compensations. What it removes: the persistence, scheduling, retry and timer plumbing, plus visibility (the UI shows each step's inputs, outputs and attempts).

## Design Q&A

**Q: Why Temporal rather than a queue plus a DB state machine?**
A: With a queue and a DB, every workflow re-implements the same plumbing: persisting state transitions, retries with backoff, timeouts, a sweeper for stuck rows, durable timers, an outbox to keep the DB and the queue consistent, and visibility. The bugs live in the gaps, such as a crash after a side effect but before the state write. Temporal makes the orchestration code linear and testable (unit tests, plus replay tests against real histories), and the full history doubles as an audit trail, which matters to a regulator. Costs: one more stateful system to operate, the determinism constraints, and a learning curve. For a single-step async job a queue is simpler; for multi-step money movement with compensation and human approval, Temporal wins.

**Q: What is determinism and why does it matter?**
A: Workers rebuild state by replaying history through the workflow code, so the code must emit the same commands in the same order. That rules out `time.Now`, `rand`, map iteration order, native goroutines and channels, and I/O inside workflow code. Use `workflow.Now`, `SideEffect`, `workflow.Go`, `workflow.Channel` and `Selector`, and push all I/O into activities. Demo 5a measured it: 27 of 50 and 23 of 50 replays failed for the rand and wall-clock versions, and 0 of 50 failed for the fixed versions.

**Q: How do you change workflow code while workflows are in flight?**
A: Use `workflow.GetVersion` patches (demo 5b), plus replay tests in CI against histories captured from production. For larger changes, start a new workflow type or task queue and let the old one drain. Temporal also has Worker Versioning (build IDs, pinned or auto-upgrade deployments), which routes old executions to old workers; I have not tried it here. Rollback is also a compatibility change: the v1 history fails on v0 code.

**Q: Self-hosted or Temporal Cloud? Postgres or Cassandra?**
A: Self-hosted Temporal is four services (frontend, history, matching, worker) plus persistence: Cassandra, MySQL or PostgreSQL, and optionally Elasticsearch for advanced visibility. On GCP, Cloud SQL Postgres is the natural choice at moderate scale; Cassandra suits very high throughput. The history shard count is fixed at cluster creation, so size it up front. Temporal Cloud removes the ops burden and offers multi-region namespaces, but means a vendor control plane. For a regulated bank the deciding questions are data residency, encryption, and the regulator's view on outsourcing. Both models support client-side payload encryption via a Data Converter plus a codec server, with keys in KMS, so the server only stores ciphertext.

**Q: How would you run and scale workers on GKE?**
A: Workers are stateless Deployments that long-poll task queues, so they scale horizontally. Autoscale on task-queue backlog, meaning schedule-to-start latency or backlog metrics from the SDK and server, rather than on CPU. Separate task queues by workload (FX vs payments), and use rate limits per queue to protect partner banks. Workers run in a private cluster and connect over mTLS to the frontend. Shutdown needs a graceful drain via `WorkerStopTimeout`. Use heartbeats for long activities so that a pod eviction is detected quickly; demo 4 showed the cost of skipping them, a 10s detection delay.

**Q: Where does exactly-once come from?**
A: It does not. Workflow *state transitions* are effectively exactly-once, but activities run at-least-once. Exactly-once *effects* need idempotency keys at the downstream system, as with the TX-1004 partner credit, which was applied once despite 2 attempts. A good activity also handles "unknown outcome" cases (timeouts) by querying status with the same key before retrying.

## Not done (honest list)

- **OAuth 2.0:** no HTTP API with client-credentials JWT validation (go-oidc / x/oauth2) in front of the client.
- **PostgreSQL:** the ledger is an in-memory map in the mock bank, with no Postgres ledger table or double-entry. Temporal persistence is the dev server's SQLite, not Postgres via docker compose.
- **Heartbeats:** none on the slow credit activity; see demo 4.
- **Worker Versioning:** build-ID–based worker versioning was not tried; only `GetVersion` patching was.
- **Deployment:** nothing on Kubernetes or GKE, no TLS/mTLS, no namespaces beyond `default`.
- **Payload encryption:** no Data Converter or codec server.
- **Metrics:** no Prometheus/OpenTelemetry wiring.
- **Child workflows and continue-as-new:** neither is used.
- **Load testing:** not done; all numbers above are single-transfer, on a laptop.
- The FX "quote" is a fixed rate table. It has no quote expiry or re-quote logic.
