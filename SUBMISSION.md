# Post-Call Processing Pipeline — Design Document

**Author:** Anshu Raj
**Date:** 2026-07-05

---

## 1. Assumptions

**A1 — What "needs immediate processing" means.** A call is urgent when someone is waiting on the result. A confirmed rebooking or demo needs its confirmation message sent while the commitment is fresh — minutes, not hours. An angry customer who was promised a callback "within the hour" needs to be routed to a human well inside that hour. Everything else is bookkeeping. "Not interested", "already purchased", "still thinking" — these update the funnel, and nobody notices if that happens 6 hours later. My working targets: urgent results within ~2 minutes of call end, deferrable results within 24 hours. Which outcomes count as urgent should be per-customer configuration, not a platform constant. The 24h target is my assumption and the first thing I would validate with the business.

**A2 — One shared LLM provider, key, and model.** All customers share one provider account: 500 requests/min, 90,000 tokens/min (values from `src/config.py`). A full analysis costs ~1,500 tokens. That means a hard ceiling of **~60 full analyses per minute**. Every design decision below flows from that number. If the business can buy more keys, this design scales per-key — but nothing in the scaffold suggests that option exists, so I assume it doesn't.

**A3 — Load shape.** A campaign completes ~100K calls in a few hours, peaking around 5,000 call-ends per minute (README). Peak demand is ~80× LLM capacity. No scheduler makes that fit in real time. The system must choose what runs now and defer the rest without losing anything.

**A4 — Fairness is contractual.** Customers can pre-purchase a reserved slice of throughput (the README's "Customer A pre-allocates 20 of 100"). The platform knows these reservations, and the sum of reservations never exceeds total capacity — enforced when the config is written. I assume reserved and overage usage bill at the same rate; if not, the accounting in §5 already records the split.

**A5 — Exotel behaviour.** Recordings become available 10–120 seconds after call end under load. The status endpoint is poll-friendly and not rate-limited (stated in `src/services/recording.py`). The call-end webhook has a 5-second timeout and may be retried, so intake must be idempotent.

**A6 — Mocked persistence stays mocked for pre-existing entities.** The scaffold ships `_load_interaction` and status updates as mocks. Everything new in this design — pipeline steps, audit events, usage, budgets — uses real Postgres. Reads of interactions and leads keep the mocked path so the service runs without seeding a production dataset. The new architecture is real; the fixtures are the assignment's.

**A7 — Token cost is estimable up front.** Prompt tokens ≈ characters/4, plus a bounded completion allowance. The provider returns exact usage in every response. Estimates are off by small factors, never orders of magnitude, so the limiter reserves on the estimate and settles to the actual (§4).

**A8 — Security context.** Transcripts and recordings contain lead PII: names, phone numbers, appointments, complaints. The threat I address is exposure through database dumps and logs. Full key management and retention policy are out of scope; retention is a business decision this design leaves configurable (§11).

---

## 2. Problem Diagnosis

**The root problem: the system spends a hard-limited resource with no admission control.** The rate limits sit in `src/config.py` as documentation. Nothing reads them. `PostCallProcessor.process_post_call` fires the LLM request unconditionally. At peak, ~5,000 calls/min hit a ~60 analyses/min ceiling, the provider answers with 429s, and each 429 becomes a Celery retry with a fixed 60s delay at the back of a 100K-deep queue. The retry queue lives in the same Redis as the broker, so the failure feeds itself. Everything else is secondary to this missing gate.

The compounding flaws, verified in the code:

1. **Nothing survives infrastructure failure.** Work exists only as Celery messages in Redis, which is in-memory. A broker restart deletes the queue. The "backup" retry queue (`retry_queue.py`) lives in the same Redis. The two retry mechanisms don't know about each other, so one task can be retried by both and processed twice. When retries run out, the payload is dropped with a log line — no dead-letter store, no replay path.
2. **The recording pipeline is a blind 45-second sleep and a single attempt** (`recording.py`). Recordings arriving after 45s are lost, logged at DEBUG level — invisible in production. The sleep also blocks LLM analysis, which has zero dependency on the audio.
3. **Capacity protection is a binary freeze measuring the wrong thing.** The circuit breaker counts requests, not tokens — and tokens are the limit that actually binds on long transcripts. It samples the counter after deciding to fire. At 89% capacity: full speed. At 90%: all dialling frozen for 30 minutes. That's a revenue stop triggered by a background job backlog.
4. **No prioritisation, no fairness.** One queue, one priority. A confirmed rebooking waits behind tens of thousands of "not interested" calls. One customer's campaign starves another's completely.
5. **No attribution.** Exact token usage arrives in every provider response, gets logged, and is thrown away. "How many tokens did Customer X use this hour?" cannot be answered. Billing requires it (Constraint 3).
6. **Downstream actions fire before the analysis exists.** For long transcripts, the endpoint dispatches signal jobs with an empty `analysis_result={}` via fire-and-forget `asyncio.create_task`. Downstream systems get a useless payload, and a server restart silently discards even that.
7. **The short-transcript gate only lives at the endpoint.** A requeued task re-enters analysis without it, so a crash-recovery path can burn LLM quota on a "wrong number" call (AC8 risk).
8. **No correlation trail.** For a failed interaction from 3 days ago, there is no queryable record of which step failed, when, or why.

Baseline on the unmodified scaffold (commit `e2b83ee`): `docker-compose up -d` works, `pytest tests/ -v` gives 5 passed. Two of those tests are `assert True` markers documenting the 45s sleep and the dialler freeze. They get replaced as the architecture changes.

---

## 3. Architecture Overview

```
Exotel ──POST /session/{sid}/interaction/{iid}/end──▶ FastAPI intake
              │  ONE Postgres transaction:
              │    interaction → ENDED · INSERT pipeline_steps (analysis, recording)
              │    INSERT audit_events: call_ended        [UNIQUE(interaction, step)]
              │  → 200 to Exotel in ms · Celery enqueue is best-effort after commit
              ▼
    pipeline_steps  (Postgres — source of truth for ALL work)
        │ claim / lease / heartbeat        ▲ re-enqueue: due or deferred work,
        ▼                                  │ expired leases, lost enqueues
   Celery workers ◀────────────────── reconciler (beat 30s)     alerts (beat 30s)
   queues: postcall_hot │ postcall_cold │ recordings │ signals
        │
        ├─ analysis:  triage — short gate (skip, AC8) / rules / cheap-LLM fallback → lane
        │      → rate limiter: atomic acquire (customer reserve → shared pool, lane ceiling)
        │            denied → status=deferred, scheduled_at=next window   [never a 429]
        │      → LLM → settle actual tokens → llm_usage (billing) → result
        │      → signal_deliveries rows created (real result only)
        ├─ recording:  poll Exotel once per attempt, persisted backoff → S3
        └─ signals:    deliver lead_stage / crm_push with retry + status

   dialler ──GET /admin/dialler/capacity──▶ dispatch_factor 0.0–1.0 (proportional)
   on-call ──GET /admin/interactions/{id}/audit──▶ full event timeline
   config  ──PUT /admin/customers/{id}/config──▶ budgets/urgency, live in ≤30s
   every state transition and error path ──▶ audit_events + structured logs
```

### Key design decisions

1. **Postgres is the source of truth; Celery/Redis is transport.** Work exists as a row before any message exists, so infrastructure failure can delay work but never erase it (Constraint 1).
2. **Intake is transactional and idempotent.** Status change, step creation, and the audit event commit together, and the unique constraint makes Exotel's webhook retries no-ops. The enqueue after commit is best-effort by design — the reconciler repairs anything lost, so intake never depends on Redis being healthy.
3. **Recording and analysis are independent parallel steps.** The LLM reads the transcript, not the audio. Splitting them removes the scaffold's 45-second recording wait from every analysis.
4. **Downstream actions fire only after analysis exists.** The scaffold's empty-payload signal dispatch from the endpoint is deleted, not patched.
5. **The short-call gate lives in the worker.** Any path into analysis — fresh, retried, replayed — hits it, so quota can't leak through crash recovery (AC8).
6. **Lanes are physically separate queues.** Analyses route to `postcall_hot` or `postcall_cold` by their triage lane (unclassified defaults to hot — treat unknown as urgent until known otherwise), recordings to `recordings`. A 100K cold backlog cannot occupy a hot worker's attention, and capacity is a deployment knob: `celery worker -Q postcall_hot` scales urgent throughput independently of everything else.
7. **The dialler slows down instead of freezing (AC7).** `GET /admin/dialler/capacity` returns a dispatch factor the dialler multiplies into its outbound rate: 1.0 below 60% pressure, linear to 0.0 at 95%, where pressure is the worst of token utilisation, request utilisation, and hot-backlog depth. No trip state, no timer: the factor recomputes from live signals, so recovery is immediate when pressure drops. The circuit breaker — 89% full speed, 90% frozen for 30 minutes, counting requests instead of the tokens that actually bind — is deleted.

---

## 4. Rate Limit Management

The core principle: **budget is acquired before the provider sees a request, never reconciled after a 429.** The scaffold fired first and failed later; this design refuses itself first, so the provider's limit is physically unreachable by our own traffic.

### How you track rate limit usage

Usage lives in Redis, one hash per fixed 60-second window (the provider's own granularity), tracking tokens and requests consumed. The check-and-reserve is a Lua script, because dozens of workers race for the same budget and "read, compare, increment" must be one atomic operation — two workers both seeing "1,400 tokens left" and both proceeding is exactly how you 429.

Cost is not knowable before the call, so accounting is **estimate-then-settle**: acquire reserves `prompt_chars/4 + 500` tokens; after the response, the provider's actual `usage.total_tokens` settles the difference — an overestimate credits the pool back for the next caller, an underestimate debits it. Between acquire and settle the estimate can be wrong, so reservations only run up to **90% of the hard TPM limit** — the 10% margin is the buffer that absorbs estimate error. Window keys expire after 180 seconds; the accounting cleans itself up.

### How you decide what to process now vs. defer

Two mechanisms, one number. Each request declares a lane, and each lane has a utilisation ceiling: **hot work may use 100% of budget, cold work only runs while utilisation is below 70%**. During a burst, utilisation exceeds 70% almost immediately — cold analyses stop being admitted and defer, leaving the whole budget to time-critical work. In quiet minutes, utilisation drops and the deferred cold backlog drains automatically. There is no scheduler process making decisions: the ceiling *is* the scheduling policy. What makes a call hot vs cold is triage (§6, Should tier); until then every call is hot, which is safe (just not yet prioritised).

### What happens when the limit is hit (recovery, not crash)

Denial is a **deferral, not a failure**. The step machine moves the step's `scheduled_at` to the next window boundary (plus 0–5s of jitter so 5,000 deferred calls don't stampede the same second), consumes no retry attempt, and emits an `llm_budget_denied` audit event with the reason and wait. The reconciler re-enqueues it when the time comes. Compare the scaffold: 429 → exception → fixed 60s Celery retry at the back of a 100K queue.

Two belt-and-braces paths: if the provider 429s anyway (limits changed upstream), the reservation is released, an `alert`-severity `llm_provider_429` event fires (this should never happen — an alert, not a log line), and the step defers honouring the provider's `Retry-After`. If the LLM call fails for any other reason, the reservation is released too — failed calls don't leak budget.

**Verified under load** (`tests/test_burst_load.py`): a 1,000-call burst — 50 urgent rebookings against 950 bookkeeping calls — runs the full pipeline against a strict mock provider that enforces the real 500 rpm / 90k tpm limits and fails the test on any request a real provider would have 429'd. Result: every urgent call processes, hundreds of cold calls provably defer with schedules and audit events, nothing fails, nothing is lost, and the provider never sees an over-limit request.

---

## 5. Per-Customer Token Budgeting

The model is **reserved slice + shared pool**, using the README's own numbers: total capacity 100 tokens/min, Customer A pre-allocates 20.

**How capacity is allocated.** Each customer may hold a `reserved_tpm` in `customer_config` (a paid guarantee; the sum of all reservations can never exceed capacity — enforced at configuration time, assumption A4). Everything not reserved forms the shared pool: with A's 20 reserved, the pool is 80. Every acquire splits reserved-first: A's first 20 tokens each minute draw from its reservation, anything beyond draws from the shared pool. The split happens inside the same atomic Lua script as the global limit check, so fairness can't be raced away.

**What the guarantee means.** A's 20 tokens/min are structurally untouchable: other customers only ever draw from the shared pool, which excludes all reservations by construction. Even if B floods the system all minute, A's next call inside its reservation is admitted. That's the difference between a guarantee and a priority — A doesn't win a race, there is no race.

**Exceeding the budget degrades softly.** When A spends past 20, it isn't cut off — it competes in the shared pool like any unreserved customer. If the pool is empty, A's request is denied with reason `customer_budget_exhausted` and the step defers to the next window; B's reserved calls still go through (that asymmetry is AC2, and the unit test exhausts A completely and proves B is untouched). No hard cutoff, no error to the customer — just deferral of their over-quota traffic.

**Unallocated headroom is work-conserving, reservations are not.** The shared pool (capacity minus all reservations) is first-come-first-served — headroom nobody paid for goes to whoever needs it. An *idle reservation*, however, stays idle: A paid for guaranteed latency, and lending A's slice out would mean sometimes not having it back in time. That's a deliberate trade: strict guarantees over maximum utilisation, and the 10% TPM margin already keeps us under the hard limit anyway.

**Attribution.** Every acquire/settle also writes an `llm_usage` row — interaction, customer, campaign, purpose (full analysis vs triage), estimated vs actual tokens, latency. "How many tokens did Customer X use this hour" is one indexed SUM; billing and 429-forensics come from the same table (Constraint 3).

---

## 6. Differentiated Processing

**The mechanism is triage-then-lane.** Every analysis step is classified before any budget is spent, and the resulting lane (hot / cold / skip) drives the rate limiter's admission ceiling (§4): hot analyses may use the full budget, cold ones only run below 70% utilisation, and skip never touches the LLM at all. Urgency semantics come from A1: hot means a person is waiting on the result (confirmed bookings need their confirmation message now; escalations were promised a human within the hour), cold means funnel bookkeeping.

**Classification is tiered, cheapest first:**

1. **Short gate (free):** fewer than 4 transcript turns — wrong numbers, instant hangups — skip the LLM entirely and resolve as `short_call` directly. This check runs in the worker, so replayed and crash-recovered steps can't sneak past it (AC8).
2. **High-precision rules (free):** regex signals that are unambiguous when present — "not interested", "already booked", "speak to a manager", "confirmed... tomorrow", Hinglish variants included. The rules are deliberately conservative: they only claim a disposition when the phrasing is decisive, and classify the clear majority of calls at zero token cost.
3. **Cheap-LLM fallback (~20x cheaper than analysis):** transcripts the rules refuse — the `hinglish_ambiguous` fixture ("dekhta hoon, sochna padega, budget tight hai...") is planted exactly to defeat keyword matching — get a disposition-only classification call on the last few turns, a fraction of the 1,500-token full analysis. This call is not free, so it obeys the same discipline as everything else: it acquires from the rate limiter first (hot priority — it's tiny and it unblocks routing) and its spend is attributed in `llm_usage` with `purpose='triage'`, keeping Constraint 3 airtight. If even the classifier can't run — no budget, provider error — triage degrades to **cold**, the safe direction: a mis-deferred urgent call is delayed, but a mis-hotted flood would burn the budget urgent calls depend on. The degraded path is visible in the audit trail (`source: fallback_no_budget / fallback_error`).

**Which dispositions are "hot" is customer configuration, not code.** `customer_config.hot_dispositions` defaults to confirmed bookings, demos, and escalations; a customer for whom callbacks are revenue-critical flips one JSON array at runtime — no deployment (this is also the tested behaviour). The triage decision (lane, disposition, source) is written to the audit trail on every classification, so "why did this call wait 4 hours" is answerable.

---

## 7. Recording Pipeline

**One poll per step execution; retries ride the step machine's persisted backoff.** The recording step asks Exotel once: 200 means upload to S3 and succeed, 404 means "not ready yet" and the step reschedules itself through the normal backoff path. With intake at t=0, polls land at roughly 30s, 90s, 210s, 450s and 930s — Exotel's real delivery window is 10–120s under load, so the schedule covers it with a wide margin and stops wasting time the moment the file is ready. Nothing sleeps: between polls the step is a `pending` row and the worker slot is free.

**Every outcome is a distinct, attributable event.** "Not ready yet" (`recording_not_ready`, info — expected during the delivery window) is deliberately a different event from a genuine failure (`recording_fetch_error`, warning — network error or an unexpected status). The scaffold collapsed both into the same silent `None`. If all attempts exhaust, the step dead-letters with its payload and fires an `alert`-severity `step_dead` event — a recording that never arrives is a parked, replayable, alerted incident, not a silent skip (Constraint 4). Success writes `recording_stored` with the S3 key.

**What the on-call engineer sees** for "why is there no recording for interaction X": the audit trail shows every poll attempt with its timestamp, then either `recording_stored`, or the dead-letter alert with the full attempt history. The scaffold's answer to the same question was a DEBUG-level log line that production never captured.

**Why single-poll-per-execution instead of an in-process retry loop:** a loop holding the worker for up to ~15 minutes would pin a slot per in-flight recording and lose its position on a crash. As a persisted step, polling survives restarts (AC3 applies to recordings too, for free) and the same reconciler, backoff, and dead-letter machinery covers it — no recording-specific infrastructure. The trade-off: retry timing is quantised by the reconciler's 30s beat, which is irrelevant against a 10–120s delivery window. Recording runs fully parallel to analysis; the LLM never waits for audio.

---

## 8. Reliability & Durability

**Postgres is the source of truth for work; Celery and Redis are just transport.** Every unit of post-call work is a row in `pipeline_steps` with a status machine: `pending → enqueued → running → succeeded`, plus `deferred` (pushed to the future by rate limiting) and `dead` (attempts exhausted). The row is created in the same transaction that marks the call ended, before anything touches Celery. If Redis loses the message, the row still says the work exists — nothing is ever only in memory.

**Claims and leases handle crashes.** A worker claims a step with a single atomic UPDATE that flips it to `running`, increments the attempt counter, and takes a 120-second lease, renewed by heartbeat while the step runs. The claim only succeeds if the step is claimable and due, so a duplicate Celery delivery — which Celery explicitly allows — claims zero rows and exits. If the worker dies mid-step, it stops heartbeating, the lease expires, and the reconciler puts the step back in play. Kill -9, OOM, redeploy: same path, no special cases.

**The reconciler is the single recovery path.** A Celery beat task runs every 30 seconds and re-enqueues three kinds of fallen-through work: pending or deferred steps whose time has come, running steps with expired leases (crashed workers — with a race guard so a live heartbeat wins), and steps stuck in `enqueued` for 5+ minutes (Celery lost the message). Worst-case recovery lag is one beat interval. Because claiming is atomic and idempotent, the reconciler can safely over-enqueue: a duplicate message claims nothing.

**Failures back off exponentially and are never dropped.** A failed attempt reschedules the step at 30s doubling per attempt, capped at 15 minutes — not the scaffold's fixed 60s regardless of cause. After 6 attempts the step goes to `dead` and its full payload is copied to `dead_letters`, so a permanently failing interaction can be replayed after the underlying cause is fixed, instead of being reconstructed from log archaeology. Going dead fires an `alert`-severity audit event. A rate-limit deferral is deliberately not a failure: it consumes no attempt and doesn't back off — it just moves `scheduled_at` to when budget exists.

This replaces both halves of the fragile pair, and both are now deleted: the legacy Celery task with its uncoordinated `self.retry()` (able to double-process against the Redis retry queue), and `retry_queue.py` itself (same Redis as the thing it backed up, non-atomic dequeue, no dead-lettering). The step machine's claim/backoff/dead-letter path is the only retry mechanism left.

**Downstream actions get the same treatment.** Each signal (lead-stage update, CRM push) becomes a `signal_deliveries` row created after analysis, claimed atomically, delivered with exponential-backoff retry and status tracking, dead-lettered with an alert when exhausted, and swept by the same reconciler if its message is lost. The scaffold's `asyncio.create_task` fire-and-forget — no record, no retry, gone on restart — is deleted. A CRM outage now means delayed pushes with a visible retry trail, not silently missing ones.

**Verified by integration tests** (`tests/test_durability_integration.py`): a worker killed mid-task (claimed, lease never renewed — exactly the state a kill -9 leaves) is recovered by the reconciler and completes on re-execution, with the death visible in the audit trail; a full Redis wipe with five enqueued steps loses none of them; and a rate-limit deferral completes through the same machinery once budget returns.

---

## 9. Auditability & Observability

**Every pipeline event goes to two places with identical fields: a structured log line and a row in `audit_events`.** Logs give real-time visibility and feed whatever log aggregator runs in production. The table is the permanent, queryable record — logs rotate, Postgres doesn't. A DB outage never blocks processing: if the audit insert fails, the failure itself is logged and the pipeline continues, so observability degrades to logs-only instead of taking the system down.

### What you log (and what fields every log event includes)

Every event carries: `interaction_id` (the correlation ID — mandatory, enforced by the API of `audit_logger.emit`), `customer_id`, `campaign_id`, `step` (analysis/recording/signal/intake), `event_type`, `severity`, a JSONB `detail`, and a timestamp. Event types cover every stage transition (call_ended, step_claimed, llm_requested, llm_completed, recording_uploaded, signal_delivered, ...) and every error path (llm_budget_denied, recording_not_ready, step_dead, audit_persist_failed, ...). Severity has three levels: `info` for normal transitions, `warning` for retryable failures, `alert` for things a human must see.

**The on-call story.** "Interaction X failed 3 days ago, why?" is one query: `SELECT * FROM audit_events WHERE interaction_id = 'X' ORDER BY created_at`. The result reads as a timeline — what ran, what it decided, where it stopped, and the error detail at the point of failure. The index `(interaction_id, created_at)` makes this cheap at any table size; `(severity, created_at)` serves the reverse question, "what needs attention right now". Writes can join the caller's DB transaction (pass `session=`), so an event and the state change it describes commit or roll back together.

### Alert conditions

An evaluator runs on Celery beat every 30 seconds and fires `alert_fired` audit events (severity `alert`, under a documented zero-UUID system scope) for three conditions:

1. **Rate-limit utilisation ≥ 80%** (tokens or requests, whichever is higher) — the "trending toward the ceiling" early warning, with the full usage snapshot in the event detail. This is the Should-item "alert thresholds tied to rate limit utilisation".
2. **Hot backlog stalled** — the oldest due, unfinished hot analysis has been waiting ≥ 120 seconds, which is A1's urgent-result target being missed. This catches worker outages, budget starvation, and queue misconfiguration alike, because it measures the outcome (work waiting) rather than any one cause.
3. **Dead letters arriving** — anything dead-lettered in the last 5 minutes, with a per-source breakdown (`recording` vs `analysis` vs `signal`), which is also how recording failures surface to a human (Constraint 4).

Alerts deduplicate through a Redis arm/re-arm key: a persisting condition fires once per 5-minute window, not every beat — an on-call engineer gets a page, not a pager storm. In production these events feed whatever alerting sink exists (PagerDuty webhook, Slack) by tailing `audit_events` or the identical log stream; the conditions and thresholds live in config, not code.

---

## 10. Data Model

**Migration tooling.** Schema changes ship as versioned Alembic migrations, not edits to `data/schema.sql`. The reason: `schema.sql` only runs when a fresh Postgres volume is created, so it can never change a database that already has data — and in production this system always has data. Alembic is SQLAlchemy's own migration tool and the codebase already defines its models on a SQLAlchemy declarative `Base`, so new tables are defined as models next to the existing ones and the migration is generated from them. `alembic/env.py` reads the database URL from `src/config.py`, the same setting the app uses, so migrations and application can never point at different databases. The pre-existing tables (`leads`, `sessions`, `interactions`) stay owned by `schema.sql` as the baseline — the standard approach when adopting Alembic on an existing database.

Tables are added incrementally: each feature ships its own migration in the commit that needs it. The full schema and per-table reasoning accumulate below.

**`audit_events`** — one row per pipeline event, keyed by `interaction_id` (§9). Indexed on `(interaction_id, created_at)` for the on-call timeline query and `(severity, created_at)` for "what needs attention now". `customer_id`/`campaign_id` are denormalised so billing and campaign queries need no joins.

**`pipeline_steps`** — the durable work queue (§8). One row per (interaction, step); the unique constraint on that pair is what makes webhook retries and duplicate Celery deliveries harmless. `status` + `scheduled_at` are indexed together because the reconciler's scan and the "what is due" query filter on exactly that pair. `payload` carries everything the worker needs, so a step is executable even if Redis lost the original message. `lease_expires_at` is the crash detector.

**`dead_letters`** — terminal failures with their full payload (§8). Exists so "retries exhausted" means "parked for replay", never "gone". `replayed_at` tracks whether a human has already re-driven it.

The effective DDL (as produced by the migrations — `alembic upgrade head` creates exactly this):

```sql
CREATE TABLE audit_events (
    id              bigserial PRIMARY KEY,
    interaction_id  uuid NOT NULL,
    customer_id     uuid,
    campaign_id     uuid,
    step            varchar(30),
    event_type      varchar(60) NOT NULL,
    severity        varchar(10) NOT NULL DEFAULT 'info',
    detail          jsonb NOT NULL DEFAULT '{}',
    created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_audit_events_interaction_created ON audit_events (interaction_id, created_at);
CREATE INDEX ix_audit_events_severity_created ON audit_events (severity, created_at);

CREATE TABLE pipeline_steps (
    id               uuid PRIMARY KEY,
    interaction_id   uuid NOT NULL,
    customer_id      uuid NOT NULL,
    campaign_id      uuid NOT NULL,
    step             varchar(30) NOT NULL,
    status           varchar(15) NOT NULL DEFAULT 'pending',
    lane             varchar(10),
    attempt          integer NOT NULL DEFAULT 0,
    max_attempts     integer NOT NULL DEFAULT 6,
    scheduled_at     timestamptz NOT NULL DEFAULT now(),
    lease_expires_at timestamptz,
    payload          jsonb NOT NULL DEFAULT '{}',
    last_error       text,
    celery_task_id   varchar(255),
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    completed_at     timestamptz,
    CONSTRAINT uq_pipeline_steps_interaction_step UNIQUE (interaction_id, step)
);
CREATE INDEX ix_pipeline_steps_status_scheduled ON pipeline_steps (status, scheduled_at);

CREATE TABLE dead_letters (
    id             uuid PRIMARY KEY,
    interaction_id uuid,
    source         varchar(30) NOT NULL,
    payload        jsonb NOT NULL,
    error          text,
    attempts       integer,
    created_at     timestamptz NOT NULL DEFAULT now(),
    replayed_at    timestamptz
);
```

```sql
CREATE TABLE customer_config (
    customer_id      uuid PRIMARY KEY,
    reserved_tpm     integer NOT NULL DEFAULT 0,
    hot_dispositions jsonb NOT NULL DEFAULT '["rebook_confirmed", "demo_booked", "escalation_needed"]',
    config           jsonb NOT NULL DEFAULT '{}',
    updated_at       timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE llm_usage (
    id               bigserial PRIMARY KEY,
    interaction_id   uuid NOT NULL,
    customer_id      uuid NOT NULL,
    campaign_id      uuid NOT NULL,
    purpose          varchar(20) NOT NULL,
    provider         varchar(50),
    model            varchar(100),
    tokens_estimated integer,
    tokens_used      integer NOT NULL,
    latency_ms       double precision,
    created_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_llm_usage_customer_created ON llm_usage (customer_id, created_at);
CREATE INDEX ix_llm_usage_interaction ON llm_usage (interaction_id);
```

**`customer_config`** — the budget guarantee (`reserved_tpm`, §5) and which dispositions are urgent for this customer (`hot_dispositions`, §6), changeable at runtime with no deploy. **`llm_usage`** — one row per LLM call for billing attribution (Constraint 3), indexed for per-customer time-range sums and per-interaction lookups.

```sql
CREATE TABLE signal_deliveries (
    id             uuid PRIMARY KEY,
    interaction_id uuid NOT NULL,
    customer_id    uuid,
    signal_type    varchar(30) NOT NULL,
    status         varchar(15) NOT NULL DEFAULT 'pending',
    attempt        integer NOT NULL DEFAULT 0,
    max_attempts   integer NOT NULL DEFAULT 5,
    scheduled_at   timestamptz NOT NULL DEFAULT now(),
    payload        jsonb NOT NULL DEFAULT '{}',
    last_error     text,
    delivered_at   timestamptz,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_signal_deliveries_due ON signal_deliveries (status, scheduled_at);
CREATE INDEX ix_signal_deliveries_interaction ON signal_deliveries (interaction_id);
```

**`signal_deliveries`** — durable downstream actions (§8): every CRM push and lead-stage update is a tracked row with retry state, so a downstream outage delays deliveries visibly instead of losing them silently.

---

## 11. Security

**What is sensitive here (A8):** transcripts are recorded conversations containing lead PII — names, phone numbers, appointment details, complaints. Recordings are the same content as audio. The `leads` table holds names, phones, emails. Token usage and audit metadata are business-sensitive but not PII (deliberately: no audit event ever contains transcript content, only counts and classifications).

**At rest.** Transcript fields (`transcript_text`, `conversation_data`) are Fernet-encrypted (AES-128-CBC + HMAC) inside every `pipeline_steps` payload at creation — the single choke point all work flows through — and decrypted only in the worker at execution. Dead letters copy the payload as-is, so parked failures inherit the encryption for however long they sit. A dump of the pipeline tables leaks no conversation content; the tests assert the at-rest bytes contain none of the seeded PII. Recordings: production uploads set S3 server-side encryption with bucket policies denying unencrypted puts (documented, not exercised — S3 is mocked per A6). The pre-existing `interactions.conversation_data` column remains plaintext: encrypting it is a data migration over live customer data with dashboard read-path changes, out of scope here and listed as a known weakness (§14).

**Key management.** The key comes from the environment (`.env`, gitignored; `.env.example` documents generation) — never committed. Tests generate an ephemeral key per run. Rotation is out of scope: it needs envelope encryption or a re-encryption job, noted in §15.

**In transit.** External calls (Exotel, LLM provider, S3) are HTTPS; Postgres/Redis links run inside the deployment's private network, with TLS assumed for anything crossing a boundary.

**Access discipline.** Logs and audit events carry IDs, classifications, and counts — never transcript text, so log aggregators and the `audit_events` table stay PII-free by construction. The replay path (dead letters) returns encrypted payloads only to the worker that owns the key.

---

## 12. API Interface

**The external contract is unchanged: same route, same request body, same response shape.** Exotel doesn't care about our internals, and keeping the contract means no coordination with the telephony provider and no risk window during rollout. This is a deliberate decision, not an omission (Constraint 6).

What changed is behaviour behind the contract:

1. **Intake is idempotent.** Exotel retries on its 5s timeout; previously each retry re-enqueued the full processing payload. Now a retry creates nothing (unique constraint on interaction+step) and returns 200 with a "duplicate" message — same status code, so a retrying client needs no changes.
2. **The 200 means something stronger now.** Before: "we put a message on a queue" (which a Redis restart could erase). Now: "the work is committed to Postgres". The response is returned only after the transaction commits.
3. **No side effects fire from the endpoint anymore.** The premature signal dispatch with an empty analysis result is deleted; downstream systems now only ever receive real analysis output, from the worker.
4. **Failure semantics:** if the broker is down at enqueue time, intake still returns 200 — the steps sit in `pending` and the reconciler enqueues them within 30 seconds. The webhook's success no longer depends on Redis being alive.

**Added surface (new, additive — nothing existing changed):** an admin router under `/api/v1/admin` with four operational endpoints: `PUT /customers/{id}/config` (budgets and hot dispositions at runtime, with over-reservation rejected at config time per A4), `GET /customers/{id}/config`, `GET /interactions/{id}/audit` (the on-call query as an endpoint), and `POST /dead-letters/{id}/replay` (re-drive a parked failure once the cause is fixed; replay-once enforced). In production this router sits behind internal auth — the scaffold has no auth layer to integrate with, noted in §14.

---

## 13. Trade-offs & Alternatives Considered

| Option | Why Considered | Why Rejected / What You Chose Instead |
|--------|---------------|--------------------------------------|
| Audit trail in logs only (no table) | Zero schema cost, log aggregators can search | Logs rotate and aren't transactional. The 3-days-later debugging requirement needs an indexed, permanent record. Chose both: same fields to logs and to `audit_events`. |
| Pooled async DB engine (scaffold default) | Fewer connection handshakes | asyncpg pool connections bind to one event loop; this app creates a loop per Celery task, so pooling breaks across loops (latent scaffold bug, exposed by the audit tests). Chose `NullPool`; real pooling belongs to pgbouncer at the infra layer. |
| Module-level async Redis client (scaffold default) | Simple import-and-use | Same loop-binding bug as the DB engine: breaks from the second Celery task per worker process. Chose a loop-local wrapper that recreates the client when the loop changes. |
| Canned-string mock LLM (scaffold default: always "unknown", always 1500 tokens) | Simplest possible stub | A mock that always answers the same thing can't test routing, triage, or token accounting. Chose a deterministic keyword-driven mock that classifies the fixture transcripts (Hinglish included), returns prompt-proportional token usage, and injects 429s/latency on demand — so rate-limit and triage behaviour is testable with no API key (Constraint 5). |
| Sliding-window rate limiting | Smoother than fixed windows; no boundary burst | A fixed window admits up to ~2× in the seconds straddling a boundary. Accepted: the 10% TPM margin absorbs it, and the fixed-window Lua script is simple enough to verify by reading. A sliding log costs a sorted-set per request and far trickier atomicity. |
| Token bucket per second (classic) | Industry-standard shape | The provider enforces per-minute quotas, so per-second smoothing adds machinery without changing what the provider sees. Matching their window makes usage vs limit directly comparable. |
| Fixing the circuit breaker (half-open states, token counting, shorter freezes) | Smaller diff than replacing it | Any breaker is still binary at its threshold, and freezing the *dialler* to protect the *post-call* pipeline couples revenue to a background backlog. A proportional dispatch factor removes the cliff entirely and recovers instantly; the durable pipeline already guarantees nothing is lost while dispatch slows. |

---

## 14. Known Weaknesses

1. **Reads of pre-existing entities are still mocked (A6).** `_load_interaction` returns the seeded demo entities instead of querying the `interactions` table. Every *new* table uses real persistence, so the seam is narrow and visible in one function — but wiring it is the first thing I'd do with the real system.
2. **The legacy `interactions.conversation_data` column is plaintext.** Encryption covers every copy the new pipeline makes; the original column needs a backfill migration over live customer data plus dashboard read-path changes, which I didn't want to fake against mocked reads.
3. **The admin router has no auth.** The scaffold has no auth layer to integrate with; in production these endpoints sit behind internal service auth. Until then, budget config and replay are open to anyone who can reach the service.
4. **Cold-lane starvation is possible in a saturated system.** Hot work can consume 100% of budget indefinitely; a permanently busy platform would keep deferring the same cold calls past the 24h target (A1). There is no aging mechanism that promotes long-deferred work yet (§15).
5. **Accounting has two documented approximations.** Settles apply the estimate/actual delta to the *current* window, and the shared-pool counter moves by the acquire-time fraction. Both can drift a few percent inside a window; the 10% TPM margin — not these counters — is what protects the hard limit, and the burst test confirms the provider never sees an over-limit request.
6. **Fixed windows admit boundary bursts.** Up to ~2× the per-minute rate can land in the seconds straddling a window edge; accepted (and margin-absorbed) in exchange for a Lua script simple enough to verify by reading (§13).
7. **Triage rules are English/Hinglish regexes.** High precision by design, but a new market's phrasing means rule updates — until then everything unfamiliar pays the cheap-LLM classification cost.
8. **Recovery latency is quantised by the 30s reconciler beat.** A crashed worker's step waits lease-expiry plus up to one beat before resuming; fine for this workload, but a latency-sensitive system would want LISTEN/NOTIFY instead of polling (§15).

---

## 15. What I Would Do With More Time

1. **Wire real persistence for `interactions`/`leads`** — replace the mocked loader with actual queries, update `interaction_metadata` transactionally with step completion, and add a versioned results table so a retry can never overwrite history.
2. **Encrypt the legacy transcript column** — envelope encryption (data keys wrapped by a KMS master key, enabling rotation), a chunked backfill migration, and dashboard decryption at read time. Rotation then also covers the pipeline payloads.
3. **Cold-lane aging** — a deferral-age ceiling (e.g., deferred > 12h → promote to hot) so saturation degrades to "late" instead of "never", making the A1 24h target enforceable rather than aspirational.
4. **Auth on the admin surface** — internal service-to-service auth for config/replay, with config changes writing their own audit events (who changed customer X's budget, when).
5. **Multi-key routing** — per-key token buckets and a router across N provider keys/models; the limiter already isolates state per prefix, so this is mostly wiring plus failover policy.
6. **Event-driven recovery** — Postgres LISTEN/NOTIFY to wake the reconciler on step insertion/deferral instead of 30s polling, cutting worst-case recovery latency an order of magnitude.
7. **Real alert sink and dashboards** — ship `alert_fired` events to PagerDuty/Slack, and Grafana over `llm_usage`/`audit_events`/queue depths (the queryable data all exists; it needs panels).
8. **Chaos testing in CI** — automate what the durability tests do by hand: kill workers and flush Redis under generated load on every merge, asserting the zero-loss invariant continuously.
