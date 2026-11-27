# OpenAI Managed Agents middleware architecture

```text
FlutterFlow client
  ├─ Firebase ID token
  ├─ message + optional middleware thread_id/client_turn_id
  └─ SSE response
        │
        ▼
Cloud Run gateway
  ├─ verifies Firebase identity and resolves server-owned billing subject
  ├─ checks the configured available-balance floor (read-only)
  ├─ creates/loads OpenAI-hosted session from saved remote_agent_id
  ├─ claims the OpenAI session in Firestore; rejects concurrent inputs with HTTP 409
  ├─ subscribes to session events, then submits an idempotent input event
  ├─ binds the provider root-turn ID to the local request at terminal completion
  ├─ streams output and retains raw root/subagent turn usage reports
  └─ publishes completed turn and raw reports to Pub/Sub
        │
        ▼
Persistence worker
  ├─ recovers expired session claims; releases only after terminal or no-submit proof
  ├─ recovers missing usage from the session with bounded read-only lookups
  ├─ aggregates tokens and applies the versioned per-turn rate card
  ├─ persists transcript and idempotency marker
  ├─ creates the immutable per-turn billing ledger and lifecycle marker atomically
  ├─ moves priced usage into the session batch and tracks its provisional estimate separately
  ├─ settles due batches in scheduled, idempotent reconciliation shards
  └─ runs the daily provider-cost reconciler (admin key; worker only)
       ├─ imports OpenAI organization Costs API daily buckets and line items
       ├─ re-fetches a bounded lookback so revised provider totals are captured
       ├─ materializes daily customer weights before applying changes
       ├─ applies independently verified category shares in idempotent shards and records wallet true-ups
       └─ routes unresolved categories to a durable review queue without blocking verified categories
```

## OpenAI API contract

- `POST /v1/agents/sessions` uses the configured saved `agent_id` and `{type: "openai_hosted"}` environment. The saved session ID is stored in the server-owned thread record.
- `GET /v1/agents/sessions/{session_id}/events?stream=true` is opened before `POST /v1/agents/sessions/{session_id}/events` submits `agent.session.input.message`.
- The message submission carries the middleware's stable turn ID as `Idempotency-Key`.
- The stream ends only on root `agent.session.turn.completed`, `turn.failed`, or `turn.cancelled`; subagent terminal events are retained for usage aggregation.
- The gateway sends `Authorization: Bearer ...` and `OpenAI-Beta: agents=v1`. It does not call the Agents SDK.

## Billing and state boundaries

- Authentication, billing identity, turn identity, Agent ID selection, and usage fields are server-owned. Clients cannot authoritatively set them.
- Firestore collection names are resolved through Terraform configuration. Runtime transcript collections may be stack-scoped; shared wallet, transaction, and billing-period collections retain the configured central names.
- The gateway streams; the worker owns durable transcript and financial mutations.
- Session creation persists the verified OpenAI model, pricing version, and complete rate-card snapshot on the server-owned thread. Follow-up turns use that saved configuration rather than the current registry model; sessions without a valid pinned snapshot are rejected for a new-session or verified-migration path.
- One Firestore claim document is keyed by a hash of the OpenAI session ID, so concurrent
  gateway instances and duplicate local thread records contend on the same lease. A second
  transactionally written provider-turn mapping binds each provider turn ID to one local
  request globally, and a local request cannot later be rebound to a different provider
  turn. Expiry alone never transfers the claim: the worker first checks session turns and
  their input hashes. Ambiguous matches remain blocked for another recovery pass.
- Token aggregation and pricing happen in the persistence worker after the model response, not in the gateway stream. The customer response is not held open for usage recovery or pricing.
- Every turn keeps a versioned per-turn token-rate estimate in its immutable ledger. Customer wallet debits are grouped by authenticated owner, OpenAI session, and billing month, closing on session inactivity, a maximum age, turn count, or provisional exposure threshold. The worker-owned lifecycle document carries pending batch state (the legacy collection name is retained for compatibility; no separate per-turn batch-entry document is created); the batch transaction is idempotent and updates the wallet once, while individual ledgers remain available for audit.
- The gateway only compares current `available_credit_nanos` with the configured minimum balance (default 50,000,000 nanos / $0.05). It performs no billing writes, usage pricing, reservation, hold, or debit. After the turn, the worker atomically creates the immutable ledger and its lifecycle marker. The threshold is an eligibility floor, not a spend cap; concurrent requests and unsettled batch usage can exceed the visible balance. `pending_batch_usage_nanos` contains provisional estimates only. Known turn-level usage is batched even when another root or subagent report is missing; the batch closes within five minutes by default while provider lookup continues independently. At close, the worker debits the estimate against available funds and moves any shortfall to shared wallet `usage_debt_nanos`; the central billing service's idempotent top-up flow repays that debt before crediting the remaining top-up amount. Missing usage is never treated as zero and missing usage alone does not block subsequent requests.
- When complete provider usage arrives, an open batch's estimate is replaced in place. If its estimate was already settled, every distinct authoritative usage revision gets an idempotent, sequenced wallet-transaction audit record and changes only the difference from the cumulative amount already assessed. Positive amounts debit available funds and add any shortfall to shared debt; downward corrections reduce debt and restore available credit for the amount no longer owed. The ledger and reservation marker remain available through the seven-day lookup window, after which unresolved usage enters manual review. Due-time indexes keep unchanged retries out of each scheduled scan.
- Direct settlement (when batching is disabled) and turns with no usable estimate follow the same available-balance-first rule and move any remaining assessed charge to `usage_debt_nanos`; provisional batch estimates are not separately recorded as debt. The central billing service's shared v4 credit operation repays wallet debt before crediting top-up remainder.
- The daily OpenAI Costs API import is aggregate provider evidence, not provider-native customer metering. Provider `project_id`/`user_id` dimensions are not Firebase `billing_subject_id`; the middleware applies only versioned, validated category allocation rules. Unresolved categories stay in the durable review queue while independently verified categories can be trued up. Matching token categories use their matching local token counts; web searches use a complete count match against distinct completed middleware search items; hosted-container costs use a duration-weighted activity proxy based on OpenAI root-agent turn elapsed milliseconds (`started_at` to `completed_at`) for uniquely attributed active sessions of the matching size. This proxy is not container runtime or billable container minutes; incomplete timing leaves that container category unallocated for review. Unknown and unattributed rows remain unallocated. See the root README's allocation limits and policy version.
- Billing settlement, usage recovery, and provider-cost wallet adjustments are sharded and idempotent. Daily allocation materializes customer weights and denominators before applying wallet changes; each wallet update retains a component-level audit trail. Sharding removes the former single-request scan ceiling, but production capacity still requires a staging load test at the intended traffic and Firestore scale.
- The worker retries read-only usage lookups when stream reports omit usage. If counts remain unavailable, the ledger records unavailable/unpriced rather than inventing token counts.

## Operations

- Store `OPENAI_API_KEY` in Secret Manager; never embed it in the registry or client. Terraform grants the gateway and worker access; the worker uses the key only for read-only missing-usage recovery.
- If daily provider-cost import is enabled, store a separate organization admin key as `OPENAI_ADMIN_API_KEY`; Terraform exposes it only to the worker and grants it no gateway access.
- The registry model must match the saved Agent. Unknown models or missing price-card entries fail closed.
- This worker currently marks local thread deletion complete without deleting the OpenAI-hosted session. Do not promise remote session deletion until that lifecycle is implemented and tested.
