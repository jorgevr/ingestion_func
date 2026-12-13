<!--
  Sync Impact Report
  ==================
  Version change: 1.4.0 -> 2.0.0   (DRAFT, not ratified)
  Reason: subordinate this constitution to the workspace platform
  constitution and align it with ADRs 0001-0005.
  Added sections:
    - Precedence: platform constitution + ADRs are binding and win on conflict.
  Modified principles:
    - Purpose: PVDAQ is historical-static (no daily polling); Service Bus
      queues only.
    - II: now "Structural Validation at the Boundary". Validates messages,
      not rows. Schemas owned by root contracts/ (ADR 0004), not a local
      schemas/ artifact.
    - VI: a crash between write and emit must be recoverable by a
      reconciliation sweep, not by manual dead-letter inspection
      (no silent drops).
    - VII: queues only (Basic tier). Event Grid and Azurite Queue removed.
      Versioned event types (ADR 0002). Registry is root contracts/
      (topics.md manifest retired). Broker DLQ only; pvdaq-dead-letter
      retired (ADR 0001).
    - VIII: container is `bronze`; create-only writes; object naming frozen
      pending ADR 0001 amendment / task R2.7.
  Modified sections:
    - Development Workflow: Constitution Check covers the platform
      constitution too.
    - Governance: no longer "supersedes all other practices".
  Follow-up TODOs:
    - Task: reconciliation sweep for stored-but-never-emitted datasets (VI).
    - Task: create-only bronze writes, if not already enforced (VIII).
    - Task: remove topics.md / schemas-artifact references from code and docs.
    - Vendor docs/platform-constitution.md and add it to the drift check.
-->

# Energy Ingestion Boundary Constitution

## Precedence

1. Workspace ADRs (`docs/adr/`) and the **platform constitution**
   (`.specify/memory/platform-constitution.md`, a byte-identical copy of the
   workspace `docs/platform-constitution.md`). **Read the platform constitution
   before this file.** Every `/speckit.plan` Constitution Check covers both.
2. This service constitution: service-specific rules only.
3. Feature specs, plans and tasks.

A rule in this file that contradicts a higher level is a defect: raise it, do
not follow it.

## Purpose

The hardened entry point between the outside world and the event
backbone. This service owns the Azure Functions (Python) that fetch source
datasets (today the historical PVDAQ archive on the OEDI data lake; later
live vendors such as PVOutput), store them byte-for-byte in the `bronze`
container with a `metadata.json`, and emit dataset-level CloudEvents to
Service Bus queues. Row-level parsing, validation and transformation belong
to `processing-func`.

PVDAQ is a `historical-static` source (platform constitution section 5): it
is ingested as a historical backfill with no daily polling, and gaps in it
are never chased by re-ingestion.

## Core Principles

### I. Function Isolation

Every Azure Function MUST operate as an independent unit of deployment
and failure.

- Each vendor integration (PVDAQ, PVOutput, webhook receiver) MUST
  reside in its own Function with its own trigger binding.
- Functions MUST NOT share in-process state; all shared context MUST
  flow through bindings, environment variables, or external stores.
- A failure in one Function MUST NOT cascade to another; each Function
  MUST handle its own errors and return appropriate HTTP / trigger
  status codes.
- Functions MUST be independently deployable and independently
  scalable.

**Rationale:** Blast-radius containment — a poison message from one
vendor must never disrupt ingestion of another.

### II. Structural Validation at the Boundary

Everything that crosses the boundary MUST be structurally validated before
it is acted on, but this service validates *messages and transport*, never
row content.

- Inbound messages (timer/queue payloads, webhook bodies, vendor API
  responses that drive control flow such as S3 listings) MUST be validated
  against a versioned schema as the first step after deserialization.
- Dataset files are NOT parsed or validated row by row here. A file is
  stored exactly as received; checksum, size and content type are the only
  checks applied to file bytes.
- Message and at-rest record schemas are owned by the root `contracts/`
  registry (ADR 0004). This service uses byte-identical vendored copies and
  never edits them by hand; changes go through the Contract Owner.
- A message that fails validation is message-deterministic: it is
  dead-lettered on the first attempt and never retried (AGENTS.md, failure
  classification policy).
- Schema evolution follows ADR 0002: additive change is a minor version;
  a breaking change is a new versioned type.

**Rationale:** The boundary decides what is trusted, but it stays
lightweight. Whether a *row* is valid depends on the mapping and the
canonical model, which live in processing. One authoritative registry
prevents producer/consumer drift.

### III. Metadata Enrichment

Every raw event MUST be enriched with provenance and routing metadata
before emission.

- Enrichment MUST add at minimum: `source_vendor`, `ingestion_timestamp`
  (UTC ISO-8601), `schema_version`, `mapping_version`, and
  `correlation_id`.
- `mapping_version` tags the version of the vendor-to-raw mapping logic
  that produced the event; this service tags the version but MUST NOT
  execute canonical mapping. The authoritative mapping version MUST be
  published by the mapping service as an environment variable
  (`MAPPING_VERSION_{VENDOR}`) or a Key Vault secret; this service
  reads the value at startup and stamps it onto events. If the version
  is unavailable, the Function MUST use the sentinel value `"unknown"`
  and emit a warning metric.
- Enrichment MUST NOT mutate the original payload; metadata MUST be
  attached in an envelope or dedicated metadata block alongside the raw
  data.
- Additional vendor-specific metadata (e.g., site ID, system ID) MUST
  be extracted and surfaced when available.

**Rationale:** Downstream consumers depend on metadata for routing,
replay, and audit — events without provenance are untraceable.

### IV. Managed Identity

All authentication to Azure services MUST use Managed Identity; no
secrets in code or configuration.

- Functions MUST authenticate to Service Bus, Key Vault, Storage,
  and any other Azure resource using System-Assigned or User-Assigned
  Managed Identity.
- Connection strings, API keys, and SAS tokens MUST NOT appear in
  application settings, source code, or environment variables; secrets
  required for third-party vendor APIs MUST be retrieved from Key Vault
  at runtime via Managed Identity.
- Local development MUST use `DefaultAzureCredential` to fall back to
  developer identity without code changes.
- Infrastructure-as-code MUST provision RBAC role assignments; no
  shared-key access policies.

**Rationale:** Secrets in config are the most common breach vector for
cloud functions — Managed Identity eliminates this class of risk.

### V. Structured Observability

All logging, tracing, and metrics MUST be structured, correlated, and
emitted to Azure Monitor / Application Insights.

- Log entries MUST be structured JSON (no free-text print statements);
  every entry MUST include `correlation_id`, `function_name`, and
  `vendor`.
- Functions MUST emit custom metrics for: events received, events
  validated, events rejected, events emitted, and processing latency.
- Distributed tracing MUST propagate `traceparent` headers where
  applicable; all emitted events MUST carry the originating trace ID.
- Alerts MUST be configurable on: validation failure spikes, emission
  failures, and abnormal latency.

**Rationale:** The boundary is the first place to detect upstream data
quality issues and the last place to detect emission failures —
observability here protects the entire pipeline.

### VI. Idempotency

Every ingestion path MUST guarantee effectively exactly-once emission of
dataset events, through at-least-once delivery plus idempotent
deduplication.

- Each ingested source object MUST have a deterministic idempotency key
  derived from its identity and content (e.g. vendor + source key + content
  hash), never from transport-level IDs.
- The idempotency record MUST be written before emission (write-before-emit).
- A crash between the storage write and the emission MUST NOT lose the
  dataset. A reconciliation sweep MUST be able to find bronze objects whose
  metadata exists but whose event was never emitted, and emit them. Manual
  inspection of a dead-letter queue is not an acceptable recovery path
  (platform constitution: no silent drops).
- Idempotency records MUST carry a retention appropriate to the source:
  at least 24 hours for poll-based sources; historical-static sources are
  tracked by source key for as long as the source is ingested.
- This service is the first line of deduplication. Processing is also
  idempotent (defence in depth), but this service MUST NOT rely on it.

**Rationale:** Vendor APIs retry, polls overlap and processes crash. The
boundary absorbs duplicates; the reconciliation sweep closes the one gap
write-before-emit leaves open.

### VII. Event Emission Rules

All events emitted by this service MUST target Azure Service Bus **queues**
(Basic tier: no topics, subscriptions or Event Grid), using the Service Bus
emulator locally, as immutable, self-describing messages.

- Events MUST use the CloudEvents 1.0 envelope defined in the root
  `contracts/` registry, including `type`, `source`, `id`, `time`,
  `datacontenttype` and `dataschema`, plus `correlation_id` and a real
  `traceparent` (ADR 0003).
- The `data` payload describes the stored dataset (storage path, file hash,
  size, site ID, version); enrichment metadata lives in extension attributes.
- Event types follow ADR 0002 and carry their major version, e.g.
  `solar.pvdaq.dataset.available.v1`. The unversioned type emitted today is
  a migration item (`docs/contract-migration.md`), not a pattern to copy.
  New event types MUST be registered in the root `contracts/` registry and
  `docs/contracts.md` before first use.
- Each event type targets exactly one well-known queue; no routing logic
  beyond queue selection.
- Transient emission failures retry with exponential backoff. Exhausted
  retries and message-deterministic failures go to the broker dead-letter
  sub-queue of the queue being processed and MUST alert. There is no
  application-level dead-letter queue (`pvdaq-dead-letter` is retired,
  ADR 0001).
- Events are immutable once emitted.

**Rationale:** The event backbone depends on a predictable, immutable stream
of dataset-level signals. One registry, one naming rule and one dead-letter
mechanism per category keep both services aligned.

### VIII. Raw Dataset Storage — Bronze Layer

All downloaded data MUST be persisted to the `bronze` container (ADR 0001)
before any event is emitted.

- Files MUST be written with streaming/chunked uploads so memory stays
  bounded regardless of file size.
- Files MUST be stored at a deterministic, partition-friendly path:
  `source={vendor}/dataset={site_id}_{category}/ingestion_date={YYYY-MM-DD}/{dataset}_v{version}.csv`
  `ingestion_date` is the UTC date of ingestion, not the source file's
  last-modified date.
- **Object naming is under review** (ADR 0001 amendment, task R2.7). Two
  different source files that reduce to the same `category` can resolve to
  the same path. Until R2.7 is decided, `extract_category` and bronze path
  construction MUST NOT be changed except through a Contract Owner task.
- Storage is append-only. Writes MUST use create-only semantics (fail if the
  object already exists), so a naming collision fails loudly instead of
  silently overwriting. Re-ingestion creates a new version.
- A SHA-256 hash MUST be computed during upload and recorded in the
  object's `metadata.json` (contract `metadata-file.v1`).
- Event emission MUST NOT occur until the storage layer confirms the write
  (write-before-emit).
- Locally, Azurite replaces ADLS Gen2 through the same Blob API code path
  (ADR 0005); only endpoint and credentials differ.

**Rationale:** Bronze is the only place the platform can answer "what did
the source actually send?". A silent overwrite there is unrecoverable data
loss, so collisions must fail, not win.

## Ownership Boundaries

### This Service Owns

- Azure Functions (Python) for all vendor integrations
- Webhook receivers and vendor polling schedules
- Streaming download of raw vendor files
- ADLS Gen2 bronze writes (streaming upload, path management, blob client)
- Dataset metadata registration (file tracking store)
- File-level idempotency — skip files already successfully ingested
- Dataset-level CloudEvent emission (`solar.pvdaq.dataset.available`)
- Emission to Service Bus queue (prod) or Service Bus emulator queue (local)
- Observability at the ingestion boundary

### This Service Does NOT Own

- Row-level CSV parsing, schema validation, or normalization
- Per-row event emission or per-row dead-lettering
- Canonical data model or unit conversion
- Mapping execution (vendor-to-canonical transformation)
- AI/ML inference logic
- Databricks pipelines or downstream processing
- Event routing rules beyond topic/queue selection

## Development Workflow

- All changes MUST pass schema validation unit tests and emission
  contract tests before merge. Emission contract tests MUST verify:
  (a) the emitted message conforms to the CloudEvents envelope schema,
  (b) required extension attributes (`source_vendor`, `schema_version`,
  `correlation_id`) are present, (c) the target topic matches the
  event-type naming convention, and (d) dead-letter routing activates
  after retry exhaustion.
- New vendor integrations MUST include: a JSON Schema, an integration
  test with sample payloads, and observability instrumentation.
- Infrastructure changes MUST be expressed as code (Bicep / Terraform)
  and reviewed alongside application changes.
- Each Function MUST declare its concurrency and scaling limits in
  `host.json` or per-function configuration. At minimum:
  `maxConcurrentRequests` (HTTP triggers), `batchSize` and
  `maxBatchSize` (queue triggers), and `maxPollingInterval` (timer
  triggers) MUST be tuned per vendor to respect upstream rate limits
  and avoid self-inflicted throttling. Default values MUST NOT be used
  without explicit justification in the PR description.
- Every PR MUST demonstrate that the 8 Core Principles of this file and
  the platform constitution are upheld; the plan's Constitution Check
  gate enforces both.

### Local Emulation Contract

All local development MUST emulate Azure cloud services using Azurite
so that no real Azure resources are required to run or test the service
locally. The contract is:

| Production service      | Local emulator                            | SDK used               |
| ----------------------- | ----------------------------------------- | ---------------------- |
| ADLS Gen2 (bronze)      | Azurite Blob (port 10000)                 | `azure-storage-blob`   |
| Service Bus (queue)     | Azure Service Bus emulator (Docker)       | `azure-servicebus`     |
| Azure Table Storage     | Azurite Table (port 10002)                | `azure-data-tables`    |

> **Note**: Azure Service Bus Basic tier is in use — topics and subscriptions
> are not available. All inter-service communication uses queues. Azurite Queue
> (`azure-storage-queue`) is **not** a substitute for Service Bus; the official
> Microsoft Service Bus emulator MUST be used for local development. A
> `docker-compose.yml` at the service root MUST define the Service Bus emulator
> container alongside Azurite so that `docker compose up` provides a complete
> local dev environment with no cloud dependency.

- Code MUST use the same Azure SDK interfaces for both environments.
  Environment selection MUST be controlled by a single environment
  variable (`STORAGE_EMULATOR=true` or presence of a connection string
  pointing to Azurite).
- Azurite endpoints MUST be set via the well-known
  `AzureWebJobsStorage` connection string (Azurite devstoreaccount1).
- Blob container names, queue names, and table names MUST be identical
  in both environments. The only difference is the storage endpoint
  and credential resolver.
- Integration tests MUST run against the Azurite emulator (no real
  Azure resources) and MUST be deterministic and repeatable without
  network access.

## Governance

This constitution is subordinate to the platform constitution and the
workspace ADRs (see Precedence). Within those bounds it governs this
repository. Amendments require:

1. A written proposal documenting the change and its rationale.
2. Review and approval by the repository owner. MAJOR amendments
   (principle removal or redefinition) MUST additionally be approved by
   at least one other maintainer or technical lead.
3. A migration plan if the amendment affects existing Functions or
   emitted event schemas.
4. Version bump following semantic versioning (MAJOR for principle
   removal/redefinition, MINOR for new principles or material
   expansion, PATCH for clarifications).

All pull requests and code reviews MUST verify compliance with these
principles. Violations MUST be resolved before merge.

**Version**: 2.0.0 (DRAFT) | **Ratified**: 2026-02-19 | **Last Amended**: 2026-12-12
