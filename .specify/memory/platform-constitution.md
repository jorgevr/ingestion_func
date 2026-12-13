# anomalia-platform — Platform constitution

> **Status:** v1.0.0 DRAFT. Binding on every service, spec, plan and agent task once ratified.
> **Authoritative copy:** this file (`docs/platform-constitution.md`). Each service carries a
> byte-identical copy at `.specify/memory/platform-constitution.md` (vendored like contracts,
> ADR 0004). Service constitutions are subordinate to it.
> **Not a spec.** Milestone briefs live in `docs/` and become specs inside each service's `specs/`.
> Contracts are owned by root `contracts/`, `docs/contracts.md` and the ADRs in `docs/adr/`.
> If this file and an ADR disagree, **the ADR wins** and this file must be amended.

---

## 1. Vision (short)

An anomaly detection and operational-intelligence platform for renewable energy and IoT assets.
It evolves in stages: first a **reliable, replayable data platform with measurable quality and gap
detection**, then statistical/ML anomaly detection, then AI-assisted explanation and controlled
remediation. Each stage must be verifiably solid before the next one is started.

## 2. Logical layers

The five layers are **responsibilities, not deployments**. Today they map to two services.

| Layer | Responsibility | Implemented by | Status |
| :--- | :--- | :--- | :--- |
| 1 — Ingestion | Fetch source data, persist the exact copy to `bronze`, write `metadata.json`, publish the dataset-available event | `ingestion-func` (Python 3.11, Azure Functions v4) | In use |
| 2 — Processing | Bronze → silver: map, parse, normalise, validate, deduplicate, quarantine rejects, assess quality, detect gaps, publish the dataset-validated event | `processing-func` (.NET 10 isolated worker) | **Current milestone** |
| 3 — Analytics | Anomaly detection, gap classification, features, predictive maintenance | not started | Backlog |
| 4 — Context & reasoning | RAG over manuals, Digital Passport, incidents | not started | Backlog |
| 5 — Decision & orchestration | Apply policy to Layer 3/4 outputs; recovery, alerts, maintenance actions | not started | Backlog |

## 3. Storage layers (ADR 0001)

| Container | Meaning | Format | Written by |
| :--- | :--- | :--- | :--- |
| `bronze` | Exact source copy, immutable, append-only versions | Source format (CSV) + `metadata.json` | `ingestion-func` |
| `silver` | Validated, canonical, typed telemetry, **partitioned by data date** | Parquet | `processing-func` |
| `quarantine` | Rejected rows (normal case) or whole unparseable files, each with a reason code | Rejected rows + `reason.json` | `processing-func`, `ingestion-func` |
| `gold` | Analytics, decisions and operational outputs | TBD | Layer 3+ (not yet) |

Silver has three **logical** subdivisions: *Core* (canonical telemetry), *Quality* (completeness,
freshness, gaps, validation results) and *Features* (Layer 3, not yet). Physical layout of Quality is
defined in the Layer 2 spec.

## 4. Architectural principles

1. **Ingestion stays lightweight.** Fetch, persist the exact copy, capture descriptive metadata
   (source, identity, timestamp, size, checksum, trigger), publish. No parsing, no quality analysis.
2. **Bronze is immutable.** Never overwrite or lose source data. Every ingestion and re-drive is a new,
   traceable version.
3. **Silver is the operational truth.** Everything downstream consumes silver, never bronze directly.
4. **The broker DLQ is for messages; quarantine is for data** (ADR 0001). Unprocessable messages
   (invalid envelope, unknown type, unreadable source) go to the DLQ of the queue that delivered them.
   Readable-but-invalid data is quarantined and the message is completed.
5. **No silent drops.** For every processed file: `silver rows + quarantine rows = bronze source rows`.
6. **Deterministic facts before probabilistic interpretation.** Validation, quality scoring and gap
   detection are deterministic and must work with every ML/AI service down. ML may only *classify or
   interpret* facts that deterministic code has already established.
7. **Event-driven, no synchronous cross-service calls.** Processing never calls an external API to
   recover data; recovery is requested by event and executed by ingestion.
8. **Idempotent everywhere.** Redelivery of the same event must yield the same outputs and no
   duplicates. Partitioning by data date (not processing date) is part of this guarantee.
9. **Contracts are explicit and versioned.** Event types carry their version (ADR 0002), envelopes are
   CloudEvents, schemas live in the shared contract registry (ADR 0004). Changes go through the
   Contract Owner role (`agent-fleet.md` §3.4).
10. **Traceable end to end.** `correlation_id` and a real `traceparent` on every event and every
    quarantine record (ADR 0003). OpenTelemetry → Application Insights.
11. **Explainable and auditable decisions** (Layer 3+). Persist model/rule version, confidence, input
    references and specification versions with every result.
12. **Managed Identity** for Azure authentication; no secrets in code or config.
13. **Local parity.** Everything runs locally with Docker + Azurite + Service Bus emulator using the
    Blob API (ADR 0005).

## 5. Source classification (new)

Not every source can be "recovered". Each source is registered with a class that governs what a gap
*means* and whether re-ingestion is ever attempted.

| Class | Meaning | Gap interpretation | Re-ingestion on gap |
| :--- | :--- | :--- | :--- |
| `historical-static` | Fixed historical archive; re-fetching returns the same bytes | Gap is a **property of the source** (`source_intrinsic`) | **Never** — record it, don't chase it |
| `live-recoverable` | Live API where late or missing windows can be requested again | Gap may be transient (delay, API failure) | Candidate for recovery (Layer 5 policy) |

| Source | Class | Note |
| :--- | :--- | :--- |
| NREL PVDAQ (OEDI) | `historical-static` | Decided: historical only, no daily ingestion |
| PVOutput | `live-recoverable` | *Assumed* — confirm when onboarded |
| Weather / grid APIs | `live-recoverable` | *Assumed* — confirm when onboarded |

Re-driving a `historical-static` file (e.g. after a mapping is published, ADR 0006) is still allowed:
that is **reprocessing**, not gap recovery.

## 6. Technology stack

| Component | Technology | Status |
| :--- | :--- | :--- |
| Ingestion | Python 3.11, Azure Functions v4 | In use |
| Processing | .NET 10 isolated worker, Azure Functions | In use |
| Messaging | Azure Service Bus, **Basic tier — queues only** | In use |
| Storage | Blob API / ADLS Gen2; Azurite locally (ADR 0005) | In use |
| Observability | OpenTelemetry, Application Insights | Partial (see ADR 0003) |
| Metadata / control plane | **Undecided** — see Layer 2 spec §8 | Open decision |
| Analytics | Spark / Python; Microsoft Fabric as a possible future platform | Planned |
| ML inference | ONNX Runtime / Azure ML | Planned |
| RAG / LLM | Azure AI Search or pgvector; Semantic Kernel | Planned |
| Orchestration | Durable Functions | Planned |

Topics/subscriptions and Event Grid are **not** available on the current Service Bus tier. Any design
that needs fan-out must either upgrade the tier (decision) or use additional queues.

## 7. Development approach

Spec-Driven Development with GitHub Spec Kit, executed by the agent fleet
(`AGENTS.md`, `docs/agent-fleet.md`, `docs/fleet.md`).

- **Specs live in each service's own `specs/`, never at the workspace root** (AGENTS.md §3).
  Briefs in `docs/` (e.g. `layer2-processing-spec.md`) are inputs to `/speckit.specify`, not specs.
- **Cross-service work is sequenced through contracts.** First a Contract Owner task changes root
  `contracts/` and `docs/contracts.md`. Then producer and consumer work runs in parallel in their
  own submodules, each validating against `contracts/examples/`, never against the other
  service's code.
- **This constitution is vendored** byte-identical into each service as
  `.specify/memory/platform-constitution.md` and checked for drift like contracts.
- Work only within the current milestone (§8). The backlog file is out of scope unless a task
  explicitly pulls it in.
- Never implement a "target" from `docs/contracts.md` that has no task in
  `docs/contract-migration.md`.
- Every plan's Constitution Check covers this constitution **and** the service constitution.
- Operational rules (git, definition of done, failure classification) live in `AGENTS.md` and are
  not duplicated here.

## 8. Roadmap

1. **Foundation — local data platform.** Docker, Azurite, Service Bus emulator, both services. *Done
   (drift items tracked in `contract-migration.md` R0).*
2. **Layer 2 — processing.** Contract migration (ADRs 0001–0005), row-level quarantine, silver by data
   date, quality assessment, deterministic gap detection. **← current milestone**
3. **Anomaly detection models (Layer 3).** Statistical baselines first (z-score, rolling percentiles),
   then Isolation Forest / autoencoders, consuming silver + quality.
4. **Recovery loop for `live-recoverable` sources.** Recovery request contract, Layer 5 policy,
   re-ingestion, reassessment. Only meaningful once a live source exists.
5. **Technical-document knowledge pipeline** (manuals → validated specification catalog).
6. **AI reasoning and RAG** (Layer 4).
7. **Predictive maintenance and decision automation.**

Order rationale: anomaly detection is the product's core value and depends only on silver. The
document pipeline is a large, separate capability that improves Layer 3 but does not block it.

## 9. Decisions log

| Date | Decision | Where |
| :--- | :--- | :--- |
| 2026-09-24 | `bronze` = exact copy, `silver` = validated, `quarantine` = rejects; DLQ for messages only; `pvdaq-dead-letter` retired | ADR 0001 |
| 2026-09 | Event types versioned in the type string; CloudEvents envelope | ADR 0002 |
| 2026-09 | Correlation and trace propagation | ADR 0003 |
| 2026-09 | Shared contract registry location | ADR 0004 |
| 2026-10 | Blob API everywhere, local parity | ADR 0005 |
| 2026-09-24 | Per-device schema mapping by fingerprint — **deferred** | ADR 0006 |
| 2026-10 | PVDAQ is historical only; no daily ingestion; legacy record-level `pvdaq_ingestion` pipeline retired | this file |
| 2026-12-12 | Source classes `historical-static` / `live-recoverable` introduced | this file §5 |
| 2026-12-12 | Roadmap: anomaly models before the document pipeline | this file §8 |
| 2026-12-12 | Overview document split into constitution / Layer 2 brief / backlog | — |
| 2026-12-12 | Specs stay per service (reaffirmed); this constitution is vendored into each service and service constitutions are subordinate | this file §7, §11 |

## 10. Document map

| File | Purpose |
| :--- | :--- |
| `platform-constitution.md` | This file — platform constitution (authoritative copy) |
| `constitution-drafts/` | Draft service constitutions v2.0.0, pending review |
| `layer2-processing-spec.md` | Current milestone brief (input to `/speckit.specify` in processing-func) |
| `backlog-ai-reasoning-and-documents.md` | Parked capabilities (Layers 3–5, recovery loop, manuals/RAG) |
| `contracts.md` | Authoritative contract registry (current vs target) |
| `contract-migration.md` | Migration tasks from current to target contracts |
| `adr/` | Architecture decisions |
| `agent-fleet.md`, `fleet.md` | Agent roles, gates and orchestration |

## 11. Governance

- **Precedence:** ADRs → this constitution → service constitutions → specs and plans → tasks.
  A lower-level rule that contradicts a higher one is a defect: raise it, do not follow it.
- **Amendments:** a PR to this file with a version bump (MAJOR: a principle removed or
  redefined; MINOR: a principle added or materially expanded; PATCH: wording), an entry in §9,
  and re-vendoring into both services in the same change set (submodule commits first, then the
  workspace pointer, AGENTS.md §5).
- **Owner:** the repository owner. Changes touching contracts also need the Contract Owner.

**Version**: 1.0.0 (DRAFT) | **Ratified**: on merge | **Last Amended**: 2026-12-12
