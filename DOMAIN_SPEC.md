# Multi-Agency Crisis Triage Hub: Domain & Architecture Specification

**Operational Context:** Joint NHS & Police Crisis Triage Hub (modeled on the UK *Right Care, Right Person* framework)  
**Build Scope:** 3 Weeks (~42 Hours) — Local Foundry/AIP Primitives Emulation  
**Purpose:** Living reference document capturing the "As-Is" operational reality, target data flow, V0 Ontology contract, and anticipated stakeholder/governance pushbacks to guide Architecture Decision Records (ADRs) and V1 iterations.

---

## 1. Executive Summary & Foundry-to-Local Map

This project emulates the core data engineering, semantic modeling, security, and kinetic operational patterns of Palantir Foundry in a 100% local containerized environment. The goal is not to rebuild Foundry's infrastructure, but to practice its **primitives, constraints, and FDSE operational mindset**.

| Foundry Concept | Local Equivalent | Operational Capability Emulated |
| :--- | :--- | :--- |
| **Code Repositories / Pipeline Builder** | **PySpark** (local container) writing **Parquet** (Bronze $\rightarrow$ Silver $\rightarrow$ Gold) | Distributed transforms, explicit schemas, deduplication, entity resolution, native Catalyst expressions. |
| **Data Expectations & Health Checks** | Python assertion layer + build metadata table | Catching schema drift, null spikes, and primary-key violations before bad data reaches operators. |
| **Ontology (OSv2 / Objects & Links)** | **PostgreSQL** (`base_*` pipeline tables + `links_*` + `object_edits` overlay) | Modeling operational *nouns* and *relationships* separately from raw tables, preserving human edits across batch runs. |
| **Markings & Organizations (CBAC)** | **PostgreSQL Row-Level Security (RLS)** + FastAPI middleware | Intersectional security: operators must hold *all* markings attached to an object or property to view it. |
| **Actions & Functions on Objects** | **FastAPI** typed Action endpoints + atomic Postgres transactions + `action_audit_log` | Replacing raw CRUD `PATCH` endpoints with validated operational *verbs* (pre-conditions, side effects, immutable lineage). |
| **Workshop (Operational App)** | **Next.js / React + ShadCN UI** | High-density decision workbenches (triage queues, linked object context, action forms) rather than passive BI dashboards. |

---

## 2. The "As-Is" Operational Flow & Siloed Systems

When a distressed caller, family member, or bystander dials 999 or NHS 111 about a person in crisis, the current multi-agency workflow typically breaks down across five stages:

1. **Fragmented Intake:** Police log sparse, noisy details into a CAD system (partial name, approximate landmark, free-text notes). NHS 111 logs a completely separate encounter.
2. **Siloed Context Checks:** Dispatchers must determine whether the call is a clinical mental health crisis, a crime/public-safety threat, or a known vulnerable adult with an active care plan—without direct read access to NHS or Local Authority records.
3. **Manual Phone-Tag & Re-Keying:** Operators phone control-room liaison nurses or email MASH inboxes, losing critical minutes while manually reading and re-typing details across systems.
4. **Blind Dispatch or Premature Closure:** Without shared visibility, Police either dispatch a uniformed unit unnecessarily "just in case," or transfer the call to NHS 111 and close their CAD log without knowing whether a clinician ever accepted it.
5. **No Feedback Loop:** Repeat calls hours later from a different street are treated as brand-new, low-context incidents because prior outcomes never synced across agencies.

### Siloed Source Systems

| Agency & Source | Primary Identifier | Typical Cadence | Real-World Data Warts | Governance Constraint |
| :--- | :--- | :--- | :--- | :--- |
| **Police** (CAD + RMS) | Local Incident ID / Nominal ID (no NHS #) | Near real-time (seconds–minutes) | Phonetic spellings, missing DOBs, landmark locations ("outside Tesco"), dense free-text logs. | Sensitive intelligence markers (officer safety, active investigations) cannot be exposed wholesale to non-police staff. |
| **NHS** (111 Triage + Mental Health EPR) | 10-digit NHS Number (often absent on intake) | Mixed: real-time 111; batch care plans | Multiple local MRNs, crisis plans in free text, inconsistent timezones/legacy date formats. | Strict medical confidentiality; police need binary/operational indicators rather than raw psychiatric notes. |
| **Local Authority** (Safeguarding / Social Care) | Local Case / Household ID | Batch exports (hourly, nightly, manual CSV) | Stale addresses, household-level flags, silent vendor schema changes. | High statutory sensitivity around vulnerable adults/children; strict read/write audit trails required. |

### Five Core Domain Gaps

* **The Identity Gap:** No shared primary key across agencies; without probabilistic entity resolution, repeat cross-agency crisis calls remain invisible.
* **The Semantic Gap:** "High Risk" means different things to Police (violence/harm), NHS (acuity/self-harm), and Social Care (chronic vulnerability).
* **The Governance Gap:** Legacy all-or-nothing access controls cause agencies to withhold entire records out of fear of data breaches.
* **The Cadence & Quality Gap:** Upstream schema drift, malformed dates, and duplicate retries silently corrupt metrics or crash batch jobs.
* **The Closed-Loop Gap:** Read-only dashboards cannot enforce handoff ownership or protect human triage decisions from being overwritten by the next data refresh.

---

## 3. Target Data Flow

1. **Ingest & Quarantine (Bronze $\rightarrow$ Silver):** Enforce explicit schemas, route corrupt/unparseable rows to a visible `_corrupt_records` quarantine dataset (never fail silently or drop rows), normalize postcodes/timestamps/NHS numbers, and deduplicate retries.
2. **Resolve & Enrich (Silver $\rightarrow$ Gold):** Link fragmented agency records into canonical operational nouns (`Person`, `SourceCall`, `TriageCase`, `AgencyAlert`, `ResponseUnit`) with confidence scores and explainable composite risk indicators.
3. **Govern & Serve (Ontology + Markings):** Materialize Gold datasets into PostgreSQL with intersectional Markings enforced via Row-Level Security (RLS) and property-level redaction in the API layer.
4. **Act & Close the Loop (Kinetic Actions + Edit Overlay):** Expose validated domain verbs that write human decisions to an `object_edits` overlay + immutable `action_audit_log`, ensuring subsequent PySpark batch runs update base telemetry without clobbering operator state.

---

## 4. V0 Domain Contract & Ontology Boundaries

| Ontology Element | Type | V0 Design Rule |
| :--- | :--- | :--- |
| **`Person`** | Object | Tier 1 auto-merge (validated NHS # or exact DOB + normalized surname + fuzzy/exact first name + postcode/phone); Tier 2 surfaces non-blocking `POSSIBLE_MATCH` link for 1-click operator resolution. |
| **`SourceCall`** | Object | Immutable, pipeline-owned intake record (Police CAD, NHS 111, Safeguarding) preserving original external reference IDs and agency Markings. Drives statutory call-volume reporting. |
| **`TriageCase`** | Object | Operational workspace owned by operators via Edit-Overlay; holds composite risk, SLA timer, external ref aliases, and handoff state. Drives operational resolution metrics. |
| **`AgencyAlert`** / **`ResponseUnit`** | Objects | Linked context (safeguarding/care-plan indicators with property-level redaction) and dispatchable unit capacity. |
| **Core Kinetic Actions** | Verbs | `RequestAgencyHandoff`, `RespondToHandoff` (Accept/Decline + structured reason code), `AssignResponseUnit`, `ConfirmOrRejectPersonMatch`, `MergeOrSplitSourceCall`, `EscalateSafeguarding`. |

---

## 5. Risk Register: Stakeholder Pushbacks & Technical Catches

*Reference this section when writing ADRs, designing UI safeguards, and scoping V1 improvements.*

### A. Tiered Entity Resolution & Manual Review

* **Technical Catch 1 (Name-Only Collisions):** Matching `First Name + Last Name` (even with a middle name) without a DOB or verified identifier carries a high false-merge risk (common UK names, fathers/sons at the same address). **Mitigation:** Require DOB or validated NHS # for Tier 1 auto-merge.
* **Technical Catch 2 (Blocking Live Care):** Never quarantine a *live crisis incident* due to identity ambiguity. **Mitigation:** Quarantine only corrupt/unparseable ingestion rows; surface live calls immediately under a provisional `Person` with a non-blocking `POSSIBLE_MATCH` banner.
* **Stakeholder Pushback (Control Room Manager):** *"Who works the manual review queue at 2 AM? Dispatchers are flat out—a separate data-hygiene backlog will grow to thousands of rows and get ignored."*
* **Stakeholder Pushback (Clinical Safety Officer):** *"Auto-merging the wrong 'John Smith' and attaching another person's crisis plan or violence marker to a vulnerable teenager is a reportable clinical safety incident."*

### B. Two-Step Handoff Handshake (`HANDOFF_REQUESTED` $\rightarrow$ `ACCEPTED` / `DECLINED`)

* **Technical Catch (The Hanging Ack):** If Police request a handoff and NHS neither accepts nor declines for 20+ minutes, the incident sits in limbo. **Mitigation:** Model an explicit SLA escalation state (`HANDOFF_OVERDUE`) and codify that the sending agency retains legal duty of care until acceptance is recorded.
* **Stakeholder Pushback (NHS Trust Director / Triage Lead):** *"Tracking our 'decline rate' and response lag looks like ammunition for Police or the press to blame us when we're understaffed."* **Mitigation:** Mandate structured decline reason codes (`ACTIVE_SAFETY_THREAT` vs. `NO_CLINICAL_CAPACITY`) so NHS leadership can use the telemetry to evidence commissioning/funding needs.
* **Stakeholder Pushback (Police Dispatcher):** *"If I still own the job while waiting 25 minutes for NHS to click Accept, my clearance times tank."*

### C. Least-Privilege / Minimum Necessary Information

* **Technical Catch (Shadow Workflows):** Over-restricting fields (e.g., showing only `has_active_care_plan = true` with zero actionable guidance) forces dispatchers back onto the phone, bypassing the platform. **Mitigation:** Expose a minimal set of *operationalized, non-clinical* cross-boundary fields (`has_active_care_plan`, `crisis_team_contact_phone`, `preferred_response_guidance`) while locking diagnosis/medication behind `NHS_CLINICAL`. Consider a **Break-Glass Action** (supervisor override with mandatory justification + immediate IG alert) for imminent threat-to-life events.
* **Stakeholder Pushback (Frontline Police Sergeant):** *"A generic `SAFEGUARDING_FLAG: TRUE` tells me nothing. Is it self-harm, officer safety, or a missing juvenile? If you hide the 'why', I'm sending two double-crewed units just to be safe."*
* **Stakeholder Pushback (Information Governance Officer):** *"Even a boolean `has_mental_health_care_plan` flag is Special Category Health Data under UK GDPR. We need a documented sharing basis and read-audit logs, not just redacted free-text."*

### D. Parent `TriageCase` + Child `SourceCall` Objects

* **Technical Catch (Case-Clustering Seam):** Automated clustering will either miss related calls (e.g., a neighbour calling about an unnamed person on the same street) or falsely merge unrelated Friday-night calls. **Mitigation:** Provide corrective Actions (`LinkSourceCallToCase` and `SplitSourceCallToNewCase`).
* **Stakeholder Pushback (Call Handlers & Dispatchers):** *"Now every job has two reference numbers—our CAD log and your TriageCase ID. Don't make us translate IDs over the radio."* **Mitigation:** Treat external agency IDs as first-class searchable aliases displayed prominently in the Case header.
* **Stakeholder Pushback (Performance / BI Analysts):** *"If one `TriageCase` holds two 999 calls and one NHS 111 call, does that count as 1 incident or 3 in statutory Home Office/NHS reporting?"* **Mitigation:** Enforce explicit grain in the Ontology (`SourceCall` = statutory call volume; `TriageCase` = operational resolution metrics).

