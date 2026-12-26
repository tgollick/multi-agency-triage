# Multi-Agency Triage & Entity Resolution Platform

A local end-to-end data platform and operational workbench for Multi-Agency Safeguarding Hub (MASH) triage. It takes raw, messy feeds from three agencies (**Police CAD**, **NHS 111**, and **Local Authority Safeguarding**), cleans and resolves them into single person profiles with PySpark, scores risk, enforces role-based field redaction at the API layer, and gives coordinators a React UI to triage people and approve or reject uncertain entity matches.

The whole point of building this was to go beyond a toy ETL script and actually close the loop: a human decision in the UI writes to Postgres, feeds back into the next Spark Entity Resolution run, collapses clusters, recalculates risk scores, and updates the serving layer.

---

## How It Fits Together

```text
data/raw/day1 (CSV + JSONL)
        │
        ▼
[Bronze]  pipelines/bronze.py           Raw ingestion, corrupt-row quarantine, 3:1 circuit breaker
        │
        ▼
[Silver]  pipelines/silver.py           Cleaning, normalisation, PK dedup + revision counts, _dq_flags
        │
        ▼
[ER]      pipelines/entity_resolution.py 4-tier matching + iterative connected components + steward overrides
        │
        ▼
[Gold]    pipelines/gold.py             Survivorship rules, agency rollups, risk scoring, CBAC markings
        │
        ▼
[Serve]   pipelines/serve.py            Atomic reload into Postgres (serving.*), preserving ops.*
        │
        ▼
[API]     api/main.py (FastAPI)         Fail-closed RBAC, server-side CBAC redaction, access audit log
        │
        ▼
[UI]      ui/ (React + TS + Vite)       Master-detail triage queue, 4-role switcher, stewardship diff workbench
```

### Stack
* **Pipelines:** Python 3.12+, PySpark, PyArrow, `uv` (single shared environment at repo root)
* **Storage & Serving:** PostgreSQL (via Docker Compose), `psycopg` v3 + connection pool
* **API:** FastAPI, Pydantic v2, Uvicorn
* **Frontend:** React 19, TypeScript, Vite, Tailwind CSS v4
* **Quality:** `pytest` (46 tests across all layers), `ruff`, `oxlint`, `tsc -b`

---

## Key Features

* **Fail-safe Bronze ingestion:** Splits valid rows from corrupt ones (vendor footers, truncated CSV rows, broken JSON) into `data/bronze/_quarantine` with a circuit breaker that trips if corruption exceeds the threshold.
* **4-tier Entity Resolution with connected components:** Matches mentions across agencies using exact NHS number (Tier 1), DOB + postcode + fuzzy name/Soundex (Tier 2), DOB + phone + name (Tier 3), and exact name + DOB (Tier 4, sent to human review). Uses iterative label propagation in Spark rather than pulling the whole graph into local memory.
* **Closed-loop stewardship:** MASH Coordinators can `APPROVE` or `REJECT` Tier 4 pairs in the UI (with a mandatory rationale). Decisions persist to `ops.steward_edge_decisions` and override `merge_status` on the next `make refresh` run. Intra-cluster `NEEDS_REVIEW` edges are automatically filtered out once mentions are transitively merged.
* **Server-side CBAC redaction & audit trail:** Every API call requires `X-Actor-Id` and `X-Actor-Role`. Single-agency roles (`POLICE_DISPATCHER`, `NHS_CLINICIAN`, `LA_SOCIAL_WORKER`) receive `REDACTED: <MARKING>` placeholders for fields outside their clearance, while `MASH_COORDINATOR` sees the full cross-agency picture. Every read and decision is logged to `ops.access_audit_log`.
* **Operational React workbench:** Master–detail triage queue with clickable risk tier and risk factor filters, a pinned 3-agency person dossier showing `LOCKED · <MARKING>` badges, and a Stewardship Review tab with side-by-side field diffs.

---

## Quickstart

### Prerequisites
* Docker & Docker Compose
* Python 3.12+ and [`uv`](https://docs.astral.sh/uv/)
* Java (for local PySpark)
* Node.js 20+ and `npm`

### 1. Environment & Dependencies

```bash
cp .env.example .env
uv sync
cd ui && npm install && cd ..
```

### 2. Boot Postgres & Run the Full Pipeline

```bash
make up          # Start Postgres container
make db-init     # Apply db/schema.sql (serving.* and ops.*)
make pipeline    # Run bronze -> silver -> resolve -> gold
make serve       # Load Gold Parquet tables into Postgres serving.*
```

### 3. Start the API & Frontend

In one terminal:
```bash
make api
```

In another terminal:
```bash
make ui
```

Open `http://localhost:5173`.

---

## Demo Walkthrough

1. **Live CBAC Redaction:** Start on the **Triage Queue** as `NHS Clinician`. Click any multi-agency person and check the Police CAD and LA Safeguarding cards—restricted fields show `LOCKED · <MARKING>`. Switch the header dropdown to `MASH Coordinator` and watch the dossier refetch and unlock those fields live.
2. **Fail-Closed RBAC:** Switch back to `NHS Clinician` (or `Police Dispatch`) and click the **Stewardship Review** tab. FastAPI returns a real `HTTP 403` and the UI shows the access-restricted state rather than just hiding the tab on the client.
3. **Closed-Loop Entity Resolution (Sophie O'Connor):**
   * Switch to `MASH Coordinator` and open **Stewardship Review**.
   * Pick the `la_safeguarding:LA-SG-5009` ↔ `police_cad:CAD-202612-104318` pair, add a rationale, and click **Approve Merge**.
   * Run `make refresh` (`resolve` → `gold` → `serve`).
   * Watch `Steward approved edges` tick up to `1`, `Unique resolved people` drop from `170` to `169`, and Sophie O'Connor's profile jump from separate `LOW`/`MEDIUM` silos into a single `HIGH` (`45`) multi-agency profile with `has_pending_review: false`.

---

## Useful Commands

| Command | What it does |
| :--- | :--- |
| `make pipeline` | Runs `bronze`, `silver`, `resolve`, and `gold` in sequence |
| `make refresh` | Re-runs `resolve`, `gold`, and `serve` after steward decisions |
| `make test` | Runs all 46 Python tests (Bronze, Silver, ER, Gold, API) |
| `make test-pipelines` | Runs Spark pipeline tests only (no Postgres needed) |
| `make test-api` | Runs FastAPI integration tests against live Postgres |
| `make ui-check` | Runs `oxlint` + `tsc -b` + Vite production build |
| `make inspect-quarantine` | Prints quarantined Bronze rows and reasons |
| `uv run ruff check .` | Lints all Python code |