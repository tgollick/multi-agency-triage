# Build Observations & Engineering Log

Running notes from building the multi-agency triage platform end-to-end—covering the data quirks in the day 1 drop, architecture trade-offs, and the actual bugs that bit me at each phase.

---

## Phase 1 — Bronze & Silver Ingestion

### Data Quirks Spotted in Day 1 Feeds
* **NHS 111 (`nhs_111_triage_20261213.jsonl`):** Mix of valid JSONL records and malformed/corrupt lines. Also had a type mismatch later on with `current_medications` that needed flattening cleanly for Postgres serving.
* **LA Safeguarding (`la_safeguarding_20261213.csv`):** Contains vendor footer junk and truncated rows that would silently break naive CSV loads if not quarantined.
* **Police CAD (`police_cad_20261213.csv`):** Multiple updates per `cad_ref`, so Silver has to deduplicate on primary key while tracking revision counts rather than blindly dropping history.

### Issues & Fixes
* **Quarantine vs. silent drops:** Set up Bronze to split valid and corrupt rows with strict row conservation and a circuit breaker (trips if corruption exceeds the 3:1 ratio).
* **Cleaning primitives:** Standardised names, postcodes, phones, and blank-to-null handling in `pipelines/cleaning.py` early so every downstream Silver transform and ER rule works off consistent normalised columns.
* **Auditability:** Added `_dq_flags` and `SilverAudit` summaries across all three sources so any weird row counts are obvious immediately.

---

## Phase 2 — Entity Resolution & Gold Layer

### Observations
* **Day 1 baseline numbers:** 464 total person mentions resolve down to 170 unique people (96 multi-mention clusters, 74 singletons, 89 multi-agency people) across 733 candidate edges (714 auto-merged, 19 sent to Tier 4 review).
* **Survivorship rules:** Different fields need different rules—authoritative-first (`NHS > LA > Police`) for identifiers like NHS number and DOB, but recency-first for contact details like postcode and phone.

### Issues & Fixes
* **Connected components in Spark:** Took a while to wrap my head around doing connected components cleanly in PySpark without collecting the whole graph into local driver memory. Ended up using iterative label propagation with `localCheckpoint(eager=True)` and a convergence check (`changed == 0`).
* **Shared `uv` environment:** Initially had separate environments/configs across folders (`pipelines/.python-version`, etc.). Unified everything into a single root `pyproject.toml` with `default-groups = ["pipelines", "api", "dev"]` so `uv run` stops pruning packages between commands.
* **Governance single source of truth:** Pulled `FIELD_MARKINGS`, `ROLE_MARKINGS`, and redaction helpers into `shared/governance.py` so both Gold CLI views and the FastAPI layer enforce the exact same rules.

---

## Phase 3 — Postgres Serving, Governed FastAPI & Closed-Loop ER

### Issues & Fixes
* **Closing the stewardship loop:** Writing decisions to `ops.steward_edge_decisions` hid pairs from `/review-queue`, but `entity_resolution.py` was still only clustering on `confidence_score >= min_confidence`. Wired `load_steward_decisions` + `apply_steward_decisions` into ER so `APPROVE` promotes to `STEWARD_APPROVED` and `REJECT` blocks merges with `STEWARD_REJECTED`.
* **Pyright + `psycopg` v3 `row_factory=dict_row`:** `psycopg.connect(..., row_factory=dict_row)` threw a `reportArgumentType` error because `connect` defaults to `Connection[TupleRow]`. Fixed it in `entity_resolution.py` by dropping `dict_row` (Spark `createDataFrame` takes tuples natively with an explicit `StructType`), and in `tests/test_api.py` by yielding `conn.cursor(row_factory=dict_row)` typed as `psycopg.Cursor[DictRow]`.
* **`pyarrow.StructType` auto-import trap:** LSP auto-imported `StructType` from `pyarrow` instead of `pyspark.sql.types`, which blew up at import time with `TypeError: __init__() takes exactly 0 positional arguments (1 given)`. Swapped to `pyspark.sql.types`.
* **Optional `database_url` in ER:** Passing `os.environ.get("DATABASE_URL")` directly into `run_entity_resolution` failed type-checking and coupled unit tests to Postgres. Made `database_url: str | None = None` so `make test-pipelines` runs offline while `make resolve` picks up `.env` automatically via `UV_ENV_FILE := .env`.
* **Transitive `NEEDS_REVIEW` bug (Sophie O'Connor catch):** Smoke-testing an approval on `(LA-SG-5009, CAD-202612-104318)` successfully merged her 3 mentions into `PER-d1b632bb7a87` and bumped her risk score from `LOW`/`MEDIUM` to `HIGH (45)`—but `has_pending_review` stayed `true`. Turned out `LA-SG-5009` also had a second Tier 4 edge to `CAD-202612-104390`, which was already pulled into the same cluster transitively. Fixed both `pipelines/gold.py` (`build_person_profiles`) and `api/main.py` (`get_review_queue`) to join `person_link_map` on both endpoints and ignore `NEEDS_REVIEW` edges where `person_id_a == person_id_b` (keeping the raw edge intact in case a decision is ever reversed).

---

## Phase 4 — Operational Frontend (`ui/`) & Final Cleanup

### Issues & Fixes
* **CORS preflight:** Added `CORSMiddleware` to `api/main.py` explicitly allowing `X-Actor-Id` and `X-Actor-Role` so browser `OPTIONS` preflights don't get blocked.
* **40-column table overload:** First prototype dumped every key of `TriagePerson` into one wide table, which was unreadable. Refactored into a master–detail split: compact 4-column triage queue on the left, pinned 3-agency dossier on the right with `LOCKED · <MARKING>` pills, plus clickable risk tier and risk factor filters.
* **`apiFetch` path & filter edge cases:** Fixed a double-slash fallback (`//triage`) when no query params were set and switched `if (filters.offset)` to `!== undefined` so `offset=0` isn't skipped.
* **`index.html` entry point:** Vite starter template still pointed at `/src/main.jsx` while the app used `/src/main.tsx`—fixed before running `npm run build`.
* **Makefile `.PHONY` collision:** Adding a `ui:` target without putting `ui` in `.PHONY` caused `make ui` to think the `ui/` directory was "up to date" instead of running Vite. Added `refresh`, `ui`, and `ui-check` to `.PHONY`.
* **Git leak check:** Caught `ui/ui_snapshot.txt` still tracked in Git even after adding it to `.gitignore`, plus leftover Vite starter assets and old `pipelines/.pytest_cache` / `.ruff_cache` folders. Cleaned all of them out before the final green check (`ruff` clean, 46/46 `pytest` passing, `oxlint` 0 errors, `tsc -b` + Vite build passing).