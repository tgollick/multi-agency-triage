# Engineering Journal — Multi-Agency Triage

---

## Day 1 (13/12/2026) — Repo Setup & Raw Data Profiling

### Plan

I have been provided with three sources of data to unify into a single representation. Today's aim is to set up the remainder of the repository and start exploring all three feeds—identifying where duplication, input errors, and entity resolution opportunities appear, as well as surfacing the data landmines I expect to work around in the coming days.

### Key Findings & Notes

- Profiled `police_cad`, `nhs_111_triage`, and `la_safeguarding` against `VENDOR_DATA_DICTIONARY.txt`.
- Documented mixed date/timestamp formats, enum casing drift, duplicate primary keys, and suspected CSV row shifts in `docs/day1_observations.md`.

### End-of-Day Check

- [x] Repo scaffolded and `uv` environment initialised for `pipelines/`
- [x] Initial profiling pass completed across all three feeds

---

## Day 2 (14/12/2026) — Cross-Agency Matching & Bronze Ingestion

### Reflection

Had a really successful day yesterday working through the three datasets—exploring and interrogating the structure of the data, null values, input errors, and row shifts where present.

### Plan

The plan for today is to dig a little deeper and manually look for matches across common values in all three tables, thinking through what entity resolution should look like and which fields would act as primary match keys.

### FDSE Brief

- The goal is to ensure that when ingesting the different data sources we spot structural issues in each row
and quarantine these rows rather than silently removing/losing the data
- Providing an audit trail on ingestion to see the outcomes of the bronze stage of the pipeline

### End-of-Day Check

- [x] Manual cross-agency match & false-merge check completed
- [x] Explicit Bronze `StructType` schemas and `_quarantine` pipeline built
