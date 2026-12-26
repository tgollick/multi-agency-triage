.PHONY: up db-init bronze silver resolve gold pipeline serve api view-triage inspect-quarantine test-pipelines test-api test refresh ui ui-check

BATCH_ID ?= 20261213
ROLE ?= MASH_COORDINATOR

ifneq (,$(wildcard .env))
export UV_ENV_FILE := .env
endif

pipeline: bronze silver resolve gold

up:
	docker compose up -d

db-init:
	docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U triage_admin -d triage_ontology < db/schema.sql

bronze:
	uv run python -m pipelines.cli bronze \
		--batch-id $(BATCH_ID) \
		--raw-dir data/raw/day1 \
		--bronze-dir data/bronze

silver:
	uv run python -m pipelines.cli silver \
		--batch-id $(BATCH_ID) \
		--bronze-dir data/bronze \
		--silver-dir data/silver

resolve:
	uv run python -m pipelines.cli resolve \
		--batch-id $(BATCH_ID) \
		--silver-dir data/silver \
		--gold-dir data/gold

gold:
	uv run python -m pipelines.cli gold \
		--batch-id $(BATCH_ID) \
		--silver-dir data/silver \
		--gold-dir data/gold

serve:
	uv run python -m pipelines.serve \
		--gold-dir data/gold

api:
	uv run uvicorn api.main:app --reload

view-triage:
	uv run python -m pipelines.cli view-triage \
		--gold-dir data/gold \
		--role $(ROLE)

inspect-quarantine:
	uv run python -c "from pipelines.spark import build_spark_session; s = build_spark_session('inspect'); s.read.parquet('data/bronze/_quarantine').select('_source_system', '_quarantine_reason', 'raw_payload').show(50, truncate=False); s.stop()"

test-pipelines:
	uv run pytest tests --ignore=tests/test_api.py -v

test-api:
	uv run pytest tests/test_api.py -v

test:
	uv run pytest tests -v

refresh: resolve gold serve

ui:
	cd ui && npm run dev

ui-check:
	cd ui && npm run lint && npm run build
