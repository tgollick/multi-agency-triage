.PHONY: up bronze silver gold pipeline view-triage resolve test-pipelines inspect-quarantine

BATCH_ID ?= 20261213
ROLE ?= MASH_COORDINATOR

pipeline: bronze silver resolve gold

up:
	docker compose up -d

bronze:
	uv run --directory pipelines python -m pipelines.cli bronze \
		--batch-id $(BATCH_ID) \
		--raw-dir ../data/raw/day1 \
		--bronze-dir ../data/bronze

silver:
	uv run --directory pipelines python -m pipelines.cli silver \
		--batch-id $(BATCH_ID) \
		--bronze-dir ../data/bronze \
		--silver-dir ../data/silver

resolve:
	uv run --directory pipelines python -m pipelines.cli resolve \
		--batch-id $(BATCH_ID) \
		--silver-dir ../data/silver \
		--gold-dir ../data/gold

gold:
	uv run --directory pipelines python -m pipelines.cli gold \
		--batch-id $(BATCH_ID) \
		--silver-dir ../data/silver \
		--gold-dir ../data/gold

view-triage:
	uv run --directory pipelines python -m pipelines.cli view-triage \
		--gold-dir ../data/gold \
		--role $(ROLE)

inspect-quarantine:
	uv run --directory pipelines python -c "from pipelines.spark import build_spark_session; s = build_spark_session('inspect'); s.read.parquet('../data/bronze/_quarantine').select('_source_system', '_quarantine_reason', 'raw_payload').show(50, truncate=False); s.stop()"

test-pipelines:
	uv run --directory pipelines pytest -v
