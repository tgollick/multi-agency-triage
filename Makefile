.PHONY: up bronze test-pipelines inspect-quarantine

up:
	docker compose up -d

bronze:
	uv run --directory pipelines python -m pipelines.cli bronze \
		--batch-id 20261213 \
		--raw-dir ../data/raw/day1 \
		--bronze-dir ../data/bronze

inspect-quarantine:
	uv run --directory pipelines python -c "from pipelines.spark import build_spark_session; s = build_spark_session('inspect'); s.read.parquet('../data/bronze/_quarantine').select('_source_system', '_quarantine_reason', 'raw_payload').show(50, truncate=False); s.stop()"

test-pipelines:
	uv run --directory pipelines pytest -v
