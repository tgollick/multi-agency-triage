from dataclasses import dataclass
from datetime import UTC, datetime
from functools import reduce
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, TimestampType

from pipelines.schemas import (
    CORRUPT_RECORD_COL,
    LA_SAFEGUARDING_SCHEMA,
    NHS_111_SCHEMA,
    POLICE_CAD_SCHEMA,
    QUARANTINE_SCHEMA,
    with_corrupt_record,
)


@dataclass(frozen=True)
class FeedAudit:
    source_system: str
    raw_count: int
    valid_count: int
    quarantined_count: int
    corrupt_radio: float

    @property
    def balanced(self) -> bool:
        return self.raw_count == (self.valid_count + self.quarantined_count)


def _cad_quarantine_reason() -> Column:
    return (
        F.when(F.col(CORRUPT_RECORD_COL).isNotNull(), F.lit("PARSER_CORRUPT"))
        .when(
            F.col("cad_ref").isNull()
            | F.col("call_received_at").isNull()
            | F.col("cad_status").isNull(),
            F.lit("STRUCTURAL_TRUNCATED"),
        )
        .otherwise(F.lit(None))
    )


def _nhs_quarantine_reason() -> Column:
    return (
        F.when(F.col(CORRUPT_RECORD_COL).isNotNull(), F.lit("PARSER_CORRUPT"))
        .when(
            F.col("encounter_id").isNull() | F.col("triage_timestamp").isNull(),
            F.lit("STRUCTURAL_TRUNCATED"),
        )
        .otherwise(F.lit(None))
    )


def _la_quarantine_reason() -> Column:
    is_vendor_footer = F.coalesce(F.col(CORRUPT_RECORD_COL), F.lit("")).startswith(
        "TOTAL_RECORDS="
    ) | F.coalesce(F.col("case_id"), F.lit("")).startswith("TOTAL_RECORDS=")

    return (
        F.when(is_vendor_footer, F.lit("VENDOR_FOOTER"))
        .when(F.col(CORRUPT_RECORD_COL).isNotNull(), F.lit("PARSER_CORRUPT"))
        .when(
            F.col("case_id").isNull()
            | F.col("alert_level").isNull()
            | F.col("active_flag").isNull(),
            F.lit("STRUCTURAL_TRUNCATED"),
        )
        .otherwise(F.lit(None))
    )


def split_bronze(
    raw_df: DataFrame,
    base_schema: StructType,
    reason_expr: Column,
    *,
    batch_id: str,
    source_system: str,
    ingested_at: datetime,
) -> tuple[DataFrame, DataFrame]:
    data_columns = [field.name for field in base_schema.fields]
    ingested_lit = F.lit(ingested_at).cast(TimestampType())

    tagged = raw_df.withColumn("_quarantine_reason", reason_expr)

    valid_df = (
        tagged.filter(F.col("_quarantine_reason").isNull())
        .select(*data_columns, "_source_file")
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source_system", F.lit(source_system))
        .withColumn("_ingested_at", ingested_lit)
    )

    quarantine_df = tagged.filter(F.col("_quarantine_reason").isNotNull()).select(
        F.lit(batch_id).alias("_batch_id"),
        F.lit(source_system).alias("_source_system"),
        F.col("_source_file"),
        ingested_lit.alias("_ingested_at"),
        F.col("_quarantine_reason"),
        F.coalesce(F.col(CORRUPT_RECORD_COL), F.to_json(F.struct(*data_columns))).alias(
            "raw_payload"
        ),
    )

    return valid_df, quarantine_df


def _read_raw_feed(
    spark: SparkSession,
    path: Path,
    base_schema: StructType,
    fmt: str,
) -> DataFrame:
    reader = (
        spark.read.schema(with_corrupt_record(base_schema))
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_RECORD_COL)
    )

    if fmt == "csv":
        df = reader.option("header", True).csv(str(path))
    elif fmt == "json":
        df = reader.json(str(path))
    else:
        raise ValueError(f"Unsupported raw format: {fmt}")

    return df.withColumn("_source_file", F.col("_metadata.file_path"))


def ingest_single_feed(
    spark: SparkSession,
    *,
    input_path: Path,
    output_dir: Path,
    base_schema: StructType,
    fmt: str,
    reason_expr: Column,
    batch_id: str,
    source_system: str,
    ingested_at: datetime,
    max_corrupt_ratio: float = 0.25,
) -> tuple[FeedAudit, DataFrame]:
    raw_df = _read_raw_feed(
        spark=spark, path=input_path, base_schema=base_schema, fmt=fmt
    ).cache()

    try:
        raw_count = raw_df.count()

        valid_df, quarantine_df = split_bronze(
            raw_df=raw_df,
            base_schema=base_schema,
            reason_expr=reason_expr,
            batch_id=batch_id,
            source_system=source_system,
            ingested_at=ingested_at,
        )

        quarantine_cached = quarantine_df.cache()
        valid_count = valid_df.count()
        quarantined_count = quarantine_df.count()

        if raw_count != valid_count + quarantined_count:
            raise AssertionError(
                f"Row conservation failed for {source_system}: "
                f"raw={raw_count}, valid={valid_count}, quarantined={quarantined_count}"
            )

        non_footer_corrupt = quarantine_cached.filter(
            F.col("_quarantine_reason") != "VENDOR_FOOTER"
        ).count()

        corrupt_ratio = (non_footer_corrupt / raw_count) if raw_count > 0 else 0.0

        if corrupt_ratio > max_corrupt_ratio:
            raise RuntimeError(
                f"Circuit breaker tripped for {source_system}: "
                f"{corrupt_ratio:.1%} corrupt rows exceeds {max_corrupt_ratio:.1%} threshold"
            )

        valid_df.write.mode("overwrite").parquet(str(output_dir / source_system))

        quarantine_rows = quarantine_cached.collect()
        quarantine_cached.unpersist()
    finally:
        raw_df.unpersist()

    detached_quarantine = spark.createDataFrame(
        quarantine_rows, schema=QUARANTINE_SCHEMA
    )
    audit = FeedAudit(
        source_system=source_system,
        raw_count=raw_count,
        valid_count=valid_count,
        quarantined_count=quarantined_count,
        corrupt_radio=corrupt_ratio,
    )

    return audit, detached_quarantine


def run_bronze_ingestion(
    spark: SparkSession,
    *,
    raw_dir: Path,
    bronze_dir: Path,
    batch_id: str,
    max_corrupt_ratio: float = 0.25,
) -> list[FeedAudit]:
    ingested_at = datetime.now(UTC)
    bronze_dir.mkdir(parents=True, exist_ok=True)

    feed_specs = [
        (
            "police_cad",
            raw_dir / f"police_cad_{batch_id}.csv",
            POLICE_CAD_SCHEMA,
            "csv",
            _cad_quarantine_reason(),
        ),
        (
            "nhs_111",
            raw_dir / f"nhs_111_triage_{batch_id}.jsonl",
            NHS_111_SCHEMA,
            "json",
            _nhs_quarantine_reason(),
        ),
        (
            "la_safeguarding",
            raw_dir / f"la_safeguarding_{batch_id}.csv",
            LA_SAFEGUARDING_SCHEMA,
            "csv",
            _la_quarantine_reason(),
        ),
    ]

    audits: list[FeedAudit] = []
    quarantine_dfs: list[DataFrame] = []

    for source_system, path, schema, fmt, reason_expr in feed_specs:
        if not path.exists():
            raise FileNotFoundError(f"Expected raw drop missing: {path}")

        audit, q_df = ingest_single_feed(
            spark=spark,
            input_path=path,
            output_dir=bronze_dir,
            base_schema=schema,
            fmt=fmt,
            reason_expr=reason_expr,
            batch_id=batch_id,
            source_system=source_system,
            ingested_at=ingested_at,
            max_corrupt_ratio=max_corrupt_ratio,
        )

        audits.append(audit)
        quarantine_dfs.append(q_df)

    unified_quarantine = reduce(DataFrame.unionByName, quarantine_dfs)
    unified_quarantine.write.mode("overwrite").parquet(str(bronze_dir / "_quarantine"))

    return audits
