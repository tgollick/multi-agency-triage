import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pipelines.bronze import (
    _cad_quarantine_reason,
    _la_quarantine_reason,
    _nhs_quarantine_reason,
    ingest_single_feed,
)
from pipelines.schemas import LA_SAFEGUARDING_SCHEMA, NHS_111_SCHEMA, POLICE_CAD_SCHEMA


def test_nhs_json_splits_valid_and_corrupt_with_row_conservation(
    spark: SparkSession, tmp_path: Path
) -> None:
    raw_file = tmp_path / "nhs.jsonl"
    valid_row = {
        "encounter_id": "NHS111-1",
        "triage_timestamp": "2026-12-13T10:00:00Z",
        "ingested_at": "2026-12-13T10:00:05Z",
        "source_system": "NHS_111_MH_OPTION_2",
        "patient": {
            "nhs_number": "4857773456",
            "given_name": "Jane",
            "middle_name": None,
            "family_name": "Doe",
            "dob": "1990-01-01",
            "postcode": "PO1 2AB",
            "phone": "07700900123",
        },
        "clinical_assessment": {
            "acuity_band": "RED",
            "chief_complaint": "Crisis",
            "diagnosis_summary": "Distress",
            "current_medications": ["Sertraline 50mg"],
            "care_plan": {
                "has_active_care_plan": True,
                "crisis_team_phone": "0800-011-9911",
                "preferred_response_guidance": "Calm approach",
            },
        },
        "disposition": "CRISIS_TEAM_CALLBACK",
        "markings": ["NHS_CLINICAL"],
    }
    row_1 = json.dumps(valid_row)
    row_2 = json.dumps({**valid_row, "encounter_id": "NHS111-2"})
    row_3 = json.dumps({**valid_row, "encounter_id": "NHS111-3"})
    corrupt_line = '{"encounter_id": "BROKEN_TRUNCATED'

    raw_file.write_text(
        f"{row_1}\n{row_2}\n{row_3}\n{corrupt_line}\n",
        encoding="utf-8",
    )

    out_dir = tmp_path / "bronze"
    audit, q_df = ingest_single_feed(
        spark,
        input_path=raw_file,
        output_dir=out_dir,
        base_schema=NHS_111_SCHEMA,
        fmt="json",
        reason_expr=_nhs_quarantine_reason(),
        batch_id="20261213",
        source_system="nhs_111",
        ingested_at=datetime(2026, 12, 13, 12, 0, tzinfo=UTC),
    )

    assert audit.balanced is True
    assert audit.raw_count == 4
    assert audit.valid_count == 3
    assert audit.quarantined_count == 1

    first_quarantined = q_df.first()
    assert first_quarantined is not None
    assert first_quarantined["_quarantine_reason"] == "PARSER_CORRUPT"

    written = spark.read.parquet(str(out_dir / "nhs_111"))
    assert written.count() == 3
    assert "_corrupt_record" not in written.columns


def test_la_csv_quarantines_vendor_footer_and_truncated_row(
    spark: SparkSession, tmp_path: Path
) -> None:
    raw_file = tmp_path / "la.csv"
    header = (
        "case_id,alert_created_date,last_reviewed_date,full_name,dob,nhs_no,"
        "home_postcode,alert_level,risk_category,lead_social_worker,"
        "restricted_flag,active_flag,case_notes"
    )
    valid = (
        "LA-SG-1,2026-12-01,2026-12-10,Jane Doe,1990-01-01,4857773456,"
        "PO1 2AB,VULNERABLE_ADULT,SELF_HARM,H. Patel,Y,Y,Active note"
    )
    valid_2 = valid.replace("LA-SG-1", "LA-SG-2")
    valid_3 = valid.replace("LA-SG-1", "LA-SG-3")
    valid_4 = valid.replace("LA-SG-1", "LA-SG-4")
    truncated = "LA-SG-9991,2026-11-01,2026-12-01,ONLY_FOUR_COLS"
    footer = "TOTAL_RECORDS=4,EXPORT_COMPLETE,2026-12-13"

    raw_file.write_text(
        f"{header}\n{valid}\n{valid_2}\n{valid_3}\n{valid_4}\n{truncated}\n{footer}\n",
        encoding="utf-8",
    )

    out_dir = tmp_path / "bronze"
    audit, q_df = ingest_single_feed(
        spark,
        input_path=raw_file,
        output_dir=out_dir,
        base_schema=LA_SAFEGUARDING_SCHEMA,
        fmt="csv",
        reason_expr=_la_quarantine_reason(),
        batch_id="20261213",
        source_system="la_safeguarding",
        ingested_at=datetime(2026, 12, 13, 12, 0, tzinfo=UTC),
    )

    assert audit.balanced is True
    assert audit.valid_count == 4
    assert audit.quarantined_count == 2

    reasons = {row["_quarantine_reason"] for row in q_df.collect()}
    assert "VENDOR_FOOTER" in reasons
    assert reasons & {"PARSER_CORRUPT", "STRUCTURAL_TRUNCATED"}


def test_circuit_breaker_trips_on_excessive_corruption(
    spark: SparkSession, tmp_path: Path
) -> None:
    raw_file = tmp_path / "cad_bad.csv"
    header = (
        "cad_ref,call_received_at,updated_at,caller_type,subject_name,subject_dob,"
        "nhs_number_if_known,contact_phone,location_text,postcode,cad_priority,"
        "intel_marker,incident_category,cad_status,cad_notes"
    )
    valid = (
        "CAD-1,2026-12-13T10:00:00Z,2026-12-13T10:00:00Z,SELF,Jane Doe,1990-01-01,,"
        "07700900111,1 High St,PO1 2AB,IMMEDIATE,NONE,WELFARE,OPEN,Note"
    )

    raw_file.write_text(
        f"{header}\nBROKEN_LINE_1\nBROKEN_LINE_2\n{valid}\n",
        encoding="utf-8",
    )

    with pytest.raises(RuntimeError, match="Circuit breaker tripped"):
        ingest_single_feed(
            spark,
            input_path=raw_file,
            output_dir=tmp_path / "bronze",
            base_schema=POLICE_CAD_SCHEMA,
            fmt="csv",
            reason_expr=_cad_quarantine_reason(),
            batch_id="20261213",
            source_system="police_cad",
            ingested_at=datetime(2026, 12, 13, 12, 0, tzinfo=UTC),
            max_corrupt_ratio=0.25,
        )
