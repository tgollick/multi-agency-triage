from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CORRUPT_RECORD_COL = "_corrupt_record"


def with_corrupt_record(schema: StructType) -> StructType:
    """
    Function to return a data sources schema with a corrupt record column attached
    without modifying or appending the column in place
    """
    return StructType(
        [
            *schema.fields,
            StructField(CORRUPT_RECORD_COL, StringType(), nullable=True),
        ]
    )


"""
Police CAD Dataframe Schema (CSV, all values as strings for Bronze to ensure we dont miss invalid formatted column types)
"""
POLICE_CAD_SCHEMA = StructType(
    [
        StructField("cad_ref", StringType(), True),
        StructField("call_recieved_at", StringType(), True),
        StructField("updated_at", StringType(), True),
        StructField("caller_type", StringType(), True),
        StructField("subject_name", StringType(), True),
        StructField("subject_dob", StringType(), True),
        StructField("nhs_number_if_known", StringType(), True),
        StructField("contact_phone", StringType(), True),
        StructField("location_text", StringType(), True),
        StructField("postcode", StringType(), True),
        StructField("cad_priority", StringType(), True),
        StructField("intel_marker", StringType(), True),
        StructField("incident_category", StringType(), True),
        StructField("cad_status", StringType(), True),
        StructField("cad_notes", StringType(), True),
    ]
)

"""
NHS Dataframe Schema (JSONL/Preserving nested structure and arrays, dates as strings for Bronze)
"""
NHS_111_SCHEMA = StructType(
    [
        StructField("encounter_id", StringType(), True),
        StructField("triage_timestamp", StringType(), True),
        StructField("ingested_at", StringType(), True),
        StructField("source_system", StringType(), True),
        StructField(
            "patient",
            StructType(
                [
                    StructField("nhs_number", StringType(), True),
                    StructField("given_name", StringType(), True),
                    StructField("middle_name", StringType(), True),
                    StructField("family_name", StringType(), True),
                    StructField("dob", StringType(), True),
                    StructField("postcode", StringType(), True),
                    StructField("phone", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "clinical_assessment",
            StructType(
                [
                    StructField("acuity_band", StringType(), True),
                    StructField("chief_complaint", StringType(), True),
                    StructField("diagnosis_summary", StringType(), True),
                    StructField("current_medications", ArrayType(StringType()), True),
                    StructField(
                        "care_plan",
                        StructType(
                            [
                                StructField(
                                    "has_active_care_plan", BooleanType(), True
                                ),
                                StructField("crisis_team_phone", StringType(), True),
                                StructField(
                                    "preferred_response_guidance", StringType(), True
                                ),
                            ]
                        ),
                        True,
                    ),
                ]
            ),
            True,
        ),
        StructField("disposition", StringType(), True),
        StructField("markings", ArrayType(StringType()), True),
    ]
)

"""
LA Safeguarding Schema (CSV, same as Police CAD all strings to not overfit the schema, silver can take care of that)
"""
LA_SAFEGUARDING_SCHEMA = StructType(
    [
        StructField("case_id", StringType(), True),
        StructField("alert_created_date", StringType(), True),
        StructField("last_reviewed_date", StringType(), True),
        StructField("full_name", StringType(), True),
        StructField("dob", StringType(), True),
        StructField("nhs_no", StringType(), True),
        StructField("home_postcode", StringType(), True),
        StructField("alert_level", StringType(), True),
        StructField("risk_category", StringType(), True),
        StructField("lead_social_worker", StringType(), True),
        StructField("restricted_flag", StringType(), True),
        StructField("active_flag", StringType(), True),
        StructField("case_notes", StringType(), True),
    ]
)

"""
Quarantine Table Contract Schema: Defined Explicitly so even a zero error run produces a valid Parquet schema
"""
QUARANTINE_SCHEMA = StructType(
    [
        StructField("_batch_id", StringType(), True),
        StructField("_source_system", StringType(), True),
        StructField("_source_file", StringType(), True),
        StructField("_ingested_at", TimestampType(), True),
        StructField("_quarantine_reason", StringType(), True),
        StructField("raw_payload", StringType(), True),
    ]
)
