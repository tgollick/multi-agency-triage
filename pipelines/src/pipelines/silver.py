from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timezone
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from pyspark.sql.window import Window

from pipelines.cleaning import (
    blank_to_null,
    normalise_enums,
    normalise_phone,
    normalise_postcode,
    parse_bool,
    parse_date,
    parse_name_parts,
    parse_timestamp_utc,
    valid_nhs_digits,
)

# ---------------------------------------------------------------------------
# 1. Police CAD Mappings (UK NCHS / THRIVE response grading aliases)
# ---------------------------------------------------------------------------
CAD_PRIORITY_MAP: dict[str, str] = {
    # Immediate / Emergency (Grade A / Grade 1 / I)
    "IMMEDIATE": "IMMEDIATE",
    "IMM": "IMMEDIATE",
    "EMERGENCY": "IMMEDIATE",
    "GRADE_1": "IMMEDIATE",
    "GRADE_A": "IMMEDIATE",
    "G1": "IMMEDIATE",
    "P1": "IMMEDIATE",
    "I": "IMMEDIATE",
    # Priority / Prompt (Grade B / Grade 2 / S / High)
    "PRIORITY": "PRIORITY",
    "HIGH": "PRIORITY",
    "URGENT": "PRIORITY",
    "SIGNIFICANT": "PRIORITY",
    "GRADE_2": "PRIORITY",
    "GRADE_B": "PRIORITY",
    "GRADE_B1": "PRIORITY",
    "G2": "PRIORITY",
    "P2": "PRIORITY",
    "S": "PRIORITY",
    # Scheduled / Standard / Medium (Grade C / Grade 3)
    "SCHEDULED": "SCHEDULED",
    "STANDARD": "SCHEDULED",
    "MEDIUM": "SCHEDULED",
    "MED": "SCHEDULED",
    "DIARY": "SCHEDULED",
    "GRADE_3": "SCHEDULED",
    "GRADE_C": "SCHEDULED",
    "G3": "SCHEDULED",
    "P3": "SCHEDULED",
    # Routine / Resolution without deployment (Grade 4 / Low / R)
    "ROUTINE": "ROUTINE",
    "LOW": "ROUTINE",
    "NON_URGENT": "ROUTINE",
    "RESOLUTION": "ROUTINE",
    "CONTACT_RESOLUTION": "ROUTINE",
    "REFERRED": "ROUTINE",
    "GRADE_4": "ROUTINE",
    "G4": "ROUTINE",
    "P4": "ROUTINE",
    "R": "ROUTINE",
}

CAD_STATUS_MAP: dict[str, str] = {
    "OPEN": "OPEN",
    "NEW": "OPEN",
    "ACTIVE": "OPEN",
    "AWAITING_DISPATCH": "OPEN",
    "TRIAGE_PENDING": "TRIAGE_PENDING",
    "HANDOFF_PENDING": "HANDOFF_PENDING",
    "DISPATCHED": "DISPATCHED",
    "DEPLOYED": "DISPATCHED",
    "EN_ROUTE": "DISPATCHED",
    "ON_SCENE": "ON_SCENE",
    "AT_SCENE": "ON_SCENE",
    "CLOSED": "CLOSED",
    "RESOLVED": "CLOSED",
    "RESULTED": "CLOSED",
    "COMPLETE": "CLOSED",
    "COMPLETED": "CLOSED",
    "CANCELLED": "CANCELLED",
    "CANCELED": "CANCELLED",
    "DUPLICATE": "DUPLICATE",
    "REFERRED": "REFERRED",
    "TRANSFERRED": "REFERRED",
}

CAD_CALLER_TYPE_MAP: dict[str, str] = {
    "SELF": "SELF",
    "SUBJECT": "SELF",
    "PATIENT": "SELF",
    "FAMILY": "FAMILY_OR_CARER",
    "RELATIVE": "FAMILY_OR_CARER",
    "CARER": "FAMILY_OR_CARER",
    "NEXT_OF_KIN": "FAMILY_OR_CARER",
    "PARTNER": "FAMILY_OR_CARER",
    "FRIEND": "FAMILY_OR_CARER",
    "BYSTANDER": "PUBLIC_BYSTANDER",
    "MEMBER_OF_PUBLIC": "PUBLIC_BYSTANDER",
    "PUBLIC": "PUBLIC_BYSTANDER",
    "NEIGHBOUR": "PUBLIC_BYSTANDER",
    "WITNESS": "PUBLIC_BYSTANDER",
    "PROFESSIONAL": "PARTNER_AGENCY",
    "PARTNER_AGENCY": "PARTNER_AGENCY",
    "GP": "PARTNER_AGENCY",
    "GP_SURGERY": "PARTNER_AGENCY",
    "NHS": "PARTNER_AGENCY",
    "NHS_111": "PARTNER_AGENCY",
    "AMBULANCE": "PARTNER_AGENCY",
    "SOCIAL_WORKER": "PARTNER_AGENCY",
    "LOCAL_AUTHORITY": "PARTNER_AGENCY",
    "ANONYMOUS": "ANONYMOUS",
    "ANON": "ANONYMOUS",
    "UNKNOWN": "UNKNOWN",
}

CAD_INCIDENT_CATEGORY_MAP: dict[str, str] = {
    "WELFARE": "WELFARE_CONCERN",
    "WELFARE_CONCERN": "WELFARE_CONCERN",
    "WELFARE_CHECK": "WELFARE_CONCERN",
    "CONCERN_FOR_SAFETY": "WELFARE_CONCERN",
    "MENTAL_HEALTH": "MENTAL_HEALTH",
    "MH_CRISIS": "MENTAL_HEALTH",
    "SELF_HARM": "SELF_HARM",
    "SUICIDE_THREAT": "SELF_HARM",
    "MISSING_PERSON": "MISSING_PERSON",
    "MISPER": "MISSING_PERSON",
    "DOMESTIC": "DOMESTIC_INCIDENT",
    "DOMESTIC_INCIDENT": "DOMESTIC_INCIDENT",
    "DOMESTIC_NON_CRIME": "DOMESTIC_INCIDENT",
    "DOMESTIC_ABUSE": "DOMESTIC_INCIDENT",
    "PUBLIC_SAFETY": "PUBLIC_SAFETY",
    "DISTURBANCE": "DISTURBANCE",
    "PUBLIC_ORDER": "DISTURBANCE",
    "ANTI_SOCIAL_BEHAVIOUR": "DISTURBANCE",
    "ASB": "DISTURBANCE",
    "SUBSTANCE_MISUSE": "SUBSTANCE_MISUSE",
    "INTOXICATED": "SUBSTANCE_MISUSE",
}

# ---------------------------------------------------------------------------
# 2. NHS 111 Mappings (Acuity bands & triage dispositions)
# ---------------------------------------------------------------------------
NHS_ACUITY_MAP: dict[str, str] = {
    "RED": "RED",
    "CRITICAL": "RED",
    "EMERGENCY": "RED",
    "CAT_A": "RED",
    "CATEGORY_A": "RED",
    "HIGH": "RED",
    "AMBER": "AMBER",
    "URGENT": "AMBER",
    "MODERATE": "AMBER",
    "MEDIUM": "AMBER",
    "CAT_B": "AMBER",
    "CAT_C": "AMBER",
    "GREEN": "GREEN",
    "ROUTINE": "GREEN",
    "LOW": "GREEN",
    "NON_URGENT": "GREEN",
    "CAT_D": "GREEN",
    "CAT_E": "GREEN",
}

NHS_DISPOSITION_MAP: dict[str, str] = {
    "CRISIS_TEAM_CALLBACK": "CRISIS_TEAM_CALLBACK",
    "CRISIS_TEAM_DISPATCH": "CRISIS_TEAM_DISPATCH",
    "CRISIS_HOME_VISIT": "CRISIS_TEAM_DISPATCH",
    "EMERGENCY_999": "EMERGENCY_999",
    "EMERGENCY_999_ADVISED": "EMERGENCY_999",
    "999_AMBULANCE": "EMERGENCY_999",
    "AMBULANCE_DISPATCH": "EMERGENCY_999",
    "AMBULANCE_DISPATCH_REQUESTED": "EMERGENCY_999",
    "POLICE_WELFARE_CHECK": "POLICE_WELFARE_CHECK",
    "POLICE_ASSISTANCE": "POLICE_WELFARE_CHECK",
    "JOINT_TRIAGE_REFERRAL": "JOINT_TRIAGE_REFERRAL",
    "ED_ATTENDANCE": "ED_ATTENDANCE",
    "AE_ATTENDANCE": "ED_ATTENDANCE",
    "ATTEND_ED": "ED_ATTENDANCE",
    "GP_URGENT": "GP_URGENT",
    "GP_ROUTINE": "GP_ROUTINE",
    "GP_NEXT_DAY": "GP_ROUTINE",
    "COMMUNITY_MH_REFERRAL": "COMMUNITY_MH_REFERRAL",
    "CMHT_REFERRAL": "COMMUNITY_MH_REFERRAL",
    "SELF_CARE_ADVICE": "SELF_CARE_ADVICE",
    "TELEPHONE_SUPPORT": "SELF_CARE_ADVICE",
    "SIGNPOSTING": "SIGNPOSTING",
    "SIGNPOST_VOLUNTARY": "SIGNPOSTING",
}

# ---------------------------------------------------------------------------
# 3. Local Authority Safeguarding Mappings (Children Act 1989 / Care Act 2014)
# ---------------------------------------------------------------------------
LA_ALERT_LEVEL_MAP: dict[str, str] = {
    "CHILD_PROTECTION": "CHILD_PROTECTION",
    "CP": "CHILD_PROTECTION",
    "SECTION_47": "CHILD_PROTECTION",
    "CHILD_IN_NEED": "CHILD_IN_NEED",
    "CIN": "CHILD_IN_NEED",
    "SECTION_17": "CHILD_IN_NEED",
    "VULNERABLE_ADULT": "VULNERABLE_ADULT",
    "STATUTORY_ADULT": "VULNERABLE_ADULT",
    "ADULT_AT_RISK": "VULNERABLE_ADULT",
    "SECTION_42": "SECTION_42_ENQUIRY",
    "SECTION_42_ENQUIRY": "SECTION_42_ENQUIRY",
    "S42": "SECTION_42_ENQUIRY",
    "MARAC": "MARAC_HIGH_RISK",
    "MARAC_HIGH_RISK": "MARAC_HIGH_RISK",
    "HIGH": "HIGH",
    "HIGH_RISK": "HIGH",
    "MEDIUM": "MEDIUM",
    "MODERATE": "MEDIUM",
    "LOW": "LOW",
    "EARLY_HELP": "EARLY_HELP",
}

LA_RISK_CATEGORY_MAP: dict[str, str] = {
    "SELF_HARM": "SELF_HARM",
    "SUICIDE": "SUICIDE_RISK",
    "SUICIDE_RISK": "SUICIDE_RISK",
    "SUICIDAL_IDEATION": "SUICIDE_RISK",
    "DOMESTIC_ABUSE": "DOMESTIC_ABUSE",
    "DOMESTIC_VIOLENCE": "DOMESTIC_ABUSE",
    "DA": "DOMESTIC_ABUSE",
    "HOUSING_CRISIS": "HOUSING_CRISIS",
    "HOMELESSNESS": "HOUSING_CRISIS",
    "NEGLECT": "NEGLECT",
    "SELF_NEGLECT": "SELF_NEGLECT",
    "PHYSICAL_ABUSE": "PHYSICAL_ABUSE",
    "FINANCIAL_ABUSE": "FINANCIAL_ABUSE",
    "EXPLOITATION": "EXPLOITATION",
    "CRIMINAL_EXPLOITATION": "EXPLOITATION",
    "COUNTY_LINES": "EXPLOITATION",
    "MODERN_SLAVERY": "EXPLOITATION",
    "SUBSTANCE_MISUSE": "SUBSTANCE_MISUSE",
    "MENTAL_HEALTH": "MENTAL_HEALTH",
}


@dataclass(frozen=True)
class SilverAudit:
    source_system: str
    bronze_count: int
    silver_count: int
    duplicated_collapsed: int
    flagged_dq_rows: int


def deduplicate_latest(
    df: DataFrame, pk_col: str, order_cols: list[Column]
) -> DataFrame:
    count_w = Window.partitionBy(pk_col)
    rank_w = Window.partitionBy(pk_col).orderBy(*order_cols)

    count = F.count("*").over(count_w)
    rank = F.row_number().over(rank_w)

    return (
        df.withColumn("source_revision_count", count)
        .withColumn("_rn", rank)
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def _dq_flag(raw_col: Column, clean_col: Column, code: str) -> Column:
    return F.when(
        blank_to_null(raw_col).isNotNull() & clean_col.isNull(),
        F.lit(code),
    )


def transform_cad_police(df: DataFrame) -> DataFrame:
    clean_recieved_at = parse_timestamp_utc(F.col("call_received_at"))
    clean_updated_at = parse_timestamp_utc(F.col("updated_at"))
    clean_subject_dob = parse_date(F.col("subject_dob"))
    clean_postcode = normalise_postcode(F.col("postcode"))
    clean_phone = normalise_phone(F.col("contact_phone"))
    clean_nhs_number = valid_nhs_digits(F.col("nhs_number_if_known"))
    clean_cad_priority = normalise_enums(F.col("cad_priority"), CAD_PRIORITY_MAP)
    clean_cad_status = normalise_enums(F.col("cad_status"), CAD_STATUS_MAP)
    clean_caller_type = normalise_enums(F.col("caller_type"), CAD_CALLER_TYPE_MAP)
    clean_incident_category = normalise_enums(
        F.col("incident_category"), CAD_INCIDENT_CATEGORY_MAP
    )
    clean_intel_marker = F.when(
        F.upper(blank_to_null(F.col("intel_marker"))) == "NONE", F.lit(None)
    ).otherwise(F.upper(blank_to_null(F.col("intel_marker"))))

    df = df.withColumn("_name", parse_name_parts(F.col("subject_name")))
    df = df.withColumns(
        {
            "call_received_at": clean_recieved_at,
            "updated_at": clean_updated_at,
            "subject_dob": clean_subject_dob,
            "postcode": clean_postcode,
            "contact_phone": clean_phone,
            "nhs_number_if_known": clean_nhs_number,
            "cad_priority": clean_cad_priority,
            "cad_status": clean_cad_status,
            "caller_type": clean_caller_type,
            "incident_category": clean_incident_category,
            "intel_marker": clean_intel_marker,
            "dq_flags": F.array_compact(
                F.array(
                    _dq_flag(
                        F.col("call_received_at"),
                        clean_recieved_at,
                        "UNPARSEABLE_CALL_RECEIVED_TS",
                    ),
                    _dq_flag(
                        F.col("updated_at"),
                        clean_updated_at,
                        "UNPARSEABLE_UPDATED_AT_TS",
                    ),
                    _dq_flag(
                        F.col("subject_dob"), clean_subject_dob, "UNPARSEABLE_DOB"
                    ),
                    _dq_flag(F.col("postcode"), clean_postcode, "INVALID_POSTCODE"),
                    _dq_flag(
                        F.col("contact_phone"), clean_phone, "INVALID_PHONE_NUMBER"
                    ),
                    _dq_flag(
                        F.col("nhs_number_if_known"),
                        clean_nhs_number,
                        "INVALID_NHS_NUMBER",
                    ),
                    _dq_flag(
                        F.col("cad_priority"),
                        clean_cad_priority,
                        "INVALID_CAD_PRIORITY",
                    ),
                    _dq_flag(
                        F.col("cad_status"), clean_cad_status, "INVALID_CAD_STATUS"
                    ),
                    _dq_flag(
                        F.col("caller_type"), clean_caller_type, "INVALID_CALLER_TYPE"
                    ),
                    _dq_flag(
                        F.col("incident_category"),
                        clean_incident_category,
                        "INVALID_INCIDENT_CATEGORY",
                    ),
                )
            ),
            "given_name": F.col("_name.given_name"),
            "family_name": F.col("_name.family_name"),
            "full_name_norm": F.col("_name.full_name_norm"),
        }
    ).drop("_name")

    return deduplicate_latest(
        df,
        "cad_ref",
        [
            F.col("updated_at").desc_nulls_last(),
            F.col("call_received_at").desc_nulls_last(),
            F.col("_ingested_at").desc_nulls_last(),
        ],
    )


"""
|-- encounter_id: string (nullable = true)
|-- triage_timestamp: string (nullable = true)
|-- ingested_at: string (nullable = true)
|-- source_system: string (nullable = true)
|-- patient: struct (nullable = true)
|    |-- nhs_number: string (nullable = true)
|    |-- given_name: string (nullable = true)
|    |-- middle_name: string (nullable = true)
|    |-- family_name: string (nullable = true)
|    |-- dob: string (nullable = true)
|    |-- postcode: string (nullable = true)
|    |-- phone: string (nullable = true)
|-- clinical_assessment: struct (nullable = true)
|    |-- acuity_band: string (nullable = true)
|    |-- chief_complaint: string (nullable = true)
|    |-- diagnosis_summary: string (nullable = true)
|    |-- current_medications: array (nullable = true)
|    |    |-- element: string (containsNull = true)
|    |-- care_plan: struct (nullable = true)
|    |    |-- has_active_care_plan: boolean (nullable = true)
|    |    |-- crisis_team_phone: string (nullable = true)
|    |    |-- preferred_response_guidance: string (nullable = true)
|-- disposition: string (nullable = true)
|-- markings: array (nullable = true)
|    |-- element: string (containsNull = true)
|-- _source_file: string (nullable = true)
|-- _batch_id: string (nullable = true)
|-- _source_system: string (nullable = true)
|-- _ingested_at: timestamp (nullable = true)
"""


def transform_nhs_111(df: DataFrame) -> DataFrame:
    clean_triage_timestamp = parse_timestamp_utc(F.col("triage_timestamp"))
    clean_ingested_at = parse_timestamp_utc(F.col("ingested_at"))
    clean_nhs_number = valid_nhs_digits(F.col("patient.nhs_number"))
    clean_given_name = blank_to_null(F.col("patient.given_name"))
    clean_middle_name = blank_to_null(F.col("patient.middle_name"))
    clean_family_name = blank_to_null(F.col("patient.family_name"))
    full_name_norm = blank_to_null(
        F.upper(
            F.concat_ws(
                " ",
                clean_given_name,
                clean_middle_name,
                clean_family_name,
            )
        )
    )
    clean_dob = parse_date(F.col("patient.dob"))
    clean_postcode = normalise_postcode(F.col("patient.postcode"))
    clean_phone = normalise_phone(F.col("patient.phone"))
    clean_acuity_band = normalise_enums(
        F.col("clinical_assessment.acuity_band"), NHS_ACUITY_MAP
    )
    clean_crisis_team_phone = normalise_phone(
        F.col("clinical_assessment.care_plan.crisis_team_phone")
    )
    clean_disposition = normalise_enums(F.col("disposition"), NHS_DISPOSITION_MAP)

    dq_flags = F.array_compact(
        F.array(
            _dq_flag(
                F.col("triage_timestamp"),
                clean_triage_timestamp,
                "UNPARSEABLE_TRIAGE_TS",
            ),
            _dq_flag(
                F.col("ingested_at"),
                clean_ingested_at,
                "UNPARSEABLE_INGESTED_AT_TS",
            ),
            _dq_flag(
                F.col("patient.nhs_number"),
                clean_nhs_number,
                "INVALID_NHS_NUMBER",
            ),
            _dq_flag(F.col("patient.dob"), clean_dob, "UNPARSEABLE_DOB"),
            _dq_flag(F.col("patient.postcode"), clean_postcode, "INVALID_POSTCODE"),
            _dq_flag(F.col("patient.phone"), clean_phone, "INVALID_PHONE_NUMBER"),
            _dq_flag(
                F.col("clinical_assessment.acuity_band"),
                clean_acuity_band,
                "INVALID_ACUITY_BAND",
            ),
            _dq_flag(
                F.col("clinical_assessment.care_plan.crisis_team_phone"),
                clean_crisis_team_phone,
                "INVALID_CRISIS_TEAM_PHONE",
            ),
            _dq_flag(F.col("disposition"), clean_disposition, "INVALID_DISPOSITION"),
        )
    )

    clean_df = df.select(
        blank_to_null(F.col("encounter_id")).alias("encounter_id"),
        clean_triage_timestamp.alias("triage_timestamp"),
        clean_ingested_at.alias("ingested_at"),
        F.upper(blank_to_null(F.col("source_system"))).alias("source_system"),
        clean_nhs_number.alias("nhs_number"),
        clean_given_name.alias("given_name"),
        clean_middle_name.alias("middle_name"),
        clean_family_name.alias("family_name"),
        full_name_norm.alias("full_name_norm"),
        clean_dob.alias("date_of_birth"),
        clean_postcode.alias("postcode"),
        clean_phone.alias("phone"),
        clean_acuity_band.alias("acuity_band"),
        blank_to_null(F.col("clinical_assessment.chief_complaint")).alias(
            "chief_complaint"
        ),
        blank_to_null(F.col("clinical_assessment.diagnosis_summary")).alias(
            "diagnosis_summary"
        ),
        F.array_compact(F.col("clinical_assessment.current_medications")).alias(
            "current_medications"
        ),
        F.col("clinical_assessment.care_plan.has_active_care_plan").alias(
            "has_active_care_plan"
        ),
        clean_crisis_team_phone.alias("crisis_team_phone"),
        blank_to_null(
            F.col("clinical_assessment.care_plan.preferred_response_guidance")
        ).alias("preferred_response_guidance"),
        clean_disposition.alias("disposition"),
        F.array_compact(F.col("markings")).alias("markings"),
        dq_flags.alias("dq_flags"),
        F.col("_source_file"),
        F.col("_batch_id"),
        F.col("_source_system"),
        F.col("_ingested_at"),
    )

    return deduplicate_latest(
        clean_df,
        "encounter_id",
        [
            F.col("ingested_at").desc_nulls_last(),
            F.col("triage_timestamp").desc_nulls_last(),
            F.col("_ingested_at").desc_nulls_last(),
        ],
    )


"""
|-- case_id: string (nullable = true)
|-- alert_created_date: string (nullable = true)
|-- last_reviewed_date: string (nullable = true)
|-- full_name: string (nullable = true)
|-- dob: string (nullable = true)
|-- nhs_no: string (nullable = true)
|-- home_postcode: string (nullable = true)
|-- alert_level: string (nullable = true)
|-- risk_category: string (nullable = true)
|-- lead_social_worker: string (nullable = true)
|-- restricted_flag: string (nullable = true)
|-- active_flag: string (nullable = true)
|-- case_notes: string (nullable = true)
|-- _source_file: string (nullable = true)
|-- _batch_id: string (nullable = true)
|-- _source_system: string (nullable = true)
|-- _ingested_at: timestamp (nullable = true)
"""


def transform_la_safeguarding(df: DataFrame) -> DataFrame:
    clean_case_id = blank_to_null(F.col("case_id"))
    clean_alert_created_date = parse_date(F.col("alert_created_date"))
    clean_last_reviewed_date = parse_date(F.col("last_reviewed_date"))
    clean_dob = parse_date(F.col("dob"))
    clean_nhs_number = valid_nhs_digits(F.col("nhs_no"))
    clean_postcode = normalise_postcode(F.col("home_postcode"))
    clean_alert_level = normalise_enums(F.col("alert_level"), LA_ALERT_LEVEL_MAP)
    clean_risk_category = normalise_enums(F.col("risk_category"), LA_RISK_CATEGORY_MAP)
    clean_lead_social_worker = blank_to_null(F.col("lead_social_worker"))
    clean_restricted_flag = parse_bool(F.col("restricted_flag"))
    clean_active_flag = parse_bool(F.col("active_flag"))
    clean_case_notes = blank_to_null(F.col("case_notes"))

    dq_flags = F.array_compact(
        F.array(
            _dq_flag(
                F.col("alert_created_date"),
                clean_alert_created_date,
                "UNPARSEABLE_ALERT_CREATED_DATE",
            ),
            _dq_flag(
                F.col("last_reviewed_date"),
                clean_last_reviewed_date,
                "UNPARSEABLE_LAST_REVIEWED_DATE",
            ),
            _dq_flag(F.col("dob"), clean_dob, "UNPARSEABLE_DOB"),
            _dq_flag(F.col("nhs_no"), clean_nhs_number, "INVALID_NHS_NUMBER"),
            _dq_flag(F.col("home_postcode"), clean_postcode, "INVALID_POSTCODE"),
            _dq_flag(F.col("alert_level"), clean_alert_level, "INVALID_ALERT_LEVEL"),
            _dq_flag(
                F.col("risk_category"), clean_risk_category, "INVALID_RISK_CATEGORY"
            ),
            _dq_flag(
                F.col("restricted_flag"),
                clean_restricted_flag,
                "INVALID_RESTRICTED_FLAG",
            ),
            _dq_flag(F.col("active_flag"), clean_active_flag, "INVALID_ACTIVE_FLAG"),
        )
    )

    clean_df = df.withColumn("_name", parse_name_parts(F.col("full_name"))).select(
        clean_case_id.alias("case_id"),
        clean_alert_created_date.alias("alert_created_date"),
        clean_last_reviewed_date.alias("last_reviewed_date"),
        blank_to_null(F.col("full_name")).alias("full_name"),
        F.col("_name.given_name").alias("given_name"),
        F.col("_name.family_name").alias("family_name"),
        F.col("_name.full_name_norm").alias("full_name_norm"),
        clean_dob.alias("dob"),
        clean_nhs_number.alias("nhs_number"),
        clean_postcode.alias("postcode"),
        clean_alert_level.alias("alert_level"),
        clean_risk_category.alias("risk_category"),
        clean_lead_social_worker.alias("lead_social_worker"),
        clean_restricted_flag.alias("restricted_flag"),
        clean_active_flag.alias("active_flag"),
        clean_case_notes.alias("case_notes"),
        dq_flags.alias("dq_flags"),
        F.col("_source_file"),
        F.col("_batch_id"),
        F.col("_source_system"),
        F.col("_ingested_at"),
    )

    return deduplicate_latest(
        clean_df,
        "case_id",
        [
            F.col("last_reviewed_date").desc_nulls_last(),
            F.col("alert_created_date").desc_nulls_last(),
            F.col("_ingested_at").desc_nulls_last(),
        ],
    )


SILVER_DISPATCH_TABLE: dict[str, Callable[[DataFrame], DataFrame]] = {
    "police_cad": transform_cad_police,
    "nhs_111": transform_nhs_111,
    "la_safeguarding": transform_la_safeguarding,
}


def _process_silver_feed(
    spark: SparkSession,
    bronze_dir: Path,
    silver_dir: Path,
    source_system: str,
    batch_id: str,
    processed_at: datetime,
) -> SilverAudit:
    if source_system not in SILVER_DISPATCH_TABLE:
        raise ValueError(
            f"Source system is not found in dispatch table: {source_system}"
        )

    bronze_path = bronze_dir / source_system
    if not bronze_path.exists():
        raise FileNotFoundError(f"Expected bronze file path: {bronze_path}")

    bronze_df = spark.read.parquet(str(bronze_path))
    bronze_count = bronze_df.count()

    silver_df = SILVER_DISPATCH_TABLE[source_system](bronze_df)
    silver_df = silver_df.withColumns(
        {
            "_silver_batch_id": F.lit(batch_id),
            "_silver_processed_at": F.lit(processed_at),
        }
    )

    silver_df.cache()
    try:
        silver_count = silver_df.count()
        flagged_dq_rows = silver_df.filter(F.size(F.col("dq_flags")) > 0).count()
        silver_df.write.mode("overwrite").parquet(str(silver_dir / source_system))
    finally:
        silver_df.unpersist()

    return SilverAudit(
        source_system=source_system,
        bronze_count=bronze_count,
        silver_count=silver_count,
        duplicated_collapsed=bronze_count - silver_count,
        flagged_dq_rows=flagged_dq_rows,
    )


def run_silver_layer(
    spark: SparkSession, bronze_dir: Path, silver_dir: Path, batch_id: str
) -> list[SilverAudit]:
    if not bronze_dir.exists():
        raise FileNotFoundError(f"Expect bronze directory: {bronze_dir}")

    processed_at = datetime.now(UTC)
    silver_dir.mkdir(parents=True, exist_ok=True)

    audits = []
    for source_system in ("police_cad", "nhs_111", "la_safeguarding"):
        audits.append(
            _process_silver_feed(
                spark, bronze_dir, silver_dir, source_system, batch_id, processed_at
            )
        )

    return audits
