import operator
from functools import reduce
from itertools import chain

from pyspark.sql import Column
from pyspark.sql import functions as F

_UK_POSTCODE_RE = r"^[A-Z]{1,2}\d[A-Z\d]?\d[A-Z]{2}$"

# ---------------------------------------------------------------------------
# 1. Police CAD Mappings (UK NCHS / THRIVE response grading aliases)
# ---------------------------------------------------------------------------
CAD_PRIORITY_MAP: dict[str, str] = {
    # Immediate / Emergency (Grade A / Grade 1 / I)
    "IMMEDIATE": "IMMEDIATE",
    "IMM": "IMMEDIATE",
    "EMERGENCY": "IMMEDIATE",
    "GRADE 1": "IMMEDIATE",
    "GRADE_1": "IMMEDIATE",
    "GRADE A": "IMMEDIATE",
    "G1": "IMMEDIATE",
    "P1": "IMMEDIATE",
    "I": "IMMEDIATE",
    # Priority / Prompt (Grade B / Grade 2 / S / High)
    "PRIORITY": "PRIORITY",
    "HIGH": "PRIORITY",
    "URGENT": "PRIORITY",
    "SIGNIFICANT": "PRIORITY",
    "GRADE 2": "PRIORITY",
    "GRADE_2": "PRIORITY",
    "GRADE B": "PRIORITY",
    "GRADE B1": "PRIORITY",
    "G2": "PRIORITY",
    "P2": "PRIORITY",
    "S": "PRIORITY",
    # Scheduled / Standard / Medium (Grade C / Grade 3)
    "SCHEDULED": "SCHEDULED",
    "STANDARD": "SCHEDULED",
    "MEDIUM": "SCHEDULED",
    "MED": "SCHEDULED",
    "DIARY": "SCHEDULED",
    "GRADE 3": "SCHEDULED",
    "GRADE_3": "SCHEDULED",
    "GRADE C": "SCHEDULED",
    "G3": "SCHEDULED",
    "P3": "SCHEDULED",
    # Routine / Resolution without deployment (Grade 4 / Low / R)
    "ROUTINE": "ROUTINE",
    "LOW": "ROUTINE",
    "NON_URGENT": "ROUTINE",
    "NON-URGENT": "ROUTINE",
    "RESOLUTION": "ROUTINE",
    "CONTACT_RESOLUTION": "ROUTINE",
    "REFERRED": "ROUTINE",
    "GRADE 4": "ROUTINE",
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
    "DISPATCHED": "DISPATCHED",
    "DEPLOYED": "DISPATCHED",
    "EN_ROUTE": "DISPATCHED",
    "EN ROUTE": "DISPATCHED",
    "ON_SCENE": "ON_SCENE",
    "ON SCENE": "ON_SCENE",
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
    "WELFARE CONCERN": "WELFARE_CONCERN",
    "WELFARE_CHECK": "WELFARE_CONCERN",
    "CONCERN_FOR_SAFETY": "WELFARE_CONCERN",
    "CONCERN FOR SAFETY": "WELFARE_CONCERN",
    "MENTAL_HEALTH": "MENTAL_HEALTH",
    "MENTAL HEALTH": "MENTAL_HEALTH",
    "MH_CRISIS": "MENTAL_HEALTH",
    "MH CRISIS": "MENTAL_HEALTH",
    "SELF_HARM": "SELF_HARM",
    "SELF HARM": "SELF_HARM",
    "SUICIDE_THREAT": "SELF_HARM",
    "MISSING_PERSON": "MISSING_PERSON",
    "MISSING PERSON": "MISSING_PERSON",
    "MISPER": "MISSING_PERSON",
    "DOMESTIC": "DOMESTIC_INCIDENT",
    "DOMESTIC_INCIDENT": "DOMESTIC_INCIDENT",
    "DOMESTIC_ABUSE": "DOMESTIC_INCIDENT",
    "DOMESTIC ABUSE": "DOMESTIC_INCIDENT",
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
    "CATEGORY A": "RED",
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
    "CRISIS TEAM CALLBACK": "CRISIS_TEAM_CALLBACK",
    "CRISIS_TEAM_DISPATCH": "CRISIS_TEAM_DISPATCH",
    "CRISIS_HOME_VISIT": "CRISIS_TEAM_DISPATCH",
    "EMERGENCY_999": "EMERGENCY_999",
    "999_AMBULANCE": "EMERGENCY_999",
    "AMBULANCE_DISPATCH": "EMERGENCY_999",
    "POLICE_WELFARE_CHECK": "POLICE_WELFARE_CHECK",
    "POLICE_ASSISTANCE": "POLICE_WELFARE_CHECK",
    "ED_ATTENDANCE": "ED_ATTENDANCE",
    "AE_ATTENDANCE": "ED_ATTENDANCE",
    "ATTEND_ED": "ED_ATTENDANCE",
    "GP_URGENT": "GP_URGENT",
    "GP_ROUTINE": "GP_ROUTINE",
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
    "CHILD PROTECTION": "CHILD_PROTECTION",
    "CP": "CHILD_PROTECTION",
    "SECTION_47": "CHILD_PROTECTION",
    "CHILD_IN_NEED": "CHILD_IN_NEED",
    "CHILD IN NEED": "CHILD_IN_NEED",
    "CIN": "CHILD_IN_NEED",
    "SECTION_17": "CHILD_IN_NEED",
    "VULNERABLE_ADULT": "VULNERABLE_ADULT",
    "VULNERABLE ADULT": "VULNERABLE_ADULT",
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
    "EARLY HELP": "EARLY_HELP",
}

LA_RISK_CATEGORY_MAP: dict[str, str] = {
    "SELF_HARM": "SELF_HARM",
    "SELF HARM": "SELF_HARM",
    "SELF-HARM": "SELF_HARM",
    "SUICIDE": "SUICIDE_RISK",
    "SUICIDE_RISK": "SUICIDE_RISK",
    "SUICIDAL_IDEATION": "SUICIDE_RISK",
    "DOMESTIC_ABUSE": "DOMESTIC_ABUSE",
    "DOMESTIC ABUSE": "DOMESTIC_ABUSE",
    "DOMESTIC_VIOLENCE": "DOMESTIC_ABUSE",
    "DA": "DOMESTIC_ABUSE",
    "NEGLECT": "NEGLECT",
    "SELF_NEGLECT": "SELF_NEGLECT",
    "SELF NEGLECT": "SELF_NEGLECT",
    "PHYSICAL_ABUSE": "PHYSICAL_ABUSE",
    "PHYSICAL ABUSE": "PHYSICAL_ABUSE",
    "FINANCIAL_ABUSE": "FINANCIAL_ABUSE",
    "FINANCIAL ABUSE": "FINANCIAL_ABUSE",
    "EXPLOITATION": "EXPLOITATION",
    "CRIMINAL_EXPLOITATION": "EXPLOITATION",
    "COUNTY_LINES": "EXPLOITATION",
    "MODERN_SLAVERY": "EXPLOITATION",
    "SUBSTANCE_MISUSE": "SUBSTANCE_MISUSE",
    "SUBSTANCE MISUSE": "SUBSTANCE_MISUSE",
    "MENTAL_HEALTH": "MENTAL_HEALTH",
    "MENTAL HEALTH": "MENTAL_HEALTH",
}

DATE_FORMATS: tuple[str, ...] = (
    "yyyy-M-d",
    "d/M/yyyy",
    "d-M-yyyy",
    "yyyy/M/d",
    "d MMM yyyy",
    "d-MMM-yyyy",
    "d MMMM yyyy",
    "yyyyMMdd",
)


TIMESTAMP_FORMATS: tuple[str, ...] = (
    # ISO-8601 with explicit offsets or 'Z'
    "yyyy-MM-dd'T'HH:mm:ss.SSSXXX",
    "yyyy-MM-dd'T'HH:mm:ssXXX",
    "yyyy-MM-dd'T'HH:mmXXX",
    "yyyy-MM-dd'T'HH:mm:ss.SSSZ",
    "yyyy-MM-dd'T'HH:mm:ssZ",
    # ISO-8601 naive (T or space separator, with or without seconds)
    "yyyy-MM-dd'T'HH:mm:ss.SSS",
    "yyyy-MM-dd'T'HH:mm:ss",
    "yyyy-MM-dd'T'HH:mm",
    "yyyy-MM-dd HH:mm:ss.SSS",
    "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd HH:mm",
    # UK slash & hyphen formats (H matches both 09:05 and 9:05)
    "d/M/yyyy H:mm:ssXXX",
    "d/M/yyyy H:mm:ss z",
    "d/M/yyyy H:mm:ss",
    "d/M/yyyy H:mm",
    "d-M-yyyy H:mm:ss",
    "d-M-yyyy H:mm",
    "yyyy/M/d H:mm:ss",
    "yyyy/M/d H:mm",
    # Named month formats (common in legacy UK exports)
    "d MMM yyyy H:mm:ss",
    "d MMM yyyy H:mm",
    "d-MMM-yyyy H:mm:ss",
    "d-MMM-yyyy H:mm",
)


def parse_timestamp_utc(
    column: Column,
    formats: tuple[str, ...] = TIMESTAMP_FORMATS,
) -> Column:
    """Parse mixed timezone-aware and naive timestamp strings into UTC TimestampType."""
    trimmed = F.trim(column)
    return F.coalesce(
        F.try_to_timestamp(
            trimmed
        ),  # Native ISO-8601 (handles microsecond precision too)
        *[F.try_to_timestamp(trimmed, fmt) for fmt in formats],
    )


def blank_to_null(column: Column) -> Column:
    cleaned = F.trim(F.regexp_replace(column, r"\s+", " "))
    is_blank = F.upper(cleaned).isin("", "NULL", "N/A")
    return F.when(is_blank, F.lit(None)).otherwise(cleaned)


def normalise_postcode(column: Column) -> Column:
    compact = F.upper(F.regexp_replace(column, r"\s+", ""))
    formatted = F.regexp_replace(compact, r"^(.+)(.{3})$", "$1 $2")
    return F.when(compact.rlike(_UK_POSTCODE_RE), formatted).otherwise(F.lit(None))


def normalise_phone(column: Column) -> Column:
    cleaned = F.regexp_replace(column, r"[^\d+]", "")
    local_uk = F.regexp_replace(cleaned, r"^\+440?", "0")
    return F.when(local_uk.rlike(r"^0\d{9,10}$"), local_uk).otherwise(F.lit(None))


def parse_date(column: Column, formats: tuple[str, ...] = DATE_FORMATS) -> Column:
    cleaned_date = F.trim(column)
    return F.coalesce(*[F.try_to_date(cleaned_date, fmt) for fmt in formats])


def valid_nhs_digits(column: Column) -> Column:
    cleaned = F.regexp_replace(column, r"[\s-]", "")

    is_valid_shape = cleaned.rlike(r"^\d{10}$") & ~cleaned.rlike(r"^(\d)\1{9}$")
    candidate = F.when(is_valid_shape, cleaned).otherwise(F.lit(None))

    weighted_terms = [
        F.substring(candidate, pos, 1).cast("int") * (11 - pos) for pos in range(1, 10)
    ]
    weighted_sum = reduce(operator.add, weighted_terms)

    remainder = weighted_sum % 11
    raw_check = F.lit(11) - remainder

    expected_check = F.when(raw_check == 11, F.lit(0)).otherwise(raw_check)
    actual_check = F.substring(candidate, 10, 1).cast("int")

    return F.when(expected_check == actual_check, candidate).otherwise(F.lit(None))


def parse_bool(column: Column) -> Column:
    cleaned = F.upper(F.trim(column))

    return (
        F.when(cleaned.isin("Y", "YES", "TRUE", "1"), F.lit(True))
        .when(cleaned.isin("N", "NO", "FALSE", "0"), F.lit(False))
        .otherwise(F.lit(None).cast("boolean"))
    )


def parse_name_parts(column: Column) -> Column:
    cleaned = F.trim(blank_to_null(column))
    is_last_first = cleaned.contains(",")

    # LAST, First Middle Branch
    comma_parts = F.split(cleaned, ",", 2)
    comma_family = blank_to_null(F.element_at(comma_parts, 1))
    comma_rest = blank_to_null(F.element_at(comma_parts, 2))
    comma_given = F.element_at(F.split(comma_rest, " "), 1)

    # First Middle Last Branch
    space_parts = F.split(cleaned, " ")
    space_given = F.element_at(space_parts, 1)
    space_family = F.when(
        F.size(space_parts) >= 2, F.element_at(space_parts, -1)
    ).otherwise(F.lit(None))

    # Chosing value based on is_last_first condition
    given_name = F.when(is_last_first, comma_given).otherwise(space_given)
    family_name = F.when(is_last_first, comma_family).otherwise(space_family)

    # Reordering fullname if is_last_first
    reordered_fullname = F.when(
        is_last_first, F.concat_ws(" ", comma_rest, comma_family)
    ).otherwise(cleaned)

    # Checking the value is not null and norm to upper
    full_name_norm = blank_to_null(F.upper(reordered_fullname))

    return F.struct(
        given_name.alias("given_name"),
        family_name.alias("family_name"),
        full_name_norm.alias("full_name_norm"),
    )


def normalise_enums(column: Column, mapping: dict[str, str]) -> Column:
    if not mapping:
        return F.lit(None).cast("string")

    uppercase_mapping = {k.strip().upper(): v for k, v in mapping.items()}
    flat_pairs = list(
        chain.from_iterable((F.lit(k), F.lit(v)) for k, v in uppercase_mapping.items())
    )
    lookup_map = F.create_map(flat_pairs)

    normalised_key = F.upper(blank_to_null(column))
    return lookup_map[normalised_key]
