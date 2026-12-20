from collections.abc import Mapping
from typing import Any

FIELD_MARKINGS: dict[str, str] = {
    "latest_cad_notes": "POLICE_INTEL",
    "latest_diagnosis_summary": "NHS_CLINICAL",
    "current_medications": "NHS_CLINICAL",
    "lead_social_worker": "LA_RESTRICTED",
    "latest_la_case_notes": "LA_RESTRICTED",
}

ROLE_MARKINGS: dict[str, frozenset[str]] = {
    "POLICE_DISPATCHER": frozenset({"POLICE_INTEL"}),
    "NHS_CLINICIAN": frozenset({"NHS_CLINICAL"}),
    "LA_SOCIAL_WORKER": frozenset({"LA_RESTRICTED"}),
    "MASH_COORDINATOR": frozenset({"POLICE_INTEL", "NHS_CLINICAL", "LA_RESTRICTED"}),
}


def redaction_placeholder(marking: str) -> str:
    return f"REDACTED: {marking}"


def get_allowed_markings(role: str) -> frozenset[str]:
    if role not in ROLE_MARKINGS:
        raise ValueError(f"Unknown role: {role}")
    return ROLE_MARKINGS[role]


def redact_record(record: Mapping[str, Any], role: str) -> dict[str, Any]:
    allowed = get_allowed_markings(role)
    redacted = dict(record)
    for field_name, marking in FIELD_MARKINGS.items():
        if (
            field_name in redacted
            and redacted[field_name] is not None
            and marking not in allowed
        ):
            redacted[field_name] = redaction_placeholder(marking)

    return redacted
