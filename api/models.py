from datetime import date, datetime
from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, field_validator, model_validator
from pydantic_core.core_schema import ComputedField

DecisionType = Literal["APPROVE", "REJECT"]


class HealthResponse(BaseModel):
    status: str


class MentionSummary(BaseModel):
    mention_id: str
    source_system: str
    source_record_id: str
    nhs_number: str | None
    given_name: str | None
    family_name: str | None
    full_name_norm: str | None
    dob: date | None
    postcode: str | None
    phone: str | None


class TriagePerson(BaseModel):
    # Canonical profile fields
    person_id: str
    nhs_number: str | None
    dob: date | None
    given_name: str | None
    family_name: str | None
    full_name_norm: str | None
    postcode: str | None
    phone: str | None
    mention_count: int
    agencies_involved: list[str]
    agency_count: int
    last_seen_at: datetime | None
    max_match_confidence: float | None
    has_pending_review: bool

    # Police CAD rollup
    cad_incident_count: int
    open_cad_count: int
    immediate_cad_count: int
    has_officer_safety_warning: bool
    latest_cad_priority: str | None
    latest_cad_status: str | None
    latest_cad_category: str | None
    latest_cad_notes: str | None

    # NHS 111 rollup
    nhs_encounter_count: int
    highest_acuity_band: str | None
    has_active_care_plan: bool
    latest_response_guidance: str | None
    crisis_team_phone: str | None
    latest_diagnosis_summary: str | None
    current_medications: str | None
    nhs_markings: list[str]

    # LA Safeguarding rollup
    la_case_count: int
    has_active_safeguarding: bool
    highest_alert_level: str | None
    risk_categories: list[str]
    is_la_restricted: bool
    lead_social_worker: str | None
    latest_la_case_notes: str | None

    # Explainable risk scoring & CBAC governance
    risk_score: int
    risk_factors: list[str]
    required_markings: list[str]
    risk_tier: str


class PersonDetail(TriagePerson):
    mentions: list[MentionSummary]


class ReviewQueueItem(BaseModel):
    mention_id_a: str
    mention_id_b: str
    match_rule: str
    confidence_score: float
    matched_rules: list[str]
    merge_status: str
    mention_a: MentionSummary
    mention_b: MentionSummary


class StewardDecisionResponse(BaseModel):
    mention_id_a: str
    mention_id_b: str
    decision: DecisionType
    rationale: str
    decided_by: str
    decided_role: str
    decided_at: datetime


class StewardDecisionRequest(BaseModel):
    mention_id_a: str
    mention_id_b: str
    rationale: str
    decision: DecisionType

    @field_validator("rationale", "mention_id_a", "mention_id_b")
    @classmethod
    def not_blank(cls, value: str) -> str:
        clean = value.strip()

        if not clean:
            raise ValueError("Must not be empty or whitespace")

        return clean

    @model_validator(mode="after")
    def validate_and_canonicalise_pair(self) -> Self:
        if self.mention_id_a == self.mention_id_b:
            raise ValueError("Mention a and Mention b must be different")

        if self.mention_id_a > self.mention_id_b:
            self.mention_id_a, self.mention_id_b = self.mention_id_b, self.mention_id_a
        return self


class BriefingPayload(BaseModel):
    executive_summary: str
    key_risk_drivers: list[str]
    recommended_next_steps: list[str]
    cited_mention_ids: list[str]
    redaction_notice: list[str]

    model_config = ConfigDict(extra="forbid")


class CopilotSuggestionPayload(BaseModel):
    recommended_decision: Literal["APPROVE", "REJECT", "UNCERTAIN"]
    confidence: Literal["HIGH", "MEDIUM", "LOW"]
    evidence_points: list[str]
    draft_rationale: str

    model_config = ConfigDict(extra="forbid")


class TriageBriefResponse(BriefingPayload):
    person_id: str
    actor_role: str
    model_used: str
    generated_at: datetime


class StewardSuggestionRequest(BaseModel):
    mention_id_a: str
    mention_id_b: str

    @field_validator("mention_id_a", "mention_id_b")
    @classmethod
    def not_blank(cls, value: str) -> str:
        clean = value.strip()

        if not clean:
            raise ValueError("Must not be empty or whitespace")

        return clean

    @model_validator(mode="after")
    def validate_and_canonicalise_pair(self) -> Self:
        if self.mention_id_a == self.mention_id_b:
            raise ValueError("Mention a and Mention b must be different")

        if self.mention_id_a > self.mention_id_b:
            self.mention_id_a, self.mention_id_b = self.mention_id_b, self.mention_id_a
        return self


class StewardSuggestionResponse(CopilotSuggestionPayload):
    mention_id_a: str
    mention_id_b: str
    model_used: str
    generated_at: datetime
