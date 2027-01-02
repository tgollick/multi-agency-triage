from datetime import UTC, date, datetime
from typing import Any

import httpx
import pytest

from api.ai import (
    AIConfig,
    AIServiceError,
    CompletionResult,
    _call_openai_compatible,
    _extract_redacted_markings,
    _ground_briefing,
    generate_steward_suggestion,
    generate_triage_briefing,
    load_ai_settings,
)
from api.models import (
    BriefingPayload,
    MentionSummary,
    PersonDetail,
    ReviewQueueItem,
)

# ---------------------------------------------------------------------------
# Factory helpers building real api.models instances
# ---------------------------------------------------------------------------


def _make_mention(
    mention_id: str,
    *,
    source_system: str = "POLICE_CAD",
    source_record_id: str | None = None,
    nhs_number: str | None = None,
    given_name: str | None = None,
    family_name: str | None = None,
    full_name_norm: str | None = None,
    dob: date | None = None,
    postcode: str | None = None,
    phone: str | None = None,
) -> MentionSummary:
    return MentionSummary(
        mention_id=mention_id,
        source_system=source_system,
        source_record_id=source_record_id or f"REC-{mention_id}",
        nhs_number=nhs_number,
        given_name=given_name,
        family_name=family_name,
        full_name_norm=full_name_norm,
        dob=dob,
        postcode=postcode,
        phone=phone,
    )


def _make_person(*, redacted: bool = False) -> PersonDetail:
    mentions = [
        _make_mention(
            "POL-1",
            source_system="POLICE_CAD",
            given_name="Jane",
            family_name="Doe",
            full_name_norm="JANE DOE",
            dob=date(1990, 5, 14),
            postcode="CT9 1AA",
            phone="07700900123",
        ),
        _make_mention(
            "NHS-1",
            source_system="NHS_111",
            nhs_number="REDACTED: NHS_CLINICAL" if redacted else "9434765919",
            given_name="Jane",
            family_name="Doe",
            full_name_norm="JANE DOE",
            dob=date(1990, 5, 14),
            postcode="CT9 1AA",
        ),
    ]
    if redacted:
        mentions.append(
            _make_mention(
                "LA-1",
                source_system="LA_SAFEGUARDING",
                given_name="Jane",
                family_name="Doe",
                full_name_norm="JANE DOE",
                dob=date(1990, 5, 14),
                postcode="CT9 1AA",
            )
        )

    return PersonDetail(
        person_id="PER-001",
        nhs_number="REDACTED: NHS_CLINICAL" if redacted else "9434765919",
        dob=date(1990, 5, 14),
        given_name="Jane",
        family_name="Doe",
        full_name_norm="JANE DOE",
        postcode="CT9 1AA",
        phone="07700900123",
        mention_count=len(mentions),
        agencies_involved=["POLICE_CAD", "NHS_111", "LA_SAFEGUARDING"]
        if redacted
        else ["POLICE_CAD", "NHS_111"],
        agency_count=3 if redacted else 2,
        last_seen_at=datetime(2026, 12, 15, 10, 30, tzinfo=UTC),
        max_match_confidence=0.95,
        has_pending_review=redacted,
        cad_incident_count=2,
        open_cad_count=1,
        immediate_cad_count=1,
        has_officer_safety_warning=True,
        latest_cad_priority="IMMEDIATE",
        latest_cad_status="OPEN",
        latest_cad_category="CONCERN_FOR_WELFARE",
        latest_cad_notes="Caller mentioned REDACTED: something in conversation",
        nhs_encounter_count=1,
        highest_acuity_band="URGENT",
        has_active_care_plan=True,
        latest_response_guidance="REDACTED: NHS_CLINICAL"
        if redacted
        else "Contact crisis team before entry.",
        crisis_team_phone="REDACTED: NHS_CLINICAL" if redacted else "0800123456",
        latest_diagnosis_summary="REDACTED: NHS_CLINICAL"
        if redacted
        else "Acute anxiety episode",
        current_medications="REDACTED: NHS_CLINICAL" if redacted else "Sertraline 50mg",
        nhs_markings=["NHS_CLINICAL"],
        la_case_count=1 if redacted else 0,
        has_active_safeguarding=redacted,
        highest_alert_level="HIGH" if redacted else None,
        risk_categories=["SELF_NEGLECT"] if redacted else [],
        is_la_restricted=redacted,
        lead_social_worker="REDACTED: LA_RESTRICTED" if redacted else None,
        latest_la_case_notes="REDACTED: LA_RESTRICTED" if redacted else None,
        risk_score=75,
        risk_factors=["OFFICER_SAFETY_WARNING", "OPEN_IMMEDIATE_CAD"],
        required_markings=["NHS_CLINICAL", "LA_RESTRICTED"]
        if redacted
        else ["NHS_CLINICAL"],
        risk_tier="HIGH",
        mentions=mentions,
    )


def _make_review_item(
    mention_a: MentionSummary,
    mention_b: MentionSummary,
    *,
    match_rule: str = "FUZZY_NAME_POSTCODE",
    confidence_score: float = 0.82,
) -> ReviewQueueItem:
    return ReviewQueueItem(
        mention_id_a=mention_a.mention_id,
        mention_id_b=mention_b.mention_id,
        match_rule=match_rule,
        confidence_score=confidence_score,
        matched_rules=[match_rule],
        merge_status="NEEDS_REVIEW",
        mention_a=mention_a,
        mention_b=mention_b,
    )


@pytest.fixture
def clear_ai_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in (
        "AI_PROVIDER",
        "AI_BASE_URL",
        "AI_MODEL",
        "AI_API_KEY",
        "AI_TIMEOUT_SECONDS",
    ):
        monkeypatch.delenv(var, raising=False)


# ---------------------------------------------------------------------------
# 1. Config Loading
# ---------------------------------------------------------------------------


def test_load_ai_settings_defaults_to_mock(clear_ai_env: None) -> None:
    cfg = load_ai_settings()
    assert cfg.ai_provider == "mock"
    assert cfg.ai_base_url is None
    assert cfg.ai_model is None
    assert cfg.ai_api_key is None
    assert cfg.ai_timeout_seconds == 30.0


def test_load_ai_settings_normalises_env_values(
    clear_ai_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("AI_PROVIDER", "  OPENAI_COMPATIBLE  ")
    monkeypatch.setenv("AI_BASE_URL", " https://example.test/v1/// ")
    monkeypatch.setenv("AI_MODEL", "  gemini-4-hydrogen ")
    monkeypatch.setenv("AI_API_KEY", "  secret-key  ")
    monkeypatch.setenv("AI_TIMEOUT_SECONDS", " 45.5 ")

    cfg = load_ai_settings()
    assert cfg.ai_provider == "openai_compatible"
    assert cfg.ai_base_url == "https://example.test/v1"
    assert cfg.ai_model == "gemini-4-hydrogen"
    assert cfg.ai_api_key == "secret-key"
    assert cfg.ai_timeout_seconds == 45.5


def test_load_ai_settings_blank_env_falls_back_to_defaults(
    clear_ai_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("AI_PROVIDER", "   ")
    monkeypatch.setenv("AI_TIMEOUT_SECONDS", "   ")

    cfg = load_ai_settings()
    assert cfg.ai_provider == "mock"
    assert cfg.ai_timeout_seconds == 30.0


def test_load_ai_settings_overrides_beat_env(
    clear_ai_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("AI_PROVIDER", "mock")
    cfg = load_ai_settings(
        ai_provider="openai_compatible",
        ai_base_url="https://override.test/openai/",
        ai_model="test-model",
        ai_api_key="test-key",
        ai_timeout_seconds=12.0,
    )
    assert cfg.ai_provider == "openai_compatible"
    assert cfg.ai_base_url == "https://override.test/openai"
    assert cfg.ai_timeout_seconds == 12.0


@pytest.mark.parametrize(
    "missing_field",
    ["AI_BASE_URL", "AI_MODEL", "AI_API_KEY"],
)
def test_load_ai_settings_requires_credentials_for_openai_compatible(
    clear_ai_env: None,
    monkeypatch: pytest.MonkeyPatch,
    missing_field: str,
) -> None:
    monkeypatch.setenv("AI_PROVIDER", "openai_compatible")
    monkeypatch.setenv("AI_BASE_URL", "https://example.test/v1")
    monkeypatch.setenv("AI_MODEL", "gemini-4-hydrogen")
    monkeypatch.setenv("AI_API_KEY", "secret")
    monkeypatch.setenv(missing_field, "   ")

    with pytest.raises(AIServiceError):
        load_ai_settings()


def test_load_ai_settings_rejects_invalid_provider(clear_ai_env: None) -> None:
    with pytest.raises(AIServiceError):
        load_ai_settings(ai_provider="anthropic_native")


@pytest.mark.parametrize("bad_timeout", ["abc", "0", "-5"])
def test_load_ai_settings_rejects_invalid_env_timeout(
    clear_ai_env: None, monkeypatch: pytest.MonkeyPatch, bad_timeout: str
) -> None:
    monkeypatch.setenv("AI_TIMEOUT_SECONDS", bad_timeout)
    with pytest.raises(AIServiceError):
        load_ai_settings()


def test_load_ai_settings_rejects_non_positive_override_timeout(
    clear_ai_env: None,
) -> None:
    with pytest.raises(AIServiceError):
        load_ai_settings(ai_timeout_seconds=0)


# ---------------------------------------------------------------------------
# 2. Redaction Extraction
# ---------------------------------------------------------------------------


def test_extract_redacted_markings_empty_when_unredacted() -> None:
    person = _make_person(redacted=False)
    assert _extract_redacted_markings(person) == []


def test_extract_redacted_markings_deduplicates_sorts_and_ignores_inline_spoof() -> (
    None
):
    person = _make_person(redacted=True)
    assert _extract_redacted_markings(person) == ["LA_RESTRICTED", "NHS_CLINICAL"]


# ---------------------------------------------------------------------------
# 3. Post-Generation Grounding
# ---------------------------------------------------------------------------


def test_ground_briefing_filters_hallucinated_ids_and_preserves_order() -> None:
    person = _make_person(redacted=False)
    payload = BriefingPayload(
        executive_summary="Summary",
        key_risk_drivers=["Driver 1"],
        recommended_next_steps=["Step 1"],
        cited_mention_ids=["NHS-1", "FAKE-999", "POL-1", "NHS-1"],
        redaction_notice=["Hallucinated NHS_CLINICAL notice"],
    )

    grounded = _ground_briefing(payload, person, redacted_markings=[])

    assert grounded.cited_mention_ids == ["NHS-1", "POL-1"]
    assert grounded.redaction_notice == []


def test_ground_briefing_enforces_missing_markings_without_duplicating_or_mutating() -> (
    None
):
    person = _make_person(redacted=True)
    payload = BriefingPayload(
        executive_summary="Summary",
        key_risk_drivers=["Driver 1"],
        recommended_next_steps=["Step 1"],
        cited_mention_ids=["POL-1"],
        redaction_notice=["nhs_clinical fields withheld for role POLICE_DISPATCHER."],
    )

    grounded = _ground_briefing(
        payload, person, redacted_markings=["LA_RESTRICTED", "NHS_CLINICAL"]
    )

    assert len(grounded.redaction_notice) == 2
    assert any("nhs_clinical" in n.lower() for n in grounded.redaction_notice)
    assert any("LA_RESTRICTED" in n for n in grounded.redaction_notice)
    assert len(payload.redaction_notice) == 1


# ---------------------------------------------------------------------------
# 4. OpenAI-Compatible HTTP Transport
# ---------------------------------------------------------------------------


def test_call_openai_compatible_rejects_incomplete_config() -> None:
    cfg = AIConfig(
        ai_provider="openai_compatible",
        ai_base_url=None,
        ai_model="m",
        ai_api_key="k",
    )
    with pytest.raises(AIServiceError):
        _call_openai_compatible(cfg, "sys", "usr", "schema", {})


def test_call_openai_compatible_happy_path(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    def fake_post(
        self: httpx.Client,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        json: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> httpx.Response:
        captured["url"] = url
        captured["headers"] = headers
        captured["json"] = json
        return httpx.Response(
            status_code=200,
            json={
                "model": "gemini-4-hydrogen",
                "choices": [{"message": {"content": '{"ok": true}'}}],
                "usage": {"prompt_tokens": 120, "completion_tokens": 45},
            },
        )

    monkeypatch.setattr(httpx.Client, "post", fake_post)
    cfg = AIConfig(
        ai_provider="openai_compatible",
        ai_base_url="https://api.example.test/openai/",
        ai_model="gemini-4-hydrogen",
        ai_api_key="sk-test",
    )

    result = _call_openai_compatible(
        cfg, "system text", "user text", "triage_briefing", {"type": "object"}
    )

    assert captured["url"] == "https://api.example.test/openai/chat/completions"
    assert captured["headers"] == {"Authorization": "Bearer sk-test"}
    assert captured["json"]["temperature"] == 0.0
    assert captured["json"]["response_format"]["type"] == "json_schema"
    assert result.raw_json == {"ok": True}
    assert result.model_used == "gemini-4-hydrogen"
    assert result.latency_ms >= 0
    assert result.prompt_tokens == 120
    assert result.completion_tokens == 45


def test_call_openai_compatible_non_200_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        httpx.Client,
        "post",
        lambda self, url, **kw: httpx.Response(status_code=400, text="Bad schema"),
    )
    cfg = AIConfig(
        ai_provider="openai_compatible",
        ai_base_url="https://api.example.test/v1",
        ai_model="gemini-4-hydrogen",
        ai_api_key="sk-test",
    )

    with pytest.raises(AIServiceError, match="400"):
        _call_openai_compatible(cfg, "sys", "usr", "s", {})


def test_call_openai_compatible_timeout_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    def raise_timeout(self: httpx.Client, url: str, **kw: Any) -> Any:
        raise httpx.ReadTimeout("timed out")

    monkeypatch.setattr(httpx.Client, "post", raise_timeout)
    cfg = AIConfig(
        ai_provider="openai_compatible",
        ai_base_url="https://api.example.test/v1",
        ai_model="gemini-4-hydrogen",
        ai_api_key="sk-test",
    )

    with pytest.raises(AIServiceError):
        _call_openai_compatible(cfg, "sys", "usr", "s", {})


@pytest.mark.parametrize(
    "bad_response",
    [
        httpx.Response(status_code=200, content=b"<html>not json</html>"),
        httpx.Response(status_code=200, json=["not-a-dict"]),
        httpx.Response(status_code=200, json={"choices": []}),
        httpx.Response(
            status_code=200, json={"choices": [{"message": {"content": "   "}}]}
        ),
        httpx.Response(
            status_code=200, json={"choices": [{"message": {"content": "{bad json"}}]}
        ),
        httpx.Response(
            status_code=200, json={"choices": [{"message": {"content": "[1, 2]"}}]}
        ),
    ],
)
def test_call_openai_compatible_malformed_responses_raise(
    monkeypatch: pytest.MonkeyPatch, bad_response: httpx.Response
) -> None:
    monkeypatch.setattr(httpx.Client, "post", lambda self, url, **kw: bad_response)
    cfg = AIConfig(
        ai_provider="openai_compatible",
        ai_base_url="https://api.example.test/v1",
        ai_model="gemini-4-hydrogen",
        ai_api_key="sk-test",
    )

    with pytest.raises(AIServiceError):
        _call_openai_compatible(cfg, "sys", "usr", "s", {})


# ---------------------------------------------------------------------------
# 5. Public Entry Points (Mock + OpenAI-Compatible)
# ---------------------------------------------------------------------------


def test_generate_triage_briefing_mock_mode() -> None:
    person = _make_person(redacted=True)
    result = generate_triage_briefing(
        person, actor_role="POLICE_DISPATCHER", config=AIConfig(ai_provider="mock")
    )

    assert result.person_id == "PER-001"
    assert result.actor_role == "POLICE_DISPATCHER"
    assert result.model_used == "mock-deterministic"
    assert isinstance(result.generated_at, datetime)
    assert result.cited_mention_ids == ["POL-1", "NHS-1", "LA-1"]
    assert len(result.redaction_notice) == 2
    assert any("MASH_COORDINATOR" in step for step in result.recommended_next_steps)


def test_generate_triage_briefing_openai_compatible_grounds_output(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    person = _make_person(redacted=True)

    monkeypatch.setattr(
        "api.ai._call_openai_compatible",
        lambda *args, **kwargs: CompletionResult(
            raw_json={
                "executive_summary": "High-risk individual with partial visibility.",
                "key_risk_drivers": ["OFFICER_SAFETY_WARNING"],
                "recommended_next_steps": ["Coordinate with MASH."],
                "cited_mention_ids": ["POL-1", "HALLUCINATED-ID"],
                "redaction_notice": [],
            },
            model_used="gemini-4-hydrogen",
            latency_ms=250.0,
            prompt_tokens=300,
            completion_tokens=90,
        ),
    )
    cfg = AIConfig(
        ai_provider="openai_compatible",
        ai_base_url="https://api.example.test/v1",
        ai_model="gemini-4-hydrogen",
        ai_api_key="sk-test",
    )

    result = generate_triage_briefing(
        person, actor_role="POLICE_DISPATCHER", config=cfg
    )

    assert result.model_used == "gemini-4-hydrogen"
    assert result.cited_mention_ids == ["POL-1"]
    assert len(result.redaction_notice) == 2


def test_generate_triage_briefing_wraps_schema_validation_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    person = _make_person(redacted=False)
    monkeypatch.setattr(
        "api.ai._call_openai_compatible",
        lambda *args, **kwargs: CompletionResult(
            raw_json={"executive_summary": "Missing required fields"},
            model_used="gemini-4-hydrogen",
            latency_ms=100.0,
            prompt_tokens=50,
            completion_tokens=10,
        ),
    )
    cfg = AIConfig(
        ai_provider="openai_compatible",
        ai_base_url="https://api.example.test/v1",
        ai_model="gemini-4-hydrogen",
        ai_api_key="sk-test",
    )

    with pytest.raises(AIServiceError, match="BriefingPayload"):
        generate_triage_briefing(person, actor_role="MASH_COORDINATOR", config=cfg)


def test_generate_steward_suggestion_mock_branches() -> None:
    mock_cfg = AIConfig(ai_provider="mock")

    # Conflicting NHS numbers -> REJECT (HIGH)
    reject_item = _make_review_item(
        _make_mention("M-A1", nhs_number="111 222 3333", full_name_norm="JOHN SMITH"),
        _make_mention("M-B2", nhs_number="999 888 7777", full_name_norm="JOHN SMITH"),
    )
    reject_res = generate_steward_suggestion(reject_item, config=mock_cfg)
    assert reject_res.recommended_decision == "REJECT"
    assert reject_res.confidence == "HIGH"
    assert reject_res.model_used == "mock-deterministic"

    # Matching NHS number (different whitespace) -> APPROVE (HIGH)
    approve_nhs_item = _make_review_item(
        _make_mention("M-A1", nhs_number="111 222 3333", dob=date(1990, 1, 1)),
        _make_mention("M-B2", nhs_number="1112223333", dob=date(1990, 1, 1)),
    )
    approve_nhs_res = generate_steward_suggestion(approve_nhs_item, config=mock_cfg)
    assert approve_nhs_res.recommended_decision == "APPROVE"
    assert approve_nhs_res.confidence == "HIGH"

    # Matching full_name_norm + postcode (no NHS number) -> APPROVE (MEDIUM)
    approve_multi_item = _make_review_item(
        _make_mention("M-A1", full_name_norm="JANE DOE", postcode="CT9 1AA"),
        _make_mention("M-B2", full_name_norm="jane doe", postcode="ct91aa"),
    )
    approve_multi_res = generate_steward_suggestion(approve_multi_item, config=mock_cfg)
    assert approve_multi_res.recommended_decision == "APPROVE"
    assert approve_multi_res.confidence == "MEDIUM"

    # Sparse fields -> UNCERTAIN (LOW)
    uncertain_item = _make_review_item(
        _make_mention("M-A1", full_name_norm="ALEX TAYLOR"),
        _make_mention("M-B2", postcode="CT9 1AA"),
    )
    uncertain_res = generate_steward_suggestion(uncertain_item, config=mock_cfg)
    assert uncertain_res.recommended_decision == "UNCERTAIN"
    assert uncertain_res.confidence == "LOW"


def test_generate_steward_suggestion_openai_compatible_and_validation_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    item = _make_review_item(
        _make_mention("M-A1", full_name_norm="JANE DOE"),
        _make_mention("M-B2", full_name_norm="J DOE"),
    )
    cfg = AIConfig(
        ai_provider="openai_compatible",
        ai_base_url="https://api.example.test/v1",
        ai_model="gemini-4-hydrogen",
        ai_api_key="sk-test",
    )

    monkeypatch.setattr(
        "api.ai._call_openai_compatible",
        lambda *args, **kwargs: CompletionResult(
            raw_json={
                "recommended_decision": "APPROVE",
                "confidence": "MEDIUM",
                "evidence_points": ["Name consistent with initial variant."],
                "draft_rationale": "Likely same individual; confirm DOB in source system.",
            },
            model_used="gemini-4-hydrogen",
            latency_ms=180.0,
            prompt_tokens=200,
            completion_tokens=60,
        ),
    )
    ok_res = generate_steward_suggestion(item, config=cfg)
    assert ok_res.recommended_decision == "APPROVE"
    assert ok_res.mention_id_a == "M-A1"
    assert ok_res.mention_id_b == "M-B2"
    assert ok_res.model_used == "gemini-4-hydrogen"

    monkeypatch.setattr(
        "api.ai._call_openai_compatible",
        lambda *args, **kwargs: CompletionResult(
            raw_json={
                "recommended_decision": "MAYBE",
                "confidence": "LOW",
                "evidence_points": [],
                "draft_rationale": "Not sure.",
            },
            model_used="gemini-4-hydrogen",
            latency_ms=100.0,
            prompt_tokens=100,
            completion_tokens=20,
        ),
    )
    with pytest.raises(AIServiceError, match="CopilotSuggestionPayload"):
        generate_steward_suggestion(item, config=cfg)


def test_unsupported_provider_raises_in_both_entry_points() -> None:
    bad_cfg = AIConfig(ai_provider="unknown")
    person = _make_person()
    item = _make_review_item(_make_mention("M-A1"), _make_mention("M-B2"))

    with pytest.raises(AIServiceError, match="Unsupported AI provider"):
        generate_triage_briefing(person, actor_role="MASH_COORDINATOR", config=bad_cfg)

    with pytest.raises(AIServiceError, match="Unsupported AI provider"):
        generate_steward_suggestion(item, config=bad_cfg)
