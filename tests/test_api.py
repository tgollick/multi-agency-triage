import os
import uuid
from collections.abc import Iterator
from datetime import datetime

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.rows import DictRow, dict_row

from api.main import app


@pytest.fixture(scope="module")
def client() -> Iterator[TestClient]:
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture(scope="module")
def db_conn() -> Iterator[psycopg.Cursor[DictRow]]:
    with (
        psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn,
        conn.cursor(row_factory=dict_row) as cur,
    ):
        yield cur


def actor_headers(actor_id: str | None, role: str | None) -> dict[str, str]:
    headers: dict[str, str] = {}
    if actor_id is not None:
        headers["X-Actor-Id"] = actor_id
    if role is not None:
        headers["X-Actor-Role"] = role
    return headers


def unique_actor(prefix: str) -> str:
    return f"pytest-{prefix}-{uuid.uuid4().hex[:8]}"


# ---------------------------------------------------------------------------
# 1. Health
# ---------------------------------------------------------------------------


def test_health_returns_good(client: TestClient) -> None:
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "good"}


# ---------------------------------------------------------------------------
# 2. Auth & RBAC (Fail-Closed)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("actor_id", [None, "", "   "])
def test_triage_missing_or_blank_actor_id_returns_401(
    client: TestClient, actor_id: str | None
) -> None:
    resp = client.get("/triage", headers=actor_headers(actor_id, "MASH_COORDINATOR"))
    assert resp.status_code == 401


@pytest.mark.parametrize("role", [None, "NOT_A_REAL_ROLE"])
def test_triage_missing_or_unknown_role_returns_403(
    client: TestClient, role: str | None
) -> None:
    resp = client.get("/triage", headers=actor_headers("pytest-auth", role))
    assert resp.status_code == 403


def test_review_queue_blocks_non_coordinator_with_403(client: TestClient) -> None:
    resp = client.get(
        "/review-queue",
        headers=actor_headers("pytest-police", "POLICE_DISPATCHER"),
    )
    assert resp.status_code == 403


def test_submit_decision_blocks_non_coordinator_with_403(client: TestClient) -> None:
    resp = client.post(
        "/review-queue/decisions",
        headers=actor_headers("pytest-police", "POLICE_DISPATCHER"),
        json={
            "mention_id_a": "a:1",
            "mention_id_b": "b:2",
            "decision": "APPROVE",
            "rationale": "Should be rejected by RBAC before DB check.",
        },
    )
    assert resp.status_code == 403


# ---------------------------------------------------------------------------
# 3. Triage Queue, Filtering, Pagination & Redaction
# ---------------------------------------------------------------------------


def test_triage_ranking_pagination_and_audit_log(
    client: TestClient, db_conn: psycopg.Cursor[DictRow]
) -> None:
    actor_id = unique_actor("triage")
    headers = actor_headers(actor_id, "MASH_COORDINATOR")

    page1 = client.get("/triage?limit=5&offset=0", headers=headers)
    page2 = client.get("/triage?limit=5&offset=5", headers=headers)

    assert page1.status_code == 200
    assert page2.status_code == 200

    rows1 = page1.json()
    rows2 = page2.json()
    assert len(rows1) == 5
    assert len(rows2) > 0

    # Ranked descending by risk_score
    scores = [r["risk_score"] for r in rows1]
    assert scores == sorted(scores, reverse=True)

    # Pages do not overlap
    ids1 = {r["person_id"] for r in rows1}
    ids2 = {r["person_id"] for r in rows2}
    assert ids1.isdisjoint(ids2)

    # Audit rows persisted
    audit_rows = db_conn.execute(
        """
        SELECT action, actor_role, target_person_id, request_metadata
        FROM ops.access_audit_log
        WHERE actor_id = %s
        ORDER BY audit_id ASC
        """,
        (actor_id,),
    ).fetchall()
    assert len(audit_rows) == 2
    assert audit_rows[0]["action"] == "VIEW_TRIAGE_QUEUE"
    assert audit_rows[0]["target_person_id"] is None
    assert audit_rows[0]["request_metadata"]["returned_count"] == 5


def test_triage_filters_by_risk_tier_and_risk_factor(client: TestClient) -> None:
    headers = actor_headers(unique_actor("filter"), "MASH_COORDINATOR")
    sample = client.get("/triage?limit=20", headers=headers).json()
    assert sample

    # Pick a real tier and factor from the live dataset
    target = next((r for r in sample if r.get("risk_factors")), sample[0])
    tier = target["risk_tier"]

    by_tier = client.get(f"/triage?risk_tier={tier}&limit=20", headers=headers)
    assert by_tier.status_code == 200
    tier_rows = by_tier.json()
    assert tier_rows
    assert all(r["risk_tier"] == tier for r in tier_rows)

    if target.get("risk_factors"):
        factor = target["risk_factors"][0]
        by_both = client.get(
            f"/triage?risk_tier={tier}&risk_factor={factor}&limit=20",
            headers=headers,
        )
        assert by_both.status_code == 200
        both_rows = by_both.json()
        assert both_rows
        assert all(
            r["risk_tier"] == tier and factor in r["risk_factors"] for r in both_rows
        )


@pytest.mark.parametrize("query", ["limit=0", "limit=201", "offset=-1"])
def test_triage_rejects_invalid_pagination_bounds(
    client: TestClient, query: str
) -> None:
    resp = client.get(
        f"/triage?{query}",
        headers=actor_headers("pytest-bounds", "MASH_COORDINATOR"),
    )
    assert resp.status_code == 422


def test_triage_redacts_cross_agency_fields_for_single_agency_role(
    client: TestClient,
) -> None:
    coord_rows = client.get(
        "/triage?limit=25",
        headers=actor_headers(unique_actor("redact-coord"), "MASH_COORDINATOR"),
    ).json()
    police_rows = client.get(
        "/triage?limit=25",
        headers=actor_headers(unique_actor("redact-police"), "POLICE_DISPATCHER"),
    ).json()

    assert [r["person_id"] for r in coord_rows] == [r["person_id"] for r in police_rows]

    # At least one field visible to MASH_COORDINATOR must be redacted/masked for POLICE_DISPATCHER
    redacted_fields = [
        (c["person_id"], key, c[key], p[key])
        for c, p in zip(coord_rows, police_rows, strict=True)
        for key in c
        if c[key] is not None and c[key] != p[key]
    ]
    assert redacted_fields, (
        "Expected cross-agency fields to be redacted for POLICE_DISPATCHER"
    )


# ---------------------------------------------------------------------------
# 4. Person Detail
# ---------------------------------------------------------------------------


def test_person_detail_returns_mentions_and_logs_audit(
    client: TestClient, db_conn: psycopg.Cursor[DictRow]
) -> None:
    actor_id = unique_actor("person")
    headers = actor_headers(actor_id, "MASH_COORDINATOR")

    person_id = client.get("/triage?limit=1", headers=headers).json()[0]["person_id"]
    resp = client.get(f"/people/{person_id}", headers=headers)
    assert resp.status_code == 200

    body = resp.json()
    assert body["person_id"] == person_id
    assert isinstance(body["mentions"], list)
    assert len(body["mentions"]) >= 1

    audit = db_conn.execute(
        """
        SELECT action, target_person_id, request_metadata
        FROM ops.access_audit_log
        WHERE actor_id = %s AND action = 'VIEW_PERSON_DETAIL'
        ORDER BY audit_id DESC
        LIMIT 1
        """,
        (actor_id,),
    ).fetchone()
    assert audit is not None
    assert audit["target_person_id"] == person_id
    assert audit["request_metadata"]["mention_count"] == len(body["mentions"])


def test_person_detail_unknown_id_returns_404(client: TestClient) -> None:
    resp = client.get(
        "/people/PERSON-DOES-NOT-EXIST",
        headers=actor_headers(unique_actor("person404"), "MASH_COORDINATOR"),
    )
    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# 5. Stewardship Review Queue & Decisions
# ---------------------------------------------------------------------------


def test_review_queue_returns_pending_pairs_and_logs_audit(
    client: TestClient, db_conn: psycopg.Cursor[DictRow]
) -> None:
    actor_id = unique_actor("queue")
    headers = actor_headers(actor_id, "MASH_COORDINATOR")

    resp = client.get("/review-queue?limit=5", headers=headers)
    assert resp.status_code == 200

    items = resp.json()
    assert len(items) > 0
    first = items[0]
    assert first["merge_status"] == "NEEDS_REVIEW"
    assert first["mention_id_a"] < first["mention_id_b"]
    assert first["mention_a"]["mention_id"] == first["mention_id_a"]
    assert first["mention_b"]["mention_id"] == first["mention_id_b"]

    audit = db_conn.execute(
        """
        SELECT action, request_metadata
        FROM ops.access_audit_log
        WHERE actor_id = %s AND action = 'VIEW_REVIEW_QUEUE'
        ORDER BY audit_id DESC
        LIMIT 1
        """,
        (actor_id,),
    ).fetchone()
    assert audit is not None
    assert audit["request_metadata"]["returned_count"] == len(items)


def test_decision_rejects_blank_rationale_and_self_match(client: TestClient) -> None:
    headers = actor_headers(unique_actor("val"), "MASH_COORDINATOR")

    blank = client.post(
        "/review-queue/decisions",
        headers=headers,
        json={
            "mention_id_a": "la_safeguarding:1",
            "mention_id_b": "police_cad:2",
            "decision": "APPROVE",
            "rationale": "   ",
        },
    )
    assert blank.status_code == 422

    same = client.post(
        "/review-queue/decisions",
        headers=headers,
        json={
            "mention_id_a": "police_cad:1",
            "mention_id_b": "police_cad:1",
            "decision": "APPROVE",
            "rationale": "Cannot link a mention to itself.",
        },
    )
    assert same.status_code == 422


def test_decision_missing_edge_returns_404(client: TestClient) -> None:
    resp = client.post(
        "/review-queue/decisions",
        headers=actor_headers(unique_actor("edge404"), "MASH_COORDINATOR"),
        json={
            "mention_id_a": "la_safeguarding:FAKE-1",
            "mention_id_b": "police_cad:FAKE-2",
            "decision": "APPROVE",
            "rationale": "Edge does not exist.",
        },
    )
    assert resp.status_code == 404


def test_decision_non_review_edge_returns_409(
    client: TestClient, db_conn: psycopg.Cursor[DictRow]
) -> None:
    auto_edge = db_conn.execute(
        """
        SELECT mention_id_a, mention_id_b
        FROM serving.entity_match_edges
        WHERE merge_status = 'AUTO_MERGED'
        LIMIT 1
        """
    ).fetchone()
    if auto_edge is None:
        pytest.skip("No AUTO_MERGED edges in serving.entity_match_edges")

    resp = client.post(
        "/review-queue/decisions",
        headers=actor_headers(unique_actor("edge409"), "MASH_COORDINATOR"),
        json={
            "mention_id_a": auto_edge["mention_id_a"],
            "mention_id_b": auto_edge["mention_id_b"],
            "decision": "REJECT",
            "rationale": "Attempting to override an auto-merged edge.",
        },
    )
    assert resp.status_code == 409


def test_decision_canonicalises_removes_from_queue_upserts_and_audits(
    client: TestClient, db_conn: psycopg.Cursor[DictRow]
) -> None:
    actor_id = unique_actor("steward")
    headers = actor_headers(actor_id, "MASH_COORDINATOR")

    initial_queue = client.get("/review-queue?limit=200", headers=headers).json()
    assert initial_queue, "Need at least one pending review pair"
    target = initial_queue[0]
    id_a = target["mention_id_a"]
    id_b = target["mention_id_b"]

    try:
        # 1. Submit with reversed IDs -> expect canonicalisation
        first = client.post(
            "/review-queue/decisions",
            headers=headers,
            json={
                "mention_id_a": id_b,
                "mention_id_b": id_a,
                "decision": "APPROVE",
                "rationale": "Initial approval during pytest.",
            },
        )
        assert first.status_code == 201
        body1 = first.json()
        assert body1["mention_id_a"] == id_a
        assert body1["mention_id_b"] == id_b
        assert body1["decision"] == "APPROVE"
        assert body1["decided_by"] == actor_id
        assert body1["decided_role"] == "MASH_COORDINATOR"

        # 2. Pair immediately drops out of GET /review-queue
        after_queue = client.get("/review-queue?limit=200", headers=headers).json()
        remaining_pairs = {(i["mention_id_a"], i["mention_id_b"]) for i in after_queue}
        assert (id_a, id_b) not in remaining_pairs
        assert len(after_queue) == len(initial_queue) - 1

        # 3. Revise decision -> ON CONFLICT DO UPDATE advances decided_at
        second = client.post(
            "/review-queue/decisions",
            headers=headers,
            json={
                "mention_id_a": id_a,
                "mention_id_b": id_b,
                "decision": "REJECT",
                "rationale": "Revised to reject during pytest.",
            },
        )
        assert second.status_code == 201
        body2 = second.json()
        assert body2["decision"] == "REJECT"
        assert body2["rationale"] == "Revised to reject during pytest."
        assert datetime.fromisoformat(body2["decided_at"]) >= datetime.fromisoformat(
            body1["decided_at"]
        )

        # 4. Both decision writes audited
        audits = db_conn.execute(
            """
            SELECT request_metadata
            FROM ops.access_audit_log
            WHERE actor_id = %s AND action = 'SUBMIT_EDGE_DECISION'
            ORDER BY audit_id ASC
            """,
            (actor_id,),
        ).fetchall()
        assert [a["request_metadata"]["decision"] for a in audits] == [
            "APPROVE",
            "REJECT",
        ]
    finally:
        db_conn.execute(
            """
            DELETE FROM ops.steward_edge_decisions
            WHERE mention_id_a = %s AND mention_id_b = %s
            """,
            (id_a, id_b),
        )
