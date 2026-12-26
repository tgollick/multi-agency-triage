from typing import Annotated, Any

import psycopg
from fastapi import FastAPI, HTTPException, Query, status
from fastapi.middleware.cors import CORSMiddleware
from psycopg import sql

from api.audit import log_access
from api.auth import CoordinatorActor, CurrentActor
from api.db import DbConn, lifespan
from api.models import (
    HealthResponse,
    MentionSummary,
    PersonDetail,
    ReviewQueueItem,
    StewardDecisionRequest,
    StewardDecisionResponse,
    TriagePerson,
)
from shared.governance import redact_record

app = FastAPI(title="Multi-Agency Triage API", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "http://127.0.0.1:5173",
        "http://localhost:3000",
        "http://127.0.0.1:3000",
    ],
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["Content-Type", "X-Actor-Id", "X-Actor-Role"],
)


@app.get("/health")
def health_check(conn: DbConn) -> HealthResponse:
    try:
        conn.execute("SELECT 1")
    except psycopg.Error as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Internal server error with database",
        ) from exc

    return HealthResponse(
        status="good",
    )


@app.get("/triage")
def get_triage(
    conn: DbConn,
    current_actor: CurrentActor,
    risk_tier: str | None = None,
    risk_factor: str | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> list[TriagePerson]:
    conditions: list[sql.Composable] = []
    params: dict[str, Any] = {"limit": limit, "offset": offset}

    if risk_tier is not None:
        conditions.append(sql.SQL("risk_tier = %(risk_tier)s"))
        params["risk_tier"] = risk_tier

    if risk_factor is not None:
        conditions.append(sql.SQL("risk_factors @> ARRAY[%(risk_factor)s]::text[]"))
        params["risk_factor"] = risk_factor

    where_clause = (
        sql.SQL("WHERE ") + sql.SQL(" AND ").join(conditions)
        if conditions
        else sql.SQL("")
    )

    query = sql.SQL(
        """
        SELECT *
        FROM serving.triage_queue
        {}
        ORDER BY risk_score DESC, last_seen_at DESC, person_id
        LIMIT {} OFFSET {}
        """
    ).format(
        where_clause,
        sql.Placeholder("limit"),
        sql.Placeholder("offset"),
    )

    try:
        with conn.transaction():
            rows = conn.execute(query, params).fetchall()

            log_access(
                conn,
                current_actor,
                "VIEW_TRIAGE_QUEUE",
                metadata={
                    "risk_tier": risk_tier,
                    "risk_factor": risk_factor,
                    "limit": limit,
                    "offset": offset,
                    "returned_count": len(rows),
                },
            )

    except psycopg.Error as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error with database",
        ) from exc

    return [
        TriagePerson.model_validate(redact_record(row, current_actor.role))
        for row in rows
    ]


@app.get("/people/{person_id}")
def get_person(
    person_id: str,
    conn: DbConn,
    current_actor: CurrentActor,
) -> PersonDetail:
    try:
        with conn.transaction():
            profile_row = conn.execute(
                """
                SELECT *
                FROM serving.triage_queue
                WHERE person_id = %s
                """,
                (person_id,),
            ).fetchone()

            if not profile_row:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Person not found",
                )

            mention_rows = conn.execute(
                """
                SELECT m.*
                FROM serving.person_mentions m
                INNER JOIN serving.person_link_map l
                ON m.mention_id = l.mention_id
                WHERE l.person_id = %s
                ORDER BY m.source_system, m.mention_id
                """,
                (person_id,),
            ).fetchall()

            log_access(
                conn,
                current_actor,
                "VIEW_PERSON_DETAIL",
                target_person_id=person_id,
                metadata={"mention_count": len(mention_rows)},
            )

    except psycopg.Error as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error with the database",
        ) from exc

    profile = redact_record(profile_row, current_actor.role)

    return PersonDetail(**profile, mentions=[MentionSummary(**m) for m in mention_rows])


@app.get("/review-queue")
def get_review_queue(
    actor: CoordinatorActor,
    conn: DbConn,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> list[ReviewQueueItem]:
    params: dict[str, Any] = {
        "limit": limit,
        "offset": offset,
    }

    query = sql.SQL(
        """
        SELECT
            e.mention_id_a,
            e.mention_id_b,
            e.match_rule,
            e.confidence_score,
            e.matched_rules,
            e.merge_status,
            to_jsonb(ma) AS mention_a,
            to_jsonb(mb) AS mention_b
        FROM serving.entity_match_edges e
        INNER JOIN serving.person_mentions ma
            ON ma.mention_id = e.mention_id_a
        INNER JOIN serving.person_mentions mb
            ON mb.mention_id = e.mention_id_b
        INNER JOIN serving.person_link_map la
            ON la.mention_id = e.mention_id_a
        INNER JOIN serving.person_link_map lb
            ON lb.mention_id = e.mention_id_b
        WHERE e.merge_status = 'NEEDS_REVIEW'
          AND la.person_id <> lb.person_id
          AND NOT EXISTS (
              SELECT 1
              FROM ops.steward_edge_decisions d
              WHERE d.mention_id_a = e.mention_id_a
                AND d.mention_id_b = e.mention_id_b
          )
        ORDER BY e.confidence_score DESC, e.mention_id_a, e.mention_id_b
        LIMIT {} OFFSET {}
        """
    ).format(sql.Placeholder("limit"), sql.Placeholder("offset"))

    with conn.transaction():
        try:
            rows = conn.execute(query, params).fetchall()

            log_access(
                conn,
                actor,
                "VIEW_REVIEW_QUEUE",
                metadata={
                    "offset": offset,
                    "limit": limit,
                    "returned_count": len(rows),
                },
            )
        except psycopg.Error as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Error querying database, service currently unavailable",
            ) from exc

    return [ReviewQueueItem.model_validate(r) for r in rows]


@app.post("/review-queue/decisions", status_code=status.HTTP_201_CREATED)
def create_review_decision(
    conn: DbConn, actor: CoordinatorActor, payload: StewardDecisionRequest
) -> StewardDecisionResponse:
    with conn.transaction():
        try:
            edge = conn.execute(
                """
                SELECT merge_status
                FROM serving.entity_match_edges
                WHERE mention_id_a = %(mention_id_a)s AND mention_id_b = %(mention_id_b)s
                """,
                {
                    "mention_id_a": payload.mention_id_a,
                    "mention_id_b": payload.mention_id_b,
                },
            ).fetchone()

            if not edge:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Edge not found",
                )

            if edge["merge_status"] == "AUTO_MERGED":
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="Edge is not available for review/updates",
                )

            saved_row = conn.execute(
                """
                INSERT INTO ops.steward_edge_decisions (
                    mention_id_a,
                    mention_id_b,
                    decision,
                    rationale,
                    decided_by,
                    decided_role
                )
                VALUES (
                    %(mention_id_a)s,
                    %(mention_id_b)s,
                    %(decision)s,
                    %(rationale)s,
                    %(decided_by)s,
                    %(decided_role)s
                )
                ON CONFLICT (mention_id_a, mention_id_b)
                DO UPDATE SET
                    decision     = EXCLUDED.decision,
                    rationale    = EXCLUDED.rationale,
                    decided_by   = EXCLUDED.decided_by,
                    decided_role = EXCLUDED.decided_role,
                    decided_at   = NOW()
                RETURNING *
                """,
                (
                    {
                        "mention_id_a": payload.mention_id_a,
                        "mention_id_b": payload.mention_id_b,
                        "decision": payload.decision,
                        "rationale": payload.rationale,
                        "decided_by": actor.actor_id,
                        "decided_role": actor.role,
                    }
                ),
            ).fetchone()

            if not saved_row:
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Row update cannot be completed",
                )

            log_access(
                conn,
                actor,
                action="SUBMIT_EDGE_DECISION",
                metadata={
                    "mention_id_a": payload.mention_id_a,
                    "mention_id_b": payload.mention_id_b,
                    "decision": payload.decision,
                },
            )
        except psycopg.Error as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Error querying database, service currently unavailable",
            ) from exc

    return StewardDecisionResponse.model_validate(saved_row)
