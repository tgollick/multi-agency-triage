from typing import Annotated, Any

import psycopg
from fastapi import FastAPI, HTTPException, Query, status
from psycopg import sql

from api.audit import log_access
from api.auth import CurrentActor
from api.db import DbConn, lifespan
from api.models import HealthResponse, MentionSummary, PersonDetail, TriagePerson
from shared.governance import redact_record

app = FastAPI(title="Multi-Agency Triage API", lifespan=lifespan)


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
