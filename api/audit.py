from typing import Any

from psycopg import Connection, sql
from psycopg.types.json import Jsonb

from api.auth import Actor


def log_access(
    conn: Connection[Any],
    actor: Actor,
    action: str,
    target_person_id: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> None:
    values = {
        "actor_id": actor.actor_id,
        "actor_role": actor.role,
        "action": action,
        "target_person_id": target_person_id,
        "markings_granted": sorted(actor.allowed_markings),
        "request_metadata": Jsonb(metadata or {}),
    }

    access_query = sql.SQL(
        """
        INSERT INTO ops.access_audit_log ({}) 
        VALUES ({})
        """
    ).format(
        sql.SQL(", ").join(sql.Identifier(c) for c in values),
        sql.SQL(", ").join(sql.Placeholder(c) for c in values),
    )

    conn.execute(
        access_query,
        values,
    )
