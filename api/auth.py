from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, Header, HTTPException, status

from shared.governance import get_allowed_markings


@dataclass(frozen=True)
class Actor:
    actor_id: str
    role: str
    allowed_markings: frozenset[str]


def get_actor(
    x_actor_id: Annotated[str | None, Header()] = None,
    x_actor_role: Annotated[str | None, Header()] = None,
) -> Actor:
    clean_id = (x_actor_id or "").strip()
    clean_role = (x_actor_role or "").strip()

    if not clean_id:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Unauthorised, no id found in request.",
        )

    if not clean_role:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Forbidden, no role provided with request.",
        )

    try:
        role_markings = get_allowed_markings(clean_role)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)
        ) from exc

    return Actor(
        actor_id=clean_id,
        role=clean_role,
        allowed_markings=role_markings,
    )


CurrentActor = Annotated[Actor, Depends(get_actor)]


def required_coordinator(actor: CurrentActor) -> Actor:
    if actor.role != "MASH_COORDINATOR":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Current actor is not of role MASH_COORDINATOR",
        )

    return actor


CoordinatorActor = Annotated[Actor, Depends(required_coordinator)]
