import os
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from typing import Annotated, Any

from fastapi import Depends, FastAPI, Request
from psycopg import Connection
from psycopg.rows import DictRow, dict_row
from psycopg_pool import ConnectionPool


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    database_url = os.environ.get("DATABASE_URL")

    if not database_url:
        raise RuntimeError("DATABASE_URL environment variable is not set")

    pool = ConnectionPool(
        conninfo=database_url,
        min_size=1,
        max_size=10,
        kwargs={"row_factory": dict_row},
        open=False,
    )

    pool.open(wait=True)
    app.state.pool = pool

    try:
        yield
    finally:
        pool.close()


def get_db_conn(request: Request) -> Iterator[Connection[dict[str, Any]]]:
    pool: ConnectionPool[Connection[DictRow]] = request.app.state.pool

    with pool.connection() as conn:
        yield conn


DbConn = Annotated[Connection[dict[str, Any]], Depends(get_db_conn)]
