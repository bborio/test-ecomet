from typing import Annotated

import asyncpg
import uvicorn
from fastapi import APIRouter, FastAPI, Depends


async def get_pg_connection() -> asyncpg.Connection:
    import os

    dsn = os.getenv("PG_DSN")
    if not dsn:
        host = os.getenv("PG_HOST", "localhost")
        port = int(os.getenv("PG_PORT", "5432"))
        database = os.getenv("PG_DB", "postgres")
        user = os.getenv("PG_USER", "postgres")
        password = os.getenv("PG_PASSWORD", "")
        dsn = f"postgresql://{user}:{password}@{host}:{port}/{database}"

    pool = await asyncpg.create_pool(dsn=dsn, min_size=1, max_size=int(os.getenv("PG_POOL_MAX_SIZE", "5")))
    try:
        async with pool.acquire() as conn:
            yield conn
    finally:
        await pool.close()


async def get_db_version(conn: Annotated[asyncpg.Connection, Depends(get_pg_connection)]):
    return await conn.fetchval("SELECT version()")


def register_routes(app: FastAPI):
    router = APIRouter(prefix="/api")
    router.add_api_route(path="/db_version", endpoint=get_db_version)
    app.include_router(router)


def create_app() -> FastAPI:
    app = FastAPI(title="e-Comet")
    register_routes(app)
    return app


if __name__ == "__main__":
    uvicorn.run("main:create_app", factory=True)
