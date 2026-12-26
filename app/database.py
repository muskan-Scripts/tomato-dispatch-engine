import ssl
from typing import AsyncGenerator
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from app.config import get_settings


class Base(DeclarativeBase):
    pass


def _prepare_asyncpg_url(raw_url: str) -> tuple[str, dict]:
    """Normalize Postgres URL for asyncpg and extract SSL connect_args."""
    url = raw_url.strip()
    if url.startswith("postgres://"):
        url = "postgresql+asyncpg://" + url[len("postgres://"):]
    elif url.startswith("postgresql://"):
        url = "postgresql+asyncpg://" + url[len("postgresql://"):]

    parsed = urlparse(url)
    query_params = dict(parse_qsl(parsed.query, keep_blank_values=True))

    connect_args: dict = {}
    sslmode = query_params.pop("sslmode", None)
    query_params.pop("channel_binding", None)

    if sslmode and sslmode.lower() in ("require", "verify-ca", "verify-full"):
        ctx = ssl.create_default_context()
        connect_args["ssl"] = ctx

    cleaned_query = urlencode(query_params)
    cleaned_url = urlunparse(
        (
            parsed.scheme,
            parsed.netloc,
            parsed.path,
            parsed.params,
            cleaned_query,
            parsed.fragment,
        )
    )
    return cleaned_url, connect_args


settings = get_settings()
_db_url, _connect_args = _prepare_asyncpg_url(settings.DATABASE_URL)

engine: AsyncEngine = create_async_engine(
    _db_url,
    pool_pre_ping=True,
    pool_size=15,
    max_overflow=25,
    connect_args=_connect_args,
    future=True,
)

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autoflush=False,
)


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    async with AsyncSessionLocal() as session:
        yield session


async def init_db() -> None:
    # Ensure all models are imported before create_all
    from app import models  # noqa: F401

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


async def close_db() -> None:
    await engine.dispose()
