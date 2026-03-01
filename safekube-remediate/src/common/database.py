"""PostgreSQL database connection and session management."""

from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from sqlalchemy.orm import DeclarativeBase
from src.common.config import settings


# Async engine for all runtime database operations
engine = create_async_engine(
    settings.database_url,
    echo=False,
    pool_size=10,
    max_overflow=20,
)

# Session factory - use this to create sessions
async_session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


# Base class for all ORM models
class Base(DeclarativeBase):
    pass


async def get_session() -> AsyncSession:
    """Get a database session. Use as async context manager.

    Usage:
        async with get_session() as session:
            result = await session.execute(query)
    """
    async with async_session() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise


async def init_db():
    """Create all tables. Call once at startup."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


async def close_db():
    """Close the database engine. Call at shutdown."""
    await engine.dispose()