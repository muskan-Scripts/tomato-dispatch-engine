from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    DATABASE_URL: str = "postgresql+asyncpg://user:pass@localhost/tomato_live"
    REDIS_URL: str = "redis://localhost:6379/0"
    LLM_API_KEY: str = ""
    LLM_BASE_URL: str = "https://api.groq.com/openai/v1"
    LLM_MODEL: str = "llama-3.3-70b-versatile"
    JWT_SECRET: str = "change_me_to_random_hex"
    JWT_ALGORITHM: str = "HS256"
    JWT_EXPIRE_HOURS: int = 24
    WEBHOOK_SECRET: str = "whsec_aiopen_r2_test"
    ENABLE_EVAL_HOOKS: bool = True

    OFFER_EXPIRY_SECONDS: int = 30
    DISPATCH_WORKERS: int = 8
    DISPATCH_SWEEP_INTERVAL_SECONDS: float = 2.0
    DISPATCH_RADII_KM: tuple[float, ...] = (5.0, 15.0, 50.0)
    RIDER_ONLINE_TTL_SECONDS: int = 60
    AVG_CITY_SPEED_KMH: float = 25.0
    WEBHOOK_REPLAY_TOLERANCE_SECONDS: int = 300

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()
