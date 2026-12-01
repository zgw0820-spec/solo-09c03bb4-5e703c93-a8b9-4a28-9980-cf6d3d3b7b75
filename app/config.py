"""Runtime settings, read from environment variables (prefix ``MINIO_``)."""
from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="MINIO_", env_file=".env", extra="ignore")

    endpoint: str = Field(default="http://minio:9000")
    access_key: str = Field(default="minioadmin")
    secret_key: str = Field(default="minioadmin")
    region: str = Field(default="us-east-1")

    # Hard business rule: a single key may carry at most 100 versions
    # (content versions + delete markers combined).
    max_versions_per_key: int = Field(default=100)


@lru_cache
def get_settings() -> Settings:
    return Settings()
