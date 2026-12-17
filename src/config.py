"""Application configuration loaded from environment variables / `.env`."""

from __future__ import annotations

from functools import lru_cache

from psycopg.conninfo import make_conninfo
from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Typed runtime settings. Secrets are SecretStr so they never leak into logs/reprs."""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # PostgreSQL
    postgres_host: str = "127.0.0.1"
    postgres_port: int = Field(default=5432, ge=1, le=65535)
    postgres_db: str = "payment_ledger"
    postgres_user: str = "ledger_app"
    postgres_password: SecretStr

    # Kafka
    kafka_bootstrap_servers: str = "127.0.0.1:9092"
    kafka_events_topic: str = "payment.events"
    kafka_dlq_topic: str = "payment.dlq"
    kafka_consumer_group: str = "ledger-consumer-v1"
    kafka_batch_size: int = Field(default=100, ge=1, le=5000)
    kafka_batch_timeout_sec: float = Field(default=0.5, gt=0.0, le=30.0)

    # Application
    log_level: str = "INFO"
    pending_ttl_seconds: int = Field(default=300, ge=1)

    @property
    def postgres_dsn(self) -> str:
        """libpq connection string with proper quoting of special characters."""
        return make_conninfo(
            host=self.postgres_host,
            port=self.postgres_port,
            dbname=self.postgres_db,
            user=self.postgres_user,
            password=self.postgres_password.get_secret_value(),
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
