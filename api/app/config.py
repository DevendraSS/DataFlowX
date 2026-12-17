"""Application configuration, loaded from environment variables."""
from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # PostgreSQL
    postgres_user: str = "dataflowx"
    postgres_password: str = "dataflowx_secret"
    postgres_db: str = "dataflowx"
    postgres_host: str = "postgres"
    postgres_port: int = 5432

    # Redis
    redis_host: str = "redis"
    redis_port: int = 6379

    # Kafka
    kafka_bootstrap_servers: str = "kafka:9092"
    kafka_raw_topic: str = "raw-data-jobs"
    kafka_dlq_topic: str = "dead-letter-jobs"

    # API
    upload_dir: str = "/data/uploads"

    # Browser origins allowed to call the API (comma-separated). Defaults to the
    # dashboard only; override with CORS_ORIGINS if you serve it elsewhere.
    cors_origins: str = "http://localhost:3001"

    # Sharding: split a large upload into shards so multiple workers process
    # one dataset in parallel. ~shard_rows rows per shard, capped at max_shards.
    shard_rows: int = 20000
    max_shards: int = 12

    @property
    def cors_origin_list(self) -> list[str]:
        return [o.strip() for o in self.cors_origins.split(",") if o.strip()]

    @property
    def database_url(self) -> str:
        return (
            f"postgresql+psycopg2://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
