"""
app/config/settings.py
======================
Central configuration for the Data Mesh service.

All values are read from environment variables (or a .env file when using
python-dotenv / Pydantic Settings).  No hard-coded secrets anywhere.

Netflix equivalent
------------------
Netflix uses Archaius — a dynamic property service backed by ZooKeeper and
Eureka — so properties can change at runtime without a redeploy.  In this
project we use Pydantic BaseSettings, which at minimum provides the same
"env-first" principle: the code never knows where it runs, only the
environment does.
"""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """
    All configuration for the Netflix RDG Data Mesh service.

    Priority order (highest → lowest):
        1. Real environment variables
        2. Variables in the .env file
        3. Field defaults defined below
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",          # Ignore Part 1 vars that are in the same .env
    )

    # ── Kafka ─────────────────────────────────────────────────────────────────
    kafka_bootstrap_servers: str = Field(
        default="kafka:29092",
        description="Comma-separated list of broker host:port pairs.",
    )
    kafka_graph_records_topic: str = Field(
        default="graph-records",
        description="Kafka topic consumed by the Data Mesh. PyFlink writes here.",
    )
    kafka_invalid_topic: str = Field(
        default="graph-records-invalid",
        description="Destination for messages that fail Pydantic validation.",
    )
    kafka_dlq_topic: str = Field(
        default="graph-records-dlq",
        description="Dead Letter Queue for messages that exhaust all retries.",
    )
    data_mesh_consumer_group_id: str = Field(
        default="data-mesh-consumer-group",
        description="Kafka consumer group — separate from PyFlink's group.",
    )
    kafka_auto_offset_reset: str = Field(
        default="earliest",
        description="Where to start consuming when no committed offset exists.",
    )
    kafka_session_timeout_ms: int = Field(
        default=30_000,
        description="MS before broker declares consumer dead and triggers rebalance.",
    )
    kafka_heartbeat_interval_ms: int = Field(
        default=3_000,
        description="Heartbeat interval — must be < session_timeout_ms.",
    )

    # ── Neo4j ─────────────────────────────────────────────────────────────────
    neo4j_uri: str = Field(
        default="bolt://neo4j:7687",
        description="Neo4j Bolt URI. Use neo4j+s:// for TLS in production.",
    )
    neo4j_user: str = Field(
        default="neo4j",
        description="Neo4j username.",
    )
    neo4j_password: str = Field(
        description="Neo4j password. REQUIRED — no default.",
    )
    neo4j_database: str = Field(
        default="neo4j",
        description="Target database. Neo4j 5.x supports multiple databases.",
    )
    neo4j_max_connection_pool_size: int = Field(
        default=50,
        description="Async driver connection pool size.",
    )
    neo4j_connection_acquisition_timeout: float = Field(
        default=30.0,
        description="Seconds to wait for a pool connection before error.",
    )

    # ── Retry ─────────────────────────────────────────────────────────────────
    retry_max_attempts: int = Field(
        default=5,
        ge=1,
        description="Maximum total attempts (original + retries) before DLQ.",
    )
    retry_base_delay_seconds: float = Field(
        default=1.0,
        gt=0,
        description="Base delay for exponential backoff. Schedule: 1s,2s,4s,8s,16s.",
    )

    # ── API ───────────────────────────────────────────────────────────────────
    data_mesh_host: str = Field(default="0.0.0.0")
    data_mesh_port: int = Field(default=8001)
    data_mesh_api_title: str = Field(default="Netflix RDG Data Mesh")
    data_mesh_api_version: str = Field(default="1.0.0")

    # ── Logging ───────────────────────────────────────────────────────────────
    log_level: str = Field(
        default="INFO",
        description="Root log level. DEBUG enables per-record traces.",
    )
    log_format: str = Field(
        default="json",
        description="'json' for production (ELK stack), 'console' for development.",
    )

    # ── Validators ────────────────────────────────────────────────────────────
    @field_validator("log_level")
    @classmethod
    def _validate_log_level(cls, v: str) -> str:
        allowed = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        upper = v.upper()
        if upper not in allowed:
            raise ValueError(f"log_level must be one of {allowed}, got '{v}'")
        return upper

    @field_validator("log_format")
    @classmethod
    def _validate_log_format(cls, v: str) -> str:
        allowed = {"json", "console"}
        lower = v.lower()
        if lower not in allowed:
            raise ValueError(f"log_format must be one of {allowed}, got '{v}'")
        return lower

    @field_validator("kafka_auto_offset_reset")
    @classmethod
    def _validate_offset_reset(cls, v: str) -> str:
        allowed = {"earliest", "latest", "none"}
        lower = v.lower()
        if lower not in allowed:
            raise ValueError(f"kafka_auto_offset_reset must be one of {allowed}")
        return lower


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """
    Return a cached Settings singleton.

    Using lru_cache means we only parse the environment once per process.
    Call get_settings.cache_clear() in tests to reset between test cases.
    """
    return Settings()
