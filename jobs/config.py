from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    database_url: str = Field(..., pattern=r"^postgresql(\+psycopg2)?://")
    worker_poll_interval_sec: float = 2.0
    visibility_timeout_sec: int = 600
    backoff_schedule_sec: str = "30,300,1800,7200"
    log_level: str = "INFO"

    @property
    def backoff_schedule(self) -> list[int]:
        out: list[int] = []
        for chunk in self.backoff_schedule_sec.split(","):
            chunk = chunk.strip()
            if chunk.isdigit():
                out.append(int(chunk))
        return out or [30, 300, 1800, 7200]


settings = Settings()  # type: ignore[call-arg]
