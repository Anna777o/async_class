from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field
import yaml
from pathlib import Path
import logging.handlers  
from pydantic_settings import (
    BaseSettings, SettingsConfigDict, YamlConfigSettingsSource,
    PydanticBaseSettingsSource,
)
class StorageConfig(BaseModel):
    type: Literal["json", "csv", "sqlite"] = "json"
    path: str = "out/results.jsonl"


class CrawlerSettings(BaseSettings):
    model_config = SettingsConfigDict(
        yaml_file="config.yaml",
        yaml_file_encoding="utf-8",
        env_prefix="CRAWLER_",
        env_nested_delimiter="__",
        extra="ignore",
    )

    urls: list[str] = Field(default_factory=list)
    max_pages: int = 100
    max_depth: int = 2
    max_concurrent: int = 10
    per_domain_limit: int = 2
    rate_limit: float | None = None
    min_delay: float = 0.0
    jitter: float = 0.0
    respect_robots: bool = False
    user_agent: str = "AdvancedCrawler/1.0"
    retry_max_retries: int = 2
    include_patterns: list[str] = Field(default_factory=list)
    exclude_patterns: list[str] = Field(default_factory=list)
    storage: StorageConfig = Field(default_factory=StorageConfig)
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    log_file: str | None = "logs/crawler.log"

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        return (
            init_settings,
            env_settings,
            YamlConfigSettingsSource(settings_cls),
        )


def load_config(path: str | None = None) -> CrawlerSettings:
    if path:

        data = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
        return CrawlerSettings(**data)
    return CrawlerSettings()

