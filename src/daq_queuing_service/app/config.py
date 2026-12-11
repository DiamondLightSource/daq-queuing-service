import logging
import os
from pathlib import Path
from typing import Literal

import yaml
from blueapi.config import OIDCConfig, RestConfig
from pydantic import BaseModel, Field, model_validator

CONFIG_PATH = "/etc/config/config.yaml"
TEST_CONFIG_PATH = "tests/test_data/test_config.yaml"

LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]


class PluginConfig(BaseModel):
    path: str
    name: str


class BlueapiConfig(BaseModel):
    api: RestConfig = Field(default_factory=RestConfig)


class RuntimeEstimationConfig(BaseModel):
    enabled: bool = True
    url: str


class LoggingHandlerConfig(BaseModel):
    level: LogLevel | int = logging.INFO


class GraylogConfig(LoggingHandlerConfig):
    enabled: bool = False
    # https://gitlab.diamond.ac.uk/sscc-docs/developer-guide/-/merge_requests/295/diffs
    port: int = 12231  # dodal port - should make dedicated one for the queue
    url: str = "graylog-log-target.diamond.ac.uk"


class LoggingConfig(BaseModel):
    stream: LoggingHandlerConfig = Field(default_factory=LoggingHandlerConfig)
    graylog: GraylogConfig = Field(default_factory=GraylogConfig)


class ImpersonationConfig(BaseModel):
    enabled: bool = True


class AppConfig(BaseModel):
    blueapi: BlueapiConfig
    plugin: PluginConfig
    oidc: OIDCConfig | None = None
    authorisation_whitelist: list[str] | None = None
    runtime_estimation: RuntimeEstimationConfig | None = None
    logging: LoggingConfig = Field(default_factory=LoggingConfig)
    impersonation: ImpersonationConfig = Field(default_factory=ImpersonationConfig)
    instrument: str | None = None

    @model_validator(mode="after")
    def check_impersonation_is_disabled_if_no_oidc(self):
        if not self.oidc and self.impersonation.enabled:
            raise ValueError(
                "Cannot do impersonation without OIDC config as users will not be "
                + "authenticated. Please disable impersonation or add OIDC config."
            )
        return self


def get_default_config_path() -> str:
    return CONFIG_PATH if os.path.isfile(CONFIG_PATH) else TEST_CONFIG_PATH


def load_config(config_path: Path) -> AppConfig:
    with open(config_path) as f:
        data = yaml.safe_load(f)
    return AppConfig(**data)
