from enum import Enum
from pathlib import Path
from typing import Any

from loguru import logger
from pydantic import AliasChoices, Field
from pydantic_settings import BaseSettings, SettingsConfigDict

Organization = Enum(
    "Organization",
    {
        p.name: p.name
        for p in sorted(Path("integrations").iterdir())
        if p.is_dir() and (p / "integration.py").is_file()
    },
    type=str,
)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="DIALOG_",
        case_sensitive=False,
        extra="allow",
    )

    base_url: str | None = None
    client_id: str | None = None
    client_secret: str | None = None
    paris_prefecture_client_id: str | None = Field(
        default=None,
        validation_alias="PARIS_PREFECTURE_CLIENT_ID",
    )
    paris_prefecture_client_secret: str | None = Field(
        default=None,
        validation_alias="PARIS_PREFECTURE_CLIENT_SECRET",
    )
    # A source's own credentials: the alias reads them without the DIALOG_ prefix.
    eudonet_paris_credentials: str | None = Field(
        default=None,
        validation_alias=AliasChoices("EUDONET_PARIS_CREDENTIALS", "eudonet_paris_credentials"),
    )

    def __init__(self, organization: str, env: str = "dev", **data: Any):
        candidates = []
        if env == "dev":
            candidates.append(Path(f".env.{env}"))
        candidates.append(Path(f".env.{organization}.{env}"))

        env_files = [env_file for env_file in candidates if env_file.exists()]

        for env_file in candidates:
            if env_file in env_files:
                logger.info(f"Loading environment variables from {env_file}")
            else:
                logger.debug(f"Environment file not found: {env_file}")

        ignored_shared_file = Path(f".env.{env}")
        if env != "dev" and ignored_shared_file.exists():
            logger.warning(
                f"Ignoring {ignored_shared_file}: the shared fallback identity is dev-only"
            )

        if not env_files:
            logger.warning(f"No environment file found for {organization} ({env})")
            logger.warning("Using environment variables from CI/CD.")

        # `_env_file`, not `self.model_config`: the config is shared at class level and
        # would leak one organization's file into the next.
        super().__init__(_env_file=env_files or None, **data)
        # Without a file the identity is the CI's: `env` then names no file and says nothing.
        self.from_ci = not env_files


class OrganizationSettings:
    organization: str
    base_url: str | None = None
    client_id: str | None = None
    client_secret: str | None = None
    paris_prefecture_client_id: str | None = None
    paris_prefecture_client_secret: str | None = None
    eudonet_paris_credentials: str | None = None

    REQUIRED_VALUES = ("base_url", "client_id", "client_secret")

    # Only labels reports and the printed command line.
    env: str = "dev"

    def __init__(self, settings: Settings, organization: str, env: str = "dev"):
        self.env = "ci" if getattr(settings, "from_ci", False) else env
        self.organization = organization
        self.base_url = settings.base_url
        self.client_id = settings.client_id
        self.client_secret = settings.client_secret
        self.eudonet_paris_credentials = getattr(settings, "eudonet_paris_credentials", None)
        self.paris_prefecture_client_id = getattr(settings, "paris_prefecture_client_id", None)
        self.paris_prefecture_client_secret = getattr(
            settings, "paris_prefecture_client_secret", None
        )

        missing_values = [name for name in self.REQUIRED_VALUES if getattr(self, name) is None]
        if missing_values:
            raise Exception(f"Invalid settings for {organization}: {missing_values}")

    @classmethod
    def from_env(cls, organization: str, env: str = "dev") -> "OrganizationSettings":
        settings = Settings(organization=organization, env=env)
        return cls(settings, organization, env=env)
