"""Settings, read from the environment (see the README), and the time limits on calls to other services."""

from typing import Optional, Any, List

from password_validator import PasswordValidator
from pydantic import AnyHttpUrl, field_validator
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Every setting of the service; each can be given as an environment variable of the same name."""
    CORS_ORIGINS: List[AnyHttpUrl] | List[str] = ["*"]

    POSTGRES_USER: str
    POSTGRES_PASSWORD: str
    POSTGRES_DB: str = "pdm"
    POSTGRES_HOST: str = "pdm_db"
    POSTGRES_PORT: int = 5432

    SQLALCHEMY_DATABASE_URI: Optional[str] = None

    @field_validator("SQLALCHEMY_DATABASE_URI", mode="before")
    @classmethod
    def assemble_db_connection(cls, v: Optional[str], info) -> Any:
        """The database address, built from the POSTGRES_ settings unless it is given whole."""
        if isinstance(v, str):
            return v
        # Built from the settings above (defaults included), which are validated before this field.
        d = info.data
        return "postgresql+psycopg2://{}:{}@{}:{}/{}".format(
            d.get("POSTGRES_USER"), d.get("POSTGRES_PASSWORD"), d.get("POSTGRES_HOST"),
            d.get("POSTGRES_PORT"), d.get("POSTGRES_DB"),
        )

    PASSWORD_SCHEMA_OBJ: PasswordValidator = PasswordValidator()
    PASSWORD_SCHEMA_OBJ \
        .min(8) \
        .max(100) \
        .has().uppercase() \
        .has().lowercase() \
        .has().digits() \
        .has().no().spaces() \

    # Token lifetimes in minutes: 4 hours and 30 days.
    ACCESS_TOKEN_EXPIRATION_TIME: int = 240
    REFRESH_TOKEN_EXPIRATION_TIME: int = 43200
    JWT_KEY: str
    SERVICE_PORT: int = 8003
    JWT_ALGORITHM: str = "HS256"

    # Gatekeeper info
    USING_GATEKEEPER: bool = True
    GATEKEEPER_BASE_URL: Optional[AnyHttpUrl] = "http://gatekeeper:8001/"
    GATEKEEPER_USERNAME: Optional[str] = None
    GATEKEEPER_PASSWORD: Optional[str] = None
    SERVICE_NAME: Optional[str] = "pdm"
    LOGGING: str = "INFO"

    OFFLINE_DEPLOYMENT: bool = False
    DISABLE_AUTH: bool = False
    WEATHER_SERVICE_BASE_URL: Optional[AnyHttpUrl] = None
    ENABLE_WEATHER_ENRICHMENT_ON_PARCEL_CREATE: bool = True

    OPEN_METEO_MAX_PAST_DAYS: int = 92
    OPEN_METEO_MIN_PAST_DAYS: int = 1
    OPEN_METEO_MIN_FORECAST_DAYS: int = 1
    OPEN_METEO_MAX_FORECAST_DAYS: int = 16

    # Month when cumulative GDD resets (1 = Jan for NH, 7 = Jul for SH)
    GDD_RESET_MONTH: int = 1


settings = Settings()

# Time limits (seconds) on calls to other services, so a service that doesn't answer can't hold a request (or the
# token check on every request) forever. The Weather service and Open-Meteo may take a while for long periods.
GATEKEEPER_TIMEOUT_SECONDS = 30
WEATHER_SERVICE_TIMEOUT_SECONDS = 60
OPEN_METEO_TIMEOUT_SECONDS = 60
