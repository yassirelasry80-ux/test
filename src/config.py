import os
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(dotenv_path=BASE_DIR / ".env")


def _require_env(var_name: str, fallback_var: str | None = None) -> str:
    """Return a required non-empty environment variable or raise RuntimeError."""
    if var_name in os.environ:
        value = os.environ[var_name]
    elif fallback_var and fallback_var in os.environ:
        value = os.environ[fallback_var]
    else:
        value = None

    if not value:
        raise RuntimeError(
            f"Variable d'environnement requise manquante ou vide : {var_name}"
        )
    return value


def _build_source_config(
    schema: str,
    fallback_suffix: str | None = None,
    env_suffix: str | None = None,
    dossier: str | None = None,
) -> dict:
    """Build a dedicated Oracle connection config dictionary for one schema."""
    suffix = (env_suffix or schema).upper()
    fb = fallback_suffix.upper() if fallback_suffix else None
    return {
        "user": _require_env(f"DB_USER_{suffix}", f"DB_USER_{fb}" if fb else None),
        "password": _require_env(f"DB_PASSWORD_{suffix}", f"DB_PASSWORD_{fb}" if fb else None),
        "dsn": _require_env(f"DB_DSN_{suffix}", f"DB_DSN_{fb}" if fb else None),
        "schemas": [schema],
        "dossier": dossier or schema,
    }


DB_CONFIG_CAS = _build_source_config("CAS", fallback_suffix="1")
DB_CONFIG_CMGP = _build_source_config("CMGP", fallback_suffix="2")
DB_CONFIG_SICDA = _build_source_config("SICDA", fallback_suffix="2")
DB_CONFIG_PHILEA = _build_source_config(
    "PHILEA_R",
    fallback_suffix="2",
    env_suffix="PHILEA",
    dossier="PHILEA",
)

SOURCE_DB_CONFIGS = [
    DB_CONFIG_CAS,
    DB_CONFIG_CMGP,
    DB_CONFIG_SICDA,
    DB_CONFIG_PHILEA,
]

DB_CONFIG_CRM = {
    "user": _require_env("DB_USER_CRM"),
    "password": _require_env("DB_PASSWORD_CRM"),
    "dsn": _require_env("DB_DSN_CRM"),
    "central_schema": os.getenv("DB_CENTRAL_SCHEMA_CRM", "CRM"),
}

SYNC_INTERVAL_MINUTES = int(os.getenv("SYNC_INTERVAL_MINUTES", 5))

SOURCE_TABLE_VIEW = os.getenv("SOURCE_TABLE_VIEW", "XIMPAYE")
TARGET_TABLE_CONSO = os.getenv("TARGET_TABLE_CONSO", "XIMPAYE_CONSO")
TARGET_TABLE_LOCAL = os.getenv("TARGET_TABLE_LOCAL", "XIMPAYEC")

# Prometheus metrics endpoint port
METRICS_PORT = int(os.getenv("METRICS_PORT", 8000))
