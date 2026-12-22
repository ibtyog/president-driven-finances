"""Apache Superset configuration for local read-only analytics over gold_bi.duckdb."""

from __future__ import annotations

import os
from typing import Any

from sqlalchemy.pool import NullPool

SUPERSET_HOME = os.environ.get("SUPERSET_HOME", "/app/superset_home")

# Persist Superset metadata (users, connections, datasets, dashboards) inside the mounted volume.
SQLALCHEMY_DATABASE_URI = f"sqlite:///{SUPERSET_HOME}/superset.db"

# Override in .env for shared deployments; default is for local Docker Compose dev only.
SECRET_KEY = os.environ.get(
    "SUPERSET_SECRET_KEY",
    "pdf-local-dev-superset-secret-change-in-env",
)

# Keep startup fast and workspace clean for PDF dashboards.
LOAD_EXAMPLES = False
ALLOW_ADHOC_SUBQUERY = True
ROW_LIMIT = 50_000
SQL_MAX_ROW = 100_000


def DB_CONNECTION_MUTATOR(
    uri: Any,
    params: dict[str, Any],
    username: str | None,
    security_manager: Any,
    source: Any,
) -> tuple[Any, dict[str, Any]]:
    """Force read-only mode and NullPool on DuckDB connections.

    NullPool ensures every query opens and closes a fresh handle to gold_bi.duckdb, so atomic
    snapshot swaps (os.replace in publish_bi_snapshot) are picked up immediately without holding a
    stale unlinked inode or blocking concurrent Dagster runs.
    """
    drivername = getattr(uri, "drivername", str(uri))
    if str(drivername).startswith("duckdb"):
        params = dict(params)
        connect_args = dict(params.get("connect_args") or {})
        connect_args["read_only"] = True
        params["connect_args"] = connect_args
        params["poolclass"] = NullPool
    return uri, params
