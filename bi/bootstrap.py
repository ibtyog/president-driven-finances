"""Idempotent Superset bootstrap: register PDF Gold DuckDB database and its 8 Gold datasets."""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [bi.bootstrap] %(message)s")
logger = logging.getLogger("bi.bootstrap")

DATABASE_NAME = "PDF Gold (DuckDB)"
GOLD_TABLES = (
    "dim_time",
    "dim_asset",
    "dim_post",
    "dim_bitcoin_network",
    "fact_market_candles",
    "agg_daily_market_summary",
    "agg_narrative_market_impact",
    "agg_post_event_study",
)


def _duckdb_uri(gold_bi_path: str) -> str:
    # SQLAlchemy absolute path uses 4 slashes: duckdb:////app/data/gold/gold_bi.duckdb
    cleaned = gold_bi_path.lstrip("/")
    return f"duckdb:////{cleaned}"


def bootstrap() -> None:
    from superset.app import create_app

    gold_bi_path = os.environ.get("GOLD_BI_DUCKDB_PATH", "/app/data/gold/gold_bi.duckdb")
    uri = _duckdb_uri(gold_bi_path)
    extra = json.dumps(
        {
            "engine_params": {"connect_args": {"read_only": True}},
            "allows_virtual_table_explore": True,
        }
    )

    app = create_app()
    with app.app_context():
        from superset import db
        from superset.connectors.sqla.models import SqlaTable
        from superset.models.core import Database
        database = db.session.query(Database).filter_by(database_name=DATABASE_NAME).one_or_none()
        if database is None:
            database = Database(
                database_name=DATABASE_NAME,
                sqlalchemy_uri=uri,
                expose_in_sqllab=True,
                allow_ctas=False,
                allow_cvas=False,
                allow_dml=False,
                allow_run_async=False,
                extra=extra,
            )
            db.session.add(database)
            db.session.commit()
            logger.info("Registered Superset database %r -> %s", DATABASE_NAME, uri)
        else:
            changed = False
            if database.sqlalchemy_uri != uri:
                database.sqlalchemy_uri = uri
                changed = True
            if database.extra != extra:
                database.extra = extra
                changed = True
            if changed:
                db.session.commit()
                logger.info("Updated Superset database %r -> %s", DATABASE_NAME, uri)
            else:
                logger.info("Superset database %r already configured.", DATABASE_NAME)

        if not Path(gold_bi_path).is_file():
            logger.warning(
                "Gold BI snapshot not found at %s yet; skipping dataset registration. "
                "Run `uv run etl gold` and restart Superset (or add datasets in the UI).",
                gold_bi_path,
            )
            return

        existing_tables = {
            t.table_name
            for t in db.session.query(SqlaTable).filter_by(database_id=database.id).all()
        }
        registered = 0
        for table_name in GOLD_TABLES:
            if table_name in existing_tables:
                continue
            dataset = SqlaTable(table_name=table_name, schema="main", database=database)
            db.session.add(dataset)
            db.session.flush()
            dataset.fetch_metadata()
            registered += 1
        if registered:
            db.session.commit()
            logger.info("Registered %d Gold datasets in Superset.", registered)
        else:
            logger.info("All %d Gold datasets already registered.", len(GOLD_TABLES))


if __name__ == "__main__":
    bootstrap()
