FROM apache/superset:6.1.0-py312

USER root

# Pin DuckDB to match the Python ETL environment (2.0.1) so gold_bi.duckdb storage matches exactly.
# Apache Superset >= 5.0 manages its Python environment via uv inside /app/.venv.
RUN . /app/.venv/bin/activate && \
    uv pip install --no-cache \
        "duckdb==2.0.1" \
        "duckdb-sqlalchemy==2.0.1.7"

COPY bi/superset_config.py /app/pythonpath/superset_config.py
COPY bi/bootstrap.py /app/bi/bootstrap.py
COPY bi/entrypoint.sh /app/bi/entrypoint.sh
RUN chmod +x /app/bi/entrypoint.sh && chown -R superset:superset /app/bi /app/pythonpath/superset_config.py

USER superset

EXPOSE 8088

ENTRYPOINT ["/app/bi/entrypoint.sh"]
