FROM python:3.13-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

WORKDIR /app

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    DAGSTER_HOME=/app/data/dagster

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --extra ingestion --extra etl --extra orchestration --no-install-project

COPY README.md ./
COPY ingestion ./ingestion
COPY etl ./etl
COPY ai ./ai
RUN uv sync --frozen --no-dev --extra ingestion --extra etl --extra orchestration

RUN mkdir -p /app/data/dagster

EXPOSE 3000

CMD ["sh", "-c", "HOME_DIR=\"${DAGSTER_HOME:-/app/data/dagster}\" && mkdir -p \"$HOME_DIR\" && if [ ! -f \"$HOME_DIR/dagster.yaml\" ]; then cp /app/etl/orchestration/dagster.yaml \"$HOME_DIR/dagster.yaml\"; fi && exec uv run --no-sync dagster dev -m etl.orchestration -h 0.0.0.0 -p 3000"]
