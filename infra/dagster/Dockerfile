FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

ENV DAGSTER_HOME=/opt/dagster/dagster_home \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_PYTHON_DOWNLOADS=never \
    PATH="/opt/dagster/app/.venv/bin:${PATH}"

WORKDIR /opt/dagster/app
RUN mkdir -p "${DAGSTER_HOME}/storage"

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project 
