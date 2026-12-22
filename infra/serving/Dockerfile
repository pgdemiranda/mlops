FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_PYTHON_DOWNLOADS=never \
    PATH="/opt/serving/app/.venv/bin:${PATH}"

WORKDIR /opt/serving/app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project
