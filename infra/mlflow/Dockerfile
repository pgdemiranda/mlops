FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

RUN uv pip install --system --no-cache \
    "mlflow>=3.0,<4.0" \
    "psycopg[binary]" \
    boto3

EXPOSE 5000
