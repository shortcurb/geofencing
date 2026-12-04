# syntax=docker/dockerfile:1
FROM python:3.12-slim

WORKDIR /app
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/
COPY pyproject.toml uv.lock README.md ./
COPY --from=tuvok-shared . /tuvok-shared
RUN uv sync --locked --no-dev --no-install-project

COPY app ./app
COPY routes ./routes
COPY calculator ./calculator
COPY main.py ./

ENV PATH="/app/.venv/bin:$PATH"
ENV PYTHONUNBUFFERED=1

CMD ["uv", "run", "--no-sync", "uvicorn", "main:app", "--host", "0.0.0.0", "--port", "10006"]
