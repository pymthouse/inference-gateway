# syntax=docker/dockerfile:1
# Builds the Inference Gateway from its own checkout for Railway.
# Context is the inference-gateway repository root (see its .dockerignore), because the
# Python package, pyproject.toml and uv.lock have to be in the Docker context.
#
# Railway builds with BuildKit but its cache mounts need an id, and it refuses a Docker
# VOLUME (use Railway volumes for /data). Both differ from the Compose Dockerfile, which
# stays the source of truth for the local payment stack.
FROM python:3.12-slim-bookworm AS python
COPY --from=ghcr.io/astral-sh/uv:0.12.12 /uv /uvx /bin/
# Builder Core is installed from its git repository, at the commit uv.lock names.
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/*
WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/app/.venv
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src ./src
COPY LICENSE ./
RUN uv sync --frozen --no-dev

FROM python:3.12-slim-bookworm AS app
# Railway mounts its volume at /data owned by root, and the process must be able to create
# the SQLite databases there. The Compose image runs as a non-root user with a named Docker
# volume that inherits /data's ownership; a Railway bind mount does not, so this image runs
# as root. The Compose Dockerfile stays the source of truth for the local payment stack.
RUN mkdir -p /data
WORKDIR /app
COPY --from=python /app/.venv /app/.venv
COPY --from=python /app/src /app/src
# The port below is public, so the image asks for issued keys unless the deployment says otherwise.
# For one shared GATEWAY_API_KEY instead, set GATEWAY_ACCOUNTING_DB to an empty value.
ENV PATH=/app/.venv/bin:$PATH \
    LPB_DATABASE_URL=sqlite+aiosqlite:////data/livepeer-builder.db \
    GATEWAY_ACCOUNTING_DB=/data/gateway.db
# Railway healthchecks probe the port the app listens on, and its default is 8080, the port
# every other service here (engine, worker, batteries) listens on. The gateway must not pick
# its own port.
EXPOSE 8080
STOPSIGNAL SIGTERM
CMD ["python", "-m", "inference_gateway", "--host", "0.0.0.0", "--port", "8080"]
