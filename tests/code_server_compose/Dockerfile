FROM python:3.13-slim

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN python -m pip install --no-cache-dir . dagster-webserver==1.13.3

COPY tests/code_server_compose/dagster_defs.py tests/code_server_compose/workspace.yaml ./
RUN mkdir /dagster-home
ENV DAGSTER_HOME=/dagster-home
