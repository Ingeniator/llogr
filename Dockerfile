FROM registry.sberdevices.ru/registry/tools/python:3.11.4 AS builder

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

WORKDIR /app
COPY pyproject.toml ./
RUN pip3 install uv --index-url https://nexus.sberdevices.ru/repository/Pypi/simple/ && \
    python3 -m uv sync --no-dev --no-install-project

COPY src/ src/
RUN python3 -m uv sync --no-dev --no-editable

FROM registry.sberdevices.ru/registry/tools/python:3.11.4

WORKDIR /app
COPY --from=builder /app/.venv /app/.venv
#COPY config.yaml .
COPY entrypoint.py .
COPY start.sh .
ENV PATH="/app/.venv/bin:$PATH"

EXPOSE 5000

ENTRYPOINT ["sh"]
CMD ["./start.sh"]
