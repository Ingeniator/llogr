FROM docker.sberdevices.ru/skopeo/docker.io/python:3.14.10-slim-trixie AS builder

WORKDIR /app
COPY pyproject.toml README.md ./
RUN pip3 install uv --index-url https://nexus.sberdevices.ru/repository/Pypi/simple/ --trusted-host nexus.sberdevices.ru && \
    python3 -m uv sync --no-dev --no-install-project

COPY src/ src/
RUN python3 -m uv sync --no-dev --no-editable


FROM docker.sberdevices.ru/skopeo/docker.io/python:3.14.10-slim-trixie

WORKDIR /app
COPY --from=builder /app/.venv /app/.venv
#COPY config.yaml .
COPY entrypoint.py .
COPY start.sh .
USER root
RUN chown -R 1001:1001 ./start.sh && chmod 777 ./start.sh
USER 1001

ENV PATH="/app/.venv/bin:$PATH"

EXPOSE 5000

ENTRYPOINT ["sh"]
CMD ["./start.sh"]
