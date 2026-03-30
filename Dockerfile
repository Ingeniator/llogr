FROM registry.sberdevices.ru/registry/tools/python:3.11.4 AS builder

WORKDIR /app
COPY pyproject.toml README.md ./
RUN pip3 install uv --index-url https://nexus.sberdevices.ru/repository/Pypi/simple/ && \
    python3 -m uv sync --no-dev --no-install-project

COPY src/ src/
RUN python3 -m uv sync --no-dev --no-editable

ENV HTTP_PROXY=http://proxy.sberdevices.ru:3128
ENV HTTPS_PROXY=http://proxy.sberdevices.ru:3128
ENV NO_PROXY=localhost,127.0.0.1,::1,.sberdevices.ru,gitlab.sberdevices.ru,registry.sberdevices.ru,nexus.sberdevices.ru,obs.ru-moscow-1.hc.sbercloud.ru

# Pre-install DuckDB extensions into the image
ENV PATH="/app/.venv/bin:$PATH"
RUN python3 -c "import duckdb; c = duckdb.connect(':memory:', config={'extension_directory': '/app/duckdb_extensions'}); c.execute('INSTALL httpfs'); c.close()"

FROM registry.sberdevices.ru/registry/tools/python:3.11.4

WORKDIR /app
COPY --from=builder /app/.venv /app/.venv
COPY --from=builder /app/duckdb_extensions /app/duckdb_extensions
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
