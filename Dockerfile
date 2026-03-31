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
RUN python3 <<'EOF'
import duckdb, platform, os, urllib.request

c = duckdb.connect(':memory:')
ver = c.execute('SELECT version()').fetchone()[0]
c.close()

arch = platform.machine()
arch_map = {'x86_64': 'linux_amd64', 'aarch64': 'linux_arm64', 'arm64': 'linux_arm64'}
plat = arch_map.get(arch, 'linux_amd64')

url = f'https://extensions.duckdb.org/v{ver}/{plat}/httpfs.duckdb_extension.gz'
ext_dir = f'/app/duckdb_extensions/v{ver}/{plat}'
os.makedirs(ext_dir, exist_ok=True)

print(f'Downloading {url}')
urllib.request.urlretrieve(url, f'{ext_dir}/httpfs.duckdb_extension.gz')

import gzip, shutil
with gzip.open(f'{ext_dir}/httpfs.duckdb_extension.gz', 'rb') as f_in:
  with open(f'{ext_dir}/httpfs.duckdb_extension', 'wb') as f_out:
    shutil.copyfileobj(f_in, f_out)
os.remove(f'{ext_dir}/httpfs.duckdb_extension.gz')
print('Done')
EOF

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
