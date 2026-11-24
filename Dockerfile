FROM python:3.12-slim AS dependencies

WORKDIR /build
COPY pyproject.toml requirements.txt ./
RUN python -m venv /opt/venv \
    && python -c 'import tomllib; print(*tomllib.load(open("pyproject.toml", "rb"))["project"]["dependencies"], sep="\n")' > /tmp/runtime-requirements.txt \
    && /opt/venv/bin/pip install --no-cache-dir -r /tmp/runtime-requirements.txt

FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/opt/venv/bin:${PATH}" \
    HEALTHCHECK_PORT=8000

RUN groupadd --system --gid 10001 gateway \
    && useradd --system --uid 10001 --gid gateway --no-create-home gateway

WORKDIR /service
COPY --from=dependencies /opt/venv /opt/venv
COPY app ./app
COPY mock_upstream ./mock_upstream
COPY --chmod=755 scripts/docker-entrypoint.sh /usr/local/bin/llmharness-entrypoint
USER 10001:10001

EXPOSE 8000 8001
HEALTHCHECK --interval=5s --timeout=3s --start-period=5s --retries=5 \
    CMD ["python", "-c", "import os,urllib.request; urllib.request.urlopen('http://127.0.0.1:' + os.environ['HEALTHCHECK_PORT'] + '/healthz', timeout=2).close()"]

ENTRYPOINT ["llmharness-entrypoint"]
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "2", "--loop", "uvloop", "--http", "httptools", "--timeout-graceful-shutdown", "10"]
