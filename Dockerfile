FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    CLOUD_SKU_DB_PATH=/app/data/cloud_sku_index.db \
    CLOUD_SKU_POLICY_PATH=/app/configs/sku_shard_policy.json \
    CLOUD_SKU_HOST=0.0.0.0 \
    CLOUD_SKU_PORT=8000

WORKDIR /app

COPY pyproject.toml requirements.txt ./
COPY configs ./configs
COPY src ./src
COPY tests ./tests
COPY sample_data ./sample_data

RUN mkdir -p /app/data

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
    CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2)" || exit 1

CMD ["python3", "-m", "cloud_sku_index.api", "--host", "0.0.0.0", "--port", "8000"]
