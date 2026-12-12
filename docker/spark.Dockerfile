FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Pre-download the Delta and Kafka connector jars into the image so the first start is fast.
# If the build machine is offline this step is skipped and jars download on first run instead.
COPY docker/prewarm.py /tmp/prewarm.py
RUN python /tmp/prewarm.py || echo "prewarm skipped (jars will download at first run)"

COPY src ./src
COPY scripts ./scripts

CMD ["python", "-m", "lakehouse.main"]
