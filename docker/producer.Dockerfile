FROM python:3.11-slim-bookworm
ENV PYTHONUNBUFFERED=1
WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka==2.4.0
COPY producer ./producer
CMD ["python", "-m", "producer.main"]
