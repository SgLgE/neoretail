FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir "confluent-kafka>=2.5" "deltalake>=1.0,<2" pandas pyarrow prometheus_client
COPY src/ /app/src/
COPY streaming/ /app/streaming/
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1
WORKDIR /app/streaming
CMD ["python", "consumer.py"]
