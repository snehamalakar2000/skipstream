FROM python:3.12-slim
WORKDIR /app
COPY requirements-pipeline.txt .
RUN pip install --no-cache-dir -r requirements-pipeline.txt
COPY generator.py producer.py consumer_storage.py consumer_processing.py consumer_prediction.py ./
