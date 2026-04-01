FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir kafka-python==2.0.2 numpy==1.26.4

COPY producer.py .

CMD ["python", "producer.py"]
