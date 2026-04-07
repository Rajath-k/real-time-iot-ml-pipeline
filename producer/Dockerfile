FROM python:3.10-slim

WORKDIR /app

# Copy code
COPY producer.py .

# Install dependencies
RUN pip install --no-cache-dir kafka-python

# Run producer
CMD ["python", "producer.py"]