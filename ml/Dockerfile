FROM python:3.10-slim

WORKDIR /app

# Copy files
COPY requirements.txt .
COPY train.py .

# Install dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Default command
CMD ["python", "train.py"]