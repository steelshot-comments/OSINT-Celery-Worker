FROM python:3.11-slim

WORKDIR /

# Copy files
COPY . .

# Install dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Default command to start Celery worker
CMD ["celery", "-A", "worker", "worker", "--loglevel=info"]
