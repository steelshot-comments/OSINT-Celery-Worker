FROM python:3.11-slim

RUN useradd -ms /bin/bash celeryuser

WORKDIR /

# Copy files
COPY . .

# Install dependencies
RUN pip install --no-cache-dir -r requirements.txt

COPY --chown=celeryuser:celeryuser . .

USER celeryuser

# Default command to start Celery worker
CMD ["celery", "-A", "worker", "worker", "--loglevel=info"]
