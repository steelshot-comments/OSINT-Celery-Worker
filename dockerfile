FROM python:3.11-slim

# Create user and set WORKDIR
RUN useradd -u 1000 -ms /bin/bash celeryuser
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy files and fix permissions for the SQLite DB and app folder
COPY --chown=celeryuser:celeryuser . .

# Explicitly ensure the database file is writeable
RUN touch osint_data.db && chown celeryuser:celeryuser osint_data.db && chmod 664 osint_data.db

USER celeryuser

# The UID flag here is the "final hammer" to stop that warning
CMD ["celery", "-A", "worker", "worker", "--loglevel=info", "--uid=1000"]