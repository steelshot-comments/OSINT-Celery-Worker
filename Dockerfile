# Use a stable Debian-based Python image
FROM python:3.12-slim-bookworm

# 1. Install System Binaries (Nmap, Masscan dependencies, Perl for Exiftool)
RUN apt-get update && apt-get install -y \
    git \
    curl \
    wget \
    make \
    gcc \
    libpcap-dev \
    libssl-dev \
    perl \
    libimage-exiftool-perl \
    nmap \
    dnstwist \
    amass \
    && rm -rf /var/lib/apt/lists/*

# 2. Build Masscan from source (ensure it's in /usr/local/bin)
RUN git clone https://github.com/robertdavidgraham/masscan /tmp/masscan && \
    cd /tmp/masscan && make -j && make install && rm -rf /tmp/masscan

# 3. Install PhoneInfoga (Binary install is more stable for Docker)
RUN curl -sSL https://raw.githubusercontent.com/sundowndev/phoneinfoga/master/support/scripts/install | bash \
    && mv ./phoneinfoga /usr/local/bin/phoneinfoga

# 4. Install Python CLI tools globally
# We install these separately from your requirements to ensure they are in the PATH
RUN pip install --no-cache-dir \
    sherlock-project \
    holehe \
    theHarvester \
    ghunt

# 5. Set Environment Variables to force root and set home
# This stops the 'uid 1000' and 'superuser' warnings on Railway
ENV C_FORCE_ROOT=true
ENV PYTHONUNBUFFERED=1
ENV HOME=/app

WORKDIR /app

# 6. Install project-specific requirements
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 7. Copy your source code
COPY . .

# 8. Final setup for SQLite
RUN touch osint_data.db && chmod 666 osint_data.db

# 9. Start command
CMD ["celery", "-A", "worker", "worker", "--loglevel=info"]