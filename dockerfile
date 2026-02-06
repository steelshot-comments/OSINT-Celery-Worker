FROM python:3.12-slim-bookworm

# 1. Install System Tools & Build Essentials
RUN apt-get update && apt-get install -y \
    git curl wget make gcc libpcap-dev libssl-dev \
    perl libimage-exiftool-perl \
    nmap dnstwist amass \
    && rm -rf /var/lib/apt/lists/*

# 2. Build Masscan from source (not always in apt)
RUN git clone https://github.com/robertdavidgraham/masscan /tmp/masscan && \
    cd /tmp/masscan && make -j && make install && rm -rf /tmp/masscan

# 3. Install Python-based OSINT tools globally
# We use 'pipx' or global pip for CLI tools to keep them in $PATH
RUN pip install --no-cache-dir \
    sherlock-project \
    holehe \
    theHarvester \
    ghunt \
    phoneinfoga

    # 4. Set up the App Environment
RUN groupadd -g 1000 celerygroup && \
useradd -u 1000 -g 1000 -ms /bin/bash celeryuser
WORKDIR /app

# 5. Install your specific Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 6. Copy code and fix permissions
COPY --chown=celeryuser:celeryuser . .
RUN touch osint_data.db && chown celeryuser:celeryuser osint_data.db && chmod 664 osint_data.db

USER celeryuser
ENV USER=celeryuser
ENV HOME=/home/celeryuser

# The UID flag satisfies the Celery security warning
CMD ["celery", "-A", "worker", "worker", "--loglevel=info", "--uid=1000"]