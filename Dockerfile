FROM python:3.12-slim-bookworm

# 1. Install core system dependencies
RUN apt-get update --fix-missing && apt-get install -y \
    git curl wget unzip make gcc libpcap-dev libssl-dev \
    perl libimage-exiftool-perl nmap dnstwist \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# 2. Install Amass (Binary method is safer for BuildKit)
RUN mkdir -p /tmp/amass && cd /tmp/amass \
    && if curl -fsSL -o amass.zip https://github.com/owasp-amass/amass/releases/download/v4.2.0/amass_Linux_amd64.zip \
         || curl -fsSL -o amass.zip https://github.com/owasp-amass/amass/releases/download/v4.2.0/amass_linux_amd64.zip; then \
         unzip -q amass.zip; \
       else \
         curl -fsSL https://github.com/owasp-amass/amass/releases/download/v4.2.0/amass_Linux_amd64.tar.gz | tar -xz; \
       fi \
    && AMASS_BIN="$(find . -type f -name amass | head -n 1)" \
    && test -n "$AMASS_BIN" \
    && mv "$AMASS_BIN" /usr/local/bin/amass \
    && chmod +x /usr/local/bin/amass \
    && rm -rf /tmp/amass

# 3. Build Masscan
RUN git clone https://github.com/robertdavidgraham/masscan /tmp/masscan && \
    cd /tmp/masscan && make -j && make install && rm -rf /tmp/masscan

# 4. Install PhoneInfoga
RUN curl -sSL https://raw.githubusercontent.com/sundowndev/phoneinfoga/master/support/scripts/install | bash \
    && mv ./phoneinfoga /usr/local/bin/phoneinfoga

# 5. Global OSINT Tools
RUN pip install --no-cache-dir sherlock-project holehe theHarvester ghunt

ENV C_FORCE_ROOT=true
ENV PYTHONUNBUFFERED=1
ENV HOME=/app
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
RUN touch osint_data.db && chmod 666 osint_data.db

CMD ["celery", "-A", "worker", "worker", "--loglevel=info"]