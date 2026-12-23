import json
import sqlite3
import re
import ipaddress
import shlex
import socket
import time
import uuid
import xml.etree.ElementTree as ET
from urllib.parse import urlparse
import requests
import subprocess
from celery import Celery
from subprocess import PIPE
from neo4j import GraphDatabase
import os
from dotenv import load_dotenv
from scraper import check_google_result
from redis import Redis
load_dotenv()

redis_url = os.getenv("REDIS_URL", "redis://localhost:6379")
redis_client = Redis.from_url(redis_url, decode_responses=True)

# Load environment variables
NEO4J_URI = os.getenv("NEO4J_URI")
NEO4J_USER = os.getenv("NEO4J_USER")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD")

# Initialize Celery with Redis
celery = Celery("worker", broker=redis_url, result_backend=redis_url)

celery.conf.update(
    result_backend=redis_url
)

# Function to publish transform updates to redis queue
def publish_transform_update(node_id: str, status: str, data: dict = None):
    message = {
        "node_id": node_id,
        "status": status,
        "data": data or {}
    }
    redis_client.publish("transform_updates", json.dumps(message))

# Load OSINT sources from config file
def load_sources(config_file="osint_sources.json"):
    with open(config_file, "r") as f:
        return [s for s in json.load(f)["sources"] if s.get("enabled", True)]

# Database setup
def init_db():
    conn = sqlite3.connect("osint_data.db")
    cursor = conn.cursor()
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS osint_results (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source TEXT,
            query TEXT,
            result TEXT,
            timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS transform_runs (
            run_id TEXT PRIMARY KEY,
            node_id TEXT,
            project_id TEXT,
            source_name TEXT,
            query TEXT,
            status TEXT,
            stages TEXT,
            created_at REAL,
            updated_at REAL
        )
    ''')
    conn.commit()
    conn.close()


def save_transform_run(run_id: str, node_id: str, project_id: str, source_name: str, query: str, status: str, stages: list):
    now = time.time()
    run_obj = {
        "run_id": run_id,
        "node_id": node_id,
        "project_id": project_id,
        "source_name": source_name,
        "query": query,
        "status": status,
        "stages": stages,
        "created_at": stages[0]["started_at"] if stages else now,
        "updated_at": now,
    }
    redis_client.hset(f"transform_runs:{node_id}", run_id, json.dumps(run_obj))
    redis_client.expire(f"transform_runs:{node_id}", 86400)

# Save result to database
def save_result(source, query, result):
    conn = sqlite3.connect("osint_data.db")
    cursor = conn.cursor()
    cursor.execute("INSERT INTO osint_results (source, query, result) VALUES (?, ?, ?)",
                   (source, query, json.dumps(result)))
    conn.commit()
    conn.close()

# Fetch API data
def fetch_api_data(source, query):
    url = source["url"].format(query=query)
    headers = {"Authorization": f"Bearer {source['api_key']}"} if source.get("key_required") else {}

    try:
        response = requests.get(url, headers=headers, timeout=20)
        if response.status_code == 200:
            return response.json()
        else:
            return {"error": f"Failed with status {response.status_code}"}
    except Exception as e:
        return {"error": str(e)}

def parse_sherlock_style_output(output):
    nodes = []
    lines = output.splitlines()
    for line in lines:
        match = re.match(r"\[\+\] (.*?): (.+)", line)
        if match:
            site, url = match.groups()
            node = {
                "labels": [site.strip()],
                "properties": {
                    "url": url.strip()
                }
            }
            nodes.append(node)

    if nodes:
        return nodes

    # Fallback if pattern doesn't match
    return [{
        "labels": ["RawOutput"],
        "properties": {
            "output": output.strip()
        }
    }]

def parse_holehe_sites(output: str):
    """Parse Holehe output, returning only [+] used Site nodes plus summary counts."""
    nodes = []
    seen = set()
    not_used = 0
    rate_limited = 0

    for raw_line in (output or "").splitlines():
        line = ANSI_ESCAPE_RE.sub("", raw_line).strip()
        match = re.match(r"^(\[\+\]|\[-\]|\[x\]|\[X\])\s+([^\s]+)", line)
        if not match:
            continue

        symbol = match.group(1)
        site = match.group(2).strip().lower()

        if symbol == "[+]":
            if site in seen:
                continue
            seen.add(site)
            nodes.append({
                "labels": ["Site"],
                "properties": {
                    "name": site,
                    "url": site,
                    "result": "used",
                    "source": "holehe",
                },
            })
        elif symbol == "[-]":
            not_used += 1
        elif symbol.lower() == "[x]":
            rate_limited += 1

    summary = f"{len(nodes)} used ({not_used} not used, {rate_limited} rate-limited)"
    return nodes, summary

PHONE_LINE_TYPES = {
    0: "fixed_line",
    1: "mobile",
    2: "fixed_line_or_mobile",
    3: "toll_free",
    4: "premium_rate",
    5: "shared_cost",
    6: "voip",
    7: "personal_number",
    8: "pager",
    9: "uan",
    10: "voicemail",
}


def run_phone_lookup(raw_number: str):
    """Offline phone intelligence using python-phonenumbers (no rate limits)."""
    cleaned = re.sub(r"[^\d+]", "", (raw_number or "").strip())
    if not cleaned:
        return [], "Empty or invalid phone number"

    try:
        import phonenumbers
        from phonenumbers import carrier as pn_carrier
        from phonenumbers import geocoder as pn_geocoder
        from phonenumbers import timezone as pn_timezone
    except ImportError:
        return [], "phonenumbers package not installed in worker"

    try:
        parsed = phonenumbers.parse(cleaned if cleaned.startswith("+") else f"+{cleaned}", None)
    except phonenumbers.NumberParseException as e:
        return [], f"Invalid phone number: {e}"

    is_valid = phonenumbers.is_valid_number(parsed)
    is_possible = phonenumbers.is_possible_number(parsed)
    e164 = phonenumbers.format_number(parsed, phonenumbers.PhoneNumberFormat.E164)
    intl = phonenumbers.format_number(parsed, phonenumbers.PhoneNumberFormat.INTERNATIONAL)
    natl = phonenumbers.format_number(parsed, phonenumbers.PhoneNumberFormat.NATIONAL)
    region_code = phonenumbers.region_code_for_number(parsed) or ""
    location = pn_geocoder.description_for_number(parsed, "en") or ""
    carrier_name = pn_carrier.name_for_number(parsed, "en") or ""
    tzs = list(pn_timezone.time_zones_for_number(parsed) or [])
    num_type = phonenumbers.number_type(parsed)
    line_type = PHONE_LINE_TYPES.get(num_type, "unknown")
    digits_only = e164.lstrip("+")

    props = {
        "name": intl or e164,
        "number": e164,
        "international": intl,
        "national": natl,
        "valid": str(is_valid).lower(),
        "possible": str(is_possible).lower(),
        "line_type": line_type,
        "country_code": f"+{parsed.country_code}",
        "region_code": region_code,
        "whatsapp": f"https://wa.me/{digits_only}",
        "telegram": f"https://t.me/+{digits_only}",
        "source": "phonenumbers",
    }
    if location:
        props["location"] = location
    if carrier_name:
        props["carrier"] = carrier_name
    if tzs:
        props["timezones"] = ", ".join(tzs)

    nodes = [{"labels": ["PhoneInfo"], "properties": props}]
    if location or region_code:
        nodes.append({
            "labels": ["Location"],
            "properties": {
                "name": location or region_code,
                "country": region_code,
                "region": location,
                "city": "",
            },
        })
    if carrier_name:
        nodes.append({
            "labels": ["Carrier"],
            "properties": {
                "name": carrier_name,
                "source": "phonenumbers",
            },
        })

    return nodes, None


def parse_phoneinfoga_output(output: str):
    """Parse PhoneInfoga CLI metadata output into structured PhoneInfo/Location/Carrier nodes."""
    nodes = []
    meta = {}
    key_map = {
        "raw local": "raw_local",
        "local": "national",
        "e164": "number",
        "international": "international",
        "country": "country",
        "location": "location",
        "carrier": "carrier",
        "valid": "valid",
        "line type": "line_type",
    }

    for raw_line in (output or "").splitlines():
        line = ANSI_ESCAPE_RE.sub("", raw_line).strip()
        if not line or ":" not in line:
            continue
        k, v = line.split(":", 1)
        norm_k = k.strip().lower()
        val = v.strip()
        if norm_k in key_map and val:
            meta[key_map[norm_k]] = val

    if not meta:
        return nodes

    display = meta.get("international") or meta.get("number") or meta.get("national") or "PhoneInfo"
    meta["name"] = display
    meta["source"] = "phoneinfoga"
    e164_digits = re.sub(r"\D", "", meta.get("number", ""))
    if e164_digits:
        meta["whatsapp"] = f"https://wa.me/{e164_digits}"
        meta["telegram"] = f"https://t.me/+{e164_digits}"

    nodes.append({"labels": ["PhoneInfo"], "properties": meta})

    if meta.get("location") or meta.get("country"):
        loc_name = ", ".join(p for p in [meta.get("location"), meta.get("country")] if p)
        nodes.append({
            "labels": ["Location"],
            "properties": {
                "name": loc_name,
                "country": meta.get("country", ""),
                "region": meta.get("location", ""),
                "city": "",
            },
        })
    if meta.get("carrier"):
        nodes.append({
            "labels": ["Carrier"],
            "properties": {
                "name": meta["carrier"],
                "source": "phoneinfoga",
            },
        })

    return nodes

UNNECESSARY_KEYS = {
    "Directory", "File Permissions", "ExifTool Version Number", "Exif Version",
    "Thumbnail Image", "Thumbnail Offset", "Thumbnail Length",
    "Color Components", "Bits Per Sample", "Encoding Process",
    "Y Cb Cr Sub Sampling", "Exif Byte Order"
}

def parse_exiftool_output(output: str):
    properties = {}
    lines = output.strip().splitlines()
    nodes = []

    for line in lines:
        if ":" not in line:
            continue
        key, value = map(str.strip, line.split(":", 1))
        if not value or key in UNNECESSARY_KEYS:
            continue
        # Normalize key to snake_case
        key = re.sub(r"[^\w\s]", "", key).strip().lower().replace(" ", "_")
        properties[key] = value

    nodes.append({
        "labels": ["ImageMetadata"],
        "properties": properties
    })
    return nodes

DNS_STATUS_MAP = {
    1: "FORMERR",
    2: "SERVFAIL",
    3: "NXDOMAIN",
    4: "NOTIMP",
    5: "REFUSED",
}

DNS_TYPE_MAP = {
    1: "A",
    2: "NS",
    5: "CNAME",
    15: "MX",
    16: "TXT",
    28: "AAAA",
}

DOH_ENDPOINTS = [
    ("https://dns.google/resolve", {"User-Agent": "OSINT-Investigation/1.0"}),
    ("https://cloudflare-dns.com/dns-query", {
        "Accept": "application/dns-json",
        "User-Agent": "OSINT-Investigation/1.0",
    }),
]


def normalize_domain(raw: str) -> str:
    """Strip scheme, path, port, whitespace, and trailing dot from a domain."""
    val = (raw or "").strip()
    if "://" in val:
        parsed = urlparse(val)
        val = parsed.hostname or val
    else:
        val = val.split("/")[0].split("?")[0].split("#")[0]
        if ":" in val and val.count(":") == 1:
            val = val.split(":")[0]
    return val.strip().rstrip(".").lower()


def _query_doh(domain: str, rtype: str):
    """Query DoH endpoints with fallback. Returns (data_dict, error_str)."""
    last_error = None
    for url, headers in DOH_ENDPOINTS:
        try:
            resp = requests.get(
                url,
                params={"name": domain, "type": rtype},
                headers=headers,
                timeout=10,
            )
            if resp.status_code != 200:
                last_error = f"{url} returned HTTP {resp.status_code}"
                continue
            return resp.json(), None
        except Exception as e:
            last_error = f"{url}: {e}"
            continue
    return None, last_error


def run_dns_lookup(domain: str):
    """Resolve A, AAAA, CNAME, MX, NS, and TXT records via DoH (with fallback)."""
    clean_domain = normalize_domain(domain)
    if not clean_domain:
        return [], "Empty or invalid domain"

    nodes = []
    errors = []
    record_types = ["A", "AAAA", "CNAME", "MX", "NS", "TXT"]
    seen = set()
    doh_failed_all = True

    for rtype in record_types:
        data, err = _query_doh(clean_domain, rtype)
        if err:
            errors.append(f"{rtype}: {err}")
            continue
        doh_failed_all = False

        status = data.get("Status", 0)
        if status and status != 0:
            errors.append(f"{rtype}: DNS {DNS_STATUS_MAP.get(status, f'status {status}')}")
            continue

        for ans in data.get("Answer", []):
            ans_type = DNS_TYPE_MAP.get(ans.get("type"), rtype)
            val = str(ans.get("data", "")).strip().rstrip(".")
            if not val or (ans_type, val) in seen:
                continue
            seen.add((ans_type, val))

            if ans_type in ("A", "AAAA"):
                nodes.append({
                    "labels": ["IP Address"],
                    "properties": {"ip": val, "record_type": ans_type}
                })
            elif ans_type in ("MX", "NS", "CNAME"):
                host = val.split()[-1].rstrip(".").lower() if ans_type == "MX" else val.lower()
                if not host:
                    continue
                nodes.append({
                    "labels": ["Domain"],
                    "properties": {"domain": host, "record_type": ans_type}
                })
            elif ans_type == "TXT":
                nodes.append({
                    "labels": ["DNSRecord"],
                    "properties": {"type": ans_type, "value": val.strip('"')}
                })

    # Fallback to system resolver for A/AAAA if DoH is completely unreachable
    if not nodes and doh_failed_all:
        try:
            infos = socket.getaddrinfo(clean_domain, None)
            for info in infos:
                family, _, _, _, sockaddr = info
                ip = sockaddr[0]
                rtype = "AAAA" if family == socket.AF_INET6 else "A"
                if (rtype, ip) in seen:
                    continue
                seen.add((rtype, ip))
                nodes.append({
                    "labels": ["IP Address"],
                    "properties": {"ip": ip, "record_type": rtype, "source": "system_dns"}
                })
        except Exception as e:
            errors.append(f"system_dns: {e}")

    summary = "; ".join(errors[:3]) if errors else None
    return nodes, summary


ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;]*[a-zA-Z]")
HOSTNAME_RE = re.compile(r"^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,}$")
DOMAIN_TOOLS = {"enrich_domain", "dns_lookup", "crtsh", "rdap_domain", "amass_enum", "amass_intel", "theharvester", "dnstwist"}


IP_TOOLS = {"ip_info", "nmap", "masscan", "shodan"}


def validate_scan_target(raw: str) -> str:
    """Validate and normalize an IP address, CIDR, or hostname for scanning."""
    val = (raw or "").strip()
    if not val:
        return ""
    try:
        return str(ipaddress.ip_address(val))
    except ValueError:
        pass
    try:
        return str(ipaddress.ip_network(val, strict=False))
    except ValueError:
        pass
    host = normalize_domain(val)
    return host if HOSTNAME_RE.match(host) else ""


def parse_nmap_xml_output(output: str, target: str):
    """Parse Nmap XML (-oX -) output into structured open Port nodes."""
    if not output or "<nmaprun" not in output:
        return []

    nodes = []
    seen = set()
    root = ET.fromstring(output)
    for host in root.findall("host"):
        ip = target
        addr_el = host.find("address[@addrtype='ipv4']") or host.find("address[@addrtype='ipv6']")
        if addr_el is not None and addr_el.get("addr"):
            ip = addr_el.get("addr")

        ports_el = host.find("ports")
        if ports_el is None:
            continue

        for port_el in ports_el.findall("port"):
            state_el = port_el.find("state")
            if state_el is None or state_el.get("state") != "open":
                continue

            port_id = port_el.get("portid", "")
            protocol = port_el.get("protocol", "tcp")
            key = (ip, protocol, port_id)
            if not port_id or key in seen:
                continue
            seen.add(key)

            svc_el = port_el.find("service")
            service = svc_el.get("name", "") if svc_el is not None else ""
            product = svc_el.get("product", "") if svc_el is not None else ""
            version = svc_el.get("version", "") if svc_el is not None else ""

            label = f"{port_id}/{protocol}" + (f" ({service})" if service else "")
            props = {
                "name": label,
                "port": str(port_id),
                "protocol": protocol,
                "state": "open",
                "ip": ip,
                "source": "nmap",
            }
            if service:
                props["service"] = service
            if product:
                props["product"] = product
            if version:
                props["version"] = version

            nodes.append({"labels": ["Port"], "properties": props})

    return nodes


def parse_masscan_json_output(output: str):
    """Parse Masscan JSON (-oJ -) output into structured open Port nodes."""
    if not output:
        return []

    # Strip comment lines and fix trailing comma quirks emitted by older masscan builds
    cleaned_lines = [
        line for line in output.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    cleaned = "\n".join(cleaned_lines).strip()
    if not cleaned:
        return []

    # Masscan sometimes prints a trailing comma before ']'
    cleaned = re.sub(r",\s*\]", "]", cleaned)

    # Support either JSON array or newline-delimited JSON objects
    records = []
    try:
        parsed = json.loads(cleaned)
        records = parsed if isinstance(parsed, list) else [parsed]
    except json.JSONDecodeError:
        for line in cleaned_lines:
            item = line.strip().rstrip(",")
            if item in ("[", "]"):
                continue
            try:
                records.append(json.loads(item))
            except json.JSONDecodeError:
                continue

    nodes = []
    seen = set()
    for entry in records:
        if not isinstance(entry, dict):
            continue
        ip = entry.get("ip", "")
        for p in entry.get("ports", []):
            port_num = p.get("port")
            if port_num is None:
                continue
            proto = p.get("proto", "tcp")
            status = p.get("status", "open")
            key = (ip, proto, str(port_num))
            if key in seen:
                continue
            seen.add(key)

            props = {
                "name": f"{port_num}/{proto}",
                "port": str(port_num),
                "protocol": proto,
                "state": status,
                "ip": ip,
                "source": "masscan",
            }
            if p.get("ttl") is not None:
                props["ttl"] = str(p["ttl"])

            nodes.append({"labels": ["Port"], "properties": props})

    return nodes


def parse_amass_enum_output(output: str, domain: str):
    """Extract unique subdomains from Amass v4 graph output or plain FQDN lines."""
    clean_domain = normalize_domain(domain)
    if not output:
        return []

    subdomains = set()
    for raw_line in output.splitlines():
        line = ANSI_ESCAPE_RE.sub("", raw_line).strip()
        if not line:
            continue

        fqdns = re.findall(r"([A-Za-z0-9_.-]+)\s+\(FQDN\)", line)
        if fqdns:
            candidates = fqdns
        else:
            candidates = [line]

        for cand in candidates:
            sub = cand.strip().lower().lstrip("*.").rstrip(".")
            if not sub or sub == clean_domain or not HOSTNAME_RE.match(sub):
                continue
            if not clean_domain or sub.endswith(f".{clean_domain}"):
                subdomains.add(sub)

    return [
        {"labels": ["Domain"], "properties": {"domain": sub, "source": "amass"}}
        for sub in sorted(subdomains)[:200]
    ]


def parse_crtsh_output(data, domain: str):
    """Extract unique subdomains from crt.sh JSON response."""
    if not isinstance(data, list):
        return []
    clean_domain = normalize_domain(domain)
    subdomains = set()
    for entry in data:
        name_val = entry.get("name_value", "")
        for raw_name in name_val.splitlines():
            sub = raw_name.strip().lower().lstrip("*.").rstrip(".")
            if sub and sub != clean_domain and sub.endswith(f".{clean_domain}"):
                subdomains.add(sub)

    return [
        {"labels": ["Domain"], "properties": {"domain": sub, "source": "crt.sh"}}
        for sub in sorted(subdomains)[:100]
    ]


def parse_rdap_domain_output(data: dict, domain: str):
    """Extract registrar, dates, status, and nameservers from RDAP JSON."""
    if not isinstance(data, dict) or "error" in data:
        return []

    props = {"domain": domain}
    if data.get("status"):
        props["status"] = ", ".join(data["status"])

    for event in data.get("events", []):
        action = event.get("eventAction")
        date = event.get("eventDate")
        if action in ("registration", "expiration", "last changed") and date:
            props[action.replace(" ", "_")] = date

    for entity in data.get("entities", []):
        if "registrar" in entity.get("roles", []):
            vcard = entity.get("vcardArray", [])
            if len(vcard) > 1:
                for item in vcard[1]:
                    if item[0] == "fn":
                        props["registrar"] = item[3]
                        break

    nodes = [{"labels": ["WhoisRecord"], "properties": props}]
    for ns in data.get("nameservers", []):
        ns_name = ns.get("ldhName", "").lower().rstrip(".")
        if ns_name:
            nodes.append({"labels": ["Domain"], "properties": {"domain": ns_name, "record_type": "NS"}})

    return nodes


def parse_ip_info_output(data: dict):
    """Extract ASN, GeoIP, and reverse DNS from ip-api.com JSON."""
    if not isinstance(data, dict) or data.get("status") != "success":
        return []

    nodes = []
    if data.get("as") or data.get("org") or data.get("isp"):
        nodes.append({
            "labels": ["ASN"],
            "properties": {
                "as": data.get("as", ""),
                "asname": data.get("asname", ""),
                "org": data.get("org", ""),
                "isp": data.get("isp", ""),
            }
        })

    if data.get("country") or data.get("city"):
        nodes.append({
            "labels": ["Location"],
            "properties": {
                "country": data.get("country", ""),
                "region": data.get("regionName", ""),
                "city": data.get("city", ""),
            }
        })

    if data.get("reverse"):
        nodes.append({
            "labels": ["Domain"],
            "properties": {"domain": data["reverse"], "record_type": "PTR"}
        })

    return nodes


def run_domain_playbook(domain: str, node_id: str, sources_by_name: dict, user_id: str, graph_id: str, project_id: str, emit_stage):
    """Run DNS + crt.sh + RDAP and auto-chain ip_info on discovered A/AAAA IPs."""
    summary_parts = []
    errors = []
    total_saved = 0
    ip_targets = []  # list of (ip_value, ip_node_id)
    seen_ips = set()

    # 1. DNS lookup
    emit_stage("TOOL_CALL", "running", f"[1/4] DNS lookup on '{domain}'")
    dns_nodes, dns_err = run_dns_lookup(domain)
    if dns_err:
        errors.append(f"dns: {dns_err}")
    if dns_nodes:
        db_res = post_to_neo4j(node_id, dns_nodes, user_id, graph_id, project_id, relationship="DNS_RECORD")
        if "error" in db_res:
            errors.append(f"dns_db: {db_res['error']}")
        else:
            saved_nodes = db_res.get("nodes", [])
            total_saved += len(saved_nodes)
            summary_parts.append(f"DNS:{len(saved_nodes)}")
            for n in saved_nodes:
                labels = n.get("labels", [])
                ip_val = (n.get("properties") or {}).get("ip")
                if "IP Address" in labels and ip_val and ip_val not in seen_ips:
                    seen_ips.add(ip_val)
                    ip_targets.append((ip_val, str(n["id"])))

    # 2. crt.sh passive subdomains
    if "crtsh" in sources_by_name:
        emit_stage("TOOL_CALL", "running", f"[2/4] crt.sh subdomains on '{domain}'")
        raw_crt = fetch_api_data(sources_by_name["crtsh"], domain)
        if isinstance(raw_crt, dict) and "error" in raw_crt:
            errors.append(f"crtsh: {raw_crt['error']}")
        else:
            crt_nodes = parse_crtsh_output(raw_crt, domain)
            if crt_nodes:
                db_res = post_to_neo4j(node_id, crt_nodes, user_id, graph_id, project_id, relationship="HAS_SUBDOMAIN")
                if "error" in db_res:
                    errors.append(f"crtsh_db: {db_res['error']}")
                else:
                    cnt = db_res.get("new_nodes_count", 0)
                    total_saved += cnt
                    summary_parts.append(f"crt.sh:{cnt}")

    # 3. RDAP / WHOIS
    if "rdap_domain" in sources_by_name:
        emit_stage("TOOL_CALL", "running", f"[3/4] RDAP/WHOIS on '{domain}'")
        raw_rdap = fetch_api_data(sources_by_name["rdap_domain"], domain)
        if isinstance(raw_rdap, dict) and "error" in raw_rdap:
            errors.append(f"rdap: {raw_rdap['error']}")
        else:
            rdap_nodes = parse_rdap_domain_output(raw_rdap, domain)
            if rdap_nodes:
                db_res = post_to_neo4j(node_id, rdap_nodes, user_id, graph_id, project_id, relationship="REGISTERED_WITH")
                if "error" in db_res:
                    errors.append(f"rdap_db: {db_res['error']}")
                else:
                    cnt = db_res.get("new_nodes_count", 0)
                    total_saved += cnt
                    summary_parts.append(f"RDAP:{cnt}")

    # 4. Auto-chain ip_info on discovered IPs (cap at 10)
    if "ip_info" in sources_by_name and ip_targets:
        ip_enriched = 0
        for ip_val, ip_node_id in ip_targets[:10]:
            emit_stage("TOOL_CALL", "running", f"[4/4] ip_info on {ip_val}")
            raw_ip = fetch_api_data(sources_by_name["ip_info"], ip_val)
            if isinstance(raw_ip, dict) and "error" in raw_ip:
                errors.append(f"ip_info({ip_val}): {raw_ip['error']}")
                continue
            ip_nodes = parse_ip_info_output(raw_ip)
            if ip_nodes:
                db_res = post_to_neo4j(ip_node_id, ip_nodes, user_id, graph_id, project_id, relationship="IP_ENRICHMENT")
                if "error" in db_res:
                    errors.append(f"ip_info_db({ip_val}): {db_res['error']}")
                else:
                    cnt = db_res.get("new_nodes_count", 0)
                    total_saved += cnt
                    ip_enriched += cnt
        if ip_enriched:
            summary_parts.append(f"IP_info:{ip_enriched}")

    return total_saved, summary_parts, errors


def run_ip_playbook(target: str, node_id: str, sources_by_name: dict, user_id: str, graph_id: str, project_id: str, emit_stage):
    """Run ip_info + fast Nmap (-sT -sV -F) on an IP."""
    summary_parts = []
    errors = []
    total_saved = 0

    # 1. ip_info
    if "ip_info" in sources_by_name:
        emit_stage("TOOL_CALL", "running", f"[1/2] ip_info on '{target}'")
        raw_ip = fetch_api_data(sources_by_name["ip_info"], target)
        if isinstance(raw_ip, dict) and "error" in raw_ip:
            errors.append(f"ip_info: {raw_ip['error']}")
        else:
            ip_nodes = parse_ip_info_output(raw_ip)
            if ip_nodes:
                db_res = post_to_neo4j(node_id, ip_nodes, user_id, graph_id, project_id, relationship="IP_ENRICHMENT")
                if "error" in db_res:
                    errors.append(f"ip_info_db: {db_res['error']}")
                else:
                    cnt = db_res.get("new_nodes_count", 0)
                    total_saved += cnt
                    summary_parts.append(f"IP_info:{cnt}")

    # 2. nmap -sT scan
    if "nmap" in sources_by_name:
        emit_stage("TOOL_CALL", "running", f"[2/2] Nmap scan on '{target}'")
        cmd = sources_by_name["nmap"]["command"].format(query=shlex.quote(str(target)))
        try:
            proc = subprocess.run(cmd, shell=True, stdout=PIPE, stderr=PIPE, text=True, timeout=120)
            if proc.returncode != 0:
                errors.append(f"nmap: {proc.stderr.strip() or f'exit {proc.returncode}'}")
            else:
                nmap_nodes = parse_nmap_xml_output(proc.stdout.strip(), target)
                if nmap_nodes:
                    db_res = post_to_neo4j(node_id, nmap_nodes, user_id, graph_id, project_id, relationship="HAS_OPEN_PORT")
                    if "error" in db_res:
                        errors.append(f"nmap_db: {db_res['error']}")
                    else:
                        cnt = db_res.get("new_nodes_count", 0)
                        total_saved += cnt
                        summary_parts.append(f"Nmap:{cnt}")
        except Exception as e:
            errors.append(f"nmap: {e}")

    return total_saved, summary_parts, errors


@celery.task(name="worker.run_tool")
def run_tool(source_name, query, node_id: str, user_id: str = "", project_id: str = "", graph_id: str = ""):
    effective_graph_id = graph_id or project_id
    run_id = str(uuid.uuid4())
    stages = []

    def emit_stage(stage: str, stage_status: str, detail: str = "", overall_status: str = "RUNNING"):
        now = time.time()
        existing = next((s for s in stages if s["stage"] == stage), None)
        if existing:
            existing["status"] = stage_status
            existing["detail"] = detail
            existing["ended_at"] = now
            existing["duration_ms"] = round((now - existing["started_at"]) * 1000)
        else:
            stages.append({
                "stage": stage,
                "status": stage_status,
                "detail": detail,
                "started_at": now,
                "ended_at": now if stage_status in ("done", "error") else None,
                "duration_ms": 0 if stage_status in ("done", "error") else None,
            })
        save_transform_run(run_id, node_id, project_id, source_name, query, overall_status, stages)
        publish_transform_update(
            node_id,
            overall_status,
            data={
                "run_id": run_id,
                "source_name": source_name,
                "query": query,
                "stage": stage,
                "stage_status": stage_status,
                "detail": detail,
                "stages": stages,
            },
        )

    sources = load_sources()
    source = next((s for s in sources if s["name"] == source_name), None)
    if not source:
        emit_stage("TOOL_CALL", "error", f"Source '{source_name}' not found", overall_status="FAILED")
        return {"error": "Source not found"}

    if source_name in DOMAIN_TOOLS:
        effective_query = normalize_domain(query)
        if not effective_query:
            emit_stage("TOOL_CALL", "error", f"Invalid domain: '{query}'", overall_status="FAILED")
            return {"error": f"Invalid domain: '{query}'"}
    elif source_name in ("nmap", "masscan", "enrich_ip"):
        effective_query = validate_scan_target(query)
        if not effective_query:
            emit_stage("TOOL_CALL", "error", f"Invalid IP/host target: '{query}'", overall_status="FAILED")
            return {"error": f"Invalid IP/host target: '{query}'"}
    else:
        effective_query = query

    # Playbook orchestration: runs multiple steps & chains discoveries as one tracked run
    if source["type"] == "PLAYBOOK":
        sources_by_name = {s["name"]: s for s in sources}
        if source_name == "enrich_domain":
            total_saved, summary_parts, errors = run_domain_playbook(
                effective_query, node_id, sources_by_name, user_id, effective_graph_id, project_id, emit_stage
            )
        elif source_name == "enrich_ip":
            total_saved, summary_parts, errors = run_ip_playbook(
                effective_query, node_id, sources_by_name, user_id, effective_graph_id, project_id, emit_stage
            )
        else:
            emit_stage("TOOL_CALL", "error", f"Unknown playbook: {source_name}", overall_status="FAILED")
            return {"error": f"Unknown playbook: {source_name}"}

        summary = ", ".join(summary_parts) if summary_parts else "0 nodes"
        if total_saved == 0 and errors:
            err_msg = "; ".join(errors[:3])
            emit_stage("TOOL_CALL", "error", err_msg, overall_status="FAILED")
            return {"error": err_msg}

        tool_msg = f"{summary}" + (f" (partial: {'; '.join(errors[:2])})" if errors else "")
        emit_stage("TOOL_CALL", "done", tool_msg)
        emit_stage("PARSING", "done", f"Chained enrichment complete ({summary})")
        save_result(source_name, effective_query, {"saved": total_saved, "summary": summary_parts, "errors": errors})
        emit_stage("SAVING_TO_DB", "done", f"Saved/merged {total_saved} node(s)", overall_status="COMPLETED")
        return {"saved": total_saved, "summary": summary_parts, "errors": errors}

    emit_stage("TOOL_CALL", "running", f"Running {source_name} on '{effective_query}'")

    relationship = "HAS_ACCOUNT"
    raw_output = None
    tool_error = None

    tool_detail = None
    if source["type"] == "BUILTIN":
        if source_name == "dns_lookup":
            raw_output, dns_err = run_dns_lookup(effective_query)
            relationship = "DNS_RECORD"
            if not raw_output and dns_err:
                tool_error = dns_err
            elif dns_err:
                tool_detail = f"Partial errors: {dns_err}"
        elif source_name == "phone_lookup":
            raw_output, phone_err = run_phone_lookup(effective_query)
            relationship = "PHONE_INFO"
            if not raw_output and phone_err:
                tool_error = phone_err
        else:
            tool_error = f"Unknown builtin tool: {source_name}"
    elif source["type"] == "API":
        raw_output = fetch_api_data(source, effective_query)
        if isinstance(raw_output, dict) and "error" in raw_output:
            tool_error = raw_output["error"]
    else:
        command = source["command"].format(query=shlex.quote(str(effective_query)))
        try:
            proc = subprocess.run(command, shell=True, stdout=PIPE, stderr=PIPE, text=True, timeout=120)
            if proc.returncode == 0:
                raw_output = proc.stdout.strip()
                if not raw_output and proc.stderr.strip():
                    tool_detail = ANSI_ESCAPE_RE.sub("", proc.stderr.strip())[:240]
            else:
                tool_error = proc.stderr.strip() or f"Exit code {proc.returncode}"
        except Exception as e:
            tool_error = str(e)

    if tool_error:
        emit_stage("TOOL_CALL", "error", tool_error, overall_status="FAILED")
        return {"error": tool_error}

    emit_stage("TOOL_CALL", "done", tool_detail or "Tool call succeeded")
    emit_stage("PARSING", "running", "Extracting entities")

    result = []
    parse_detail = None
    try:
        if source["type"] == "BUILTIN":
            result = raw_output
        elif source["type"] == "API":
            if source_name == "crtsh":
                result = parse_crtsh_output(raw_output, effective_query)
                relationship = "HAS_SUBDOMAIN"
            elif source_name == "rdap_domain":
                result = parse_rdap_domain_output(raw_output, effective_query)
                relationship = "REGISTERED_WITH"
            elif source_name == "ip_info":
                result = parse_ip_info_output(raw_output)
                relationship = "IP_ENRICHMENT"
            else:
                result = raw_output
        else:
            if source_name == "holehe":
                result, parse_detail = parse_holehe_sites(raw_output)
                relationship = "REGISTERED_ON"
            elif source_name == "sherlock":
                result = parse_sherlock_style_output(raw_output)
            elif source_name == "phoneinfoga":
                result = parse_phoneinfoga_output(raw_output)
                relationship = "PHONE_INFO"
            elif source_name == "exiftool":
                result = parse_exiftool_output(raw_output)
            elif source_name == "amass_enum":
                result = parse_amass_enum_output(raw_output, effective_query)
                relationship = "HAS_SUBDOMAIN"
            elif source_name == "nmap":
                result = parse_nmap_xml_output(raw_output, effective_query)
                relationship = "HAS_OPEN_PORT"
            elif source_name == "masscan":
                result = parse_masscan_json_output(raw_output)
                relationship = "HAS_OPEN_PORT"
            else:
                result = json.loads(raw_output)
    except Exception as e:
        emit_stage("PARSING", "error", f"Parse failed: {e}", overall_status="FAILED")
        return {"error": str(e)}

    parsed_count = len(result) if isinstance(result, list) else 0
    emit_stage("PARSING", "done", parse_detail or f"Extracted {parsed_count} node(s)")

    save_result(source_name, query, result)

    emit_stage("SAVING_TO_DB", "running", f"Saving {parsed_count} node(s) to Neo4j")
    db_res = post_to_neo4j(node_id, result, user_id, effective_graph_id, project_id, relationship=relationship)
    if isinstance(db_res, dict) and "error" in db_res:
        emit_stage("SAVING_TO_DB", "error", str(db_res["error"]), overall_status="FAILED")
        return db_res

    saved_count = db_res.get("new_nodes_count", 0) if isinstance(db_res, dict) else 0
    emit_stage("SAVING_TO_DB", "done", f"Saved {saved_count} node(s)", overall_status="COMPLETED")
    return result

def store_scan_results(scan_results):
    """Stores Masscan results in Neo4j."""
    driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))

    with driver.session() as session:
        for result in scan_results:
            ip = result["ip"]
            for port_info in result.get("ports", []):
                port = port_info["port"]
                session.run(
                    """
                    MERGE (h:Host {ip: $ip})
                    MERGE (p:Port {number: $port})
                    MERGE (h)-[:HAS_OPEN_PORT]->(p)
                    """,
                    ip=ip, port=port
                )

    driver.close()

# Once the tool returns a result, send it to neo4j
def post_to_neo4j(source_node_id: str, discovered_nodes, user_id, graph_id, project_id, relationship: str = "HAS_ACCOUNT"):
    """
    source_node_id: The elementId of the node we ran the transform on
    discovered_nodes: List of dicts with {'labels': [], 'properties': {}}
    """
    if not isinstance(discovered_nodes, list) or not discovered_nodes:
        return {"status": "skipped", "new_nodes_count": 0}

    base_url = os.getenv("NEO4J_API_URL", "http://neo4j_api:8000")
    internal_key = os.getenv("INTERNAL_API_KEY", "")
    headers = {"X-Internal-Key": internal_key} if internal_key else {}

    # 1. Prepare NodeCreateRequest payload
    node_payload = {
        "user_id": user_id,
        "graph_id": graph_id,
        "project_id": project_id,
        "nodes": discovered_nodes
    }

    try:
        # POST to /add-node (No node_id in URL path)
        node_res = requests.post(f"{base_url}/add-node", json=node_payload, headers=headers)
        node_res.raise_for_status()
        node_body = node_res.json()
        node_data = node_body.get("data") if isinstance(node_body, dict) and "data" in node_body else node_body
        new_nodes = node_data["nodes"]

        # 2. Prepare RelationshipCreateRequest payload
        # Map the created nodes' elementIds back to the source node
        pairs = [
            {
                "from_node": source_node_id,
                "to_node": str(new_node["id"])
            }
            for new_node in new_nodes
        ]

        rel_payload = {
            "user_id": user_id,
            "graph_id": graph_id,
            "project_id": project_id,
            "pairs": pairs,
            "relationship": relationship
        }

        # POST to /add-relationship
        rel_res = requests.post(f"{base_url}/add-relationship", json=rel_payload, headers=headers)
        rel_res.raise_for_status()
        rel_body = rel_res.json()
        rel_data = rel_body.get("data") if isinstance(rel_body, dict) and "data" in rel_body else rel_body

        return {
            "status": "success",
            "new_nodes_count": len(new_nodes),
            "nodes": new_nodes,
            "relationships": rel_data.get("relationship", [])
        }

    except requests.RequestException as e:
        try:
            error_msg = e.response.json() if e.response is not None else str(e)
        except Exception:
            error_msg = e.response.text if e.response is not None else str(e)
        print(f"Graph Update Error: {error_msg}")
        return {"error": error_msg}
    except Exception as e:
        print(f"Graph Update Error: {e}")
        return {"error": str(e)}

init_db()
