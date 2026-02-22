import json
import sqlite3
import re
import requests
import subprocess
from celery import Celery
from subprocess import PIPE
from neo4j import GraphDatabase
import os
from dotenv import load_dotenv
from scraper import check_google_result
from redis import Redis

redis_url = os.getenv("REDIS_URL", "redis://localhost:6379")
redis_client = Redis.from_url(redis_url, decode_responses=True)

# Load environment variables
load_dotenv()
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
        return json.load(f)["sources"]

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
    conn.commit()
    conn.close()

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
        response = requests.get(url, headers=headers)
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
    nodes = []
    lines = output.strip().splitlines()
    # print(lines)

    for line in lines:
        # print(line)
        match = re.match(r"(\[\+|\[-|\[x\]|\[X\])\s+([^\s]+)", line.strip())
        if match:
            print("matched")
            symbol = match.group(1)
            site = match.group(2)

            if symbol == "[+]":
                status = "used"
            elif symbol == "[-]":
                status = "not_used"
            elif symbol.lower() == "[x]":
                status = "rate_limited"
            else:
                continue

            node = {
                "labels": ["Site"],
                "properties": {
                    "url": site,
                    "result": status
                }
            }
            nodes.append(node)
    print(nodes)

    return nodes

def parse_phoneinfoga_output(output: str):
    nodes = []
    lines = output.strip().splitlines()

    for line in lines:
        if line.strip().startswith("URL:"):
            url = line.strip().split("URL:")[1].strip()
            if check_google_result(url):
                nodes.append({
                    "labels": ["GoogleSearch"],
                    "properties": {
                        "url": url
                    }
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

@celery.task(name="worker.run_tool")
def run_tool(source_name, query, node_id: str):
    print(node_id)
    sources = load_sources()

    source = next((s for s in sources if s["name"] == source_name), None)
    if not source:
        return {"error": "Source not found"}
    
    publish_transform_update(node_id, "PENDING", data={"message": "Source found"})
    
    if source["type"] == "API":
        result = fetch_api_data(source, query)
    else:
        command = source["command"].format(query=query) # json has command with {query} placeholder
        result = {}
        try:
            proc = subprocess.run(command, shell=True, stdout=PIPE, stderr=PIPE, text=True)
            if proc.returncode == 0:
                output = proc.stdout.strip()
                publish_transform_update(node_id, "PENDING", data={"message":"Recieved result of command"})
                # Try to parse JSON output
                try:
                    if(source_name == "holehe"):
                        result = parse_holehe_sites(output)
                    elif(source_name == "sherlock"):
                        result = parse_sherlock_style_output(output)
                    elif(source_name == "phoneinfoga"):
                        result = parse_phoneinfoga_output(output)
                    elif(source_name == "exiftool"):
                        result = parse_exiftool_output(output)
                    else:
                        result = json.loads(output)
                except json.JSONDecodeError:
                    print("Error in parsing tool output")
            else:
                result = {"error": proc.stderr.strip()}
        except Exception as e:
            result = {"error": str(e)}

    publish_transform_update(node_id, "completed", data={"message":"DONEEEE"})

    save_result(source_name, query, result)  # Save result in sqlite database
    print(result)
    post_to_neo4j(node_id,result, "550e8400-e29b-41d4-a716-446655440000", "550e8400-e29b-41d4-a716-446655440000", "550e8400-e29b-41d4-a716-446655440000") # store in neo4j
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
def post_to_neo4j(source_node_id: str, discovered_nodes, user_id, graph_id, project_id):
    """
    source_node_id: The elementId of the node we ran the transform on
    discovered_nodes: List of dicts with {'labels': [], 'properties': {}}
    """
    base_url = "http://192.168.0.114:5500"

    # 1. Prepare NodeCreateRequest payload
    node_payload = {
        "user_id": user_id,
        "graph_id": graph_id,
        "project_id": project_id,
        "nodes": discovered_nodes 
    }

    try:
        # POST to /add-node (No node_id in URL path)
        node_res = requests.post(f"{base_url}/add-node", json=node_payload)
        node_res.raise_for_status()
        print(node_res)
        new_nodes = node_res.json()["nodes"]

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
            "relationship": "HAS_ACCOUNT" # Standardize casing
        }

        # POST to /add-relationship
        rel_res = requests.post(f"{base_url}/add-relationship", json=rel_payload)
        rel_res.raise_for_status()
        
        return {
            "status": "success",
            "new_nodes_count": len(new_nodes),
            "relationships": rel_res.json()["relationship"]
        }

    except requests.RequestException as e:
        error_msg = e.response.json() if e.response else str(e)
        print(f"Graph Update Error: {error_msg}")
        return {"error": error_msg}

init_db()
