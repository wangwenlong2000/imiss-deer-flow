#!/usr/bin/env python3
"""Stream one Elasticsearch index between same-version test instances."""

import argparse
import base64
import json
import re
import sys
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener


def index_path(name):
    if not re.fullmatch(r"[a-z0-9][a-z0-9._-]*", name):
        raise ValueError(f"Expected one concrete index name: {name!r}")
    return "/" + name


def elastic_client(url, env_file):
    headers = {}
    if env_file:
        config = {}
        for line in env_file.read_text(encoding="utf-8").splitlines():
            key, sep, value = line.strip().removeprefix("export ").partition("=")
            if sep and key.strip() in {"ES_USER", "ES_USERNAME", "ES_PASSWORD"}:
                value = value.strip()
                if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                    value = value[1:-1]
                config[key.strip()] = value
        user = config.get("ES_USERNAME") or config.get("ES_USER")
        password = config.get("ES_PASSWORD")
        if not user or not password:
            raise ValueError("ES username or password is missing from the environment file")
        encoded = base64.b64encode(f"{user}:{password}".encode()).decode()
        headers["Authorization"] = f"Basic {encoded}"
    opener = build_opener(ProxyHandler({}))

    def request(method, path, body=None):
        content_type = "application/x-ndjson" if isinstance(body, bytes) else "application/json"
        data = body if body is None or isinstance(body, bytes) else json.dumps(body).encode()
        req = Request(url.rstrip("/") + path, data, {**headers, "Content-Type": content_type}, method=method)
        try:
            with opener.open(req, timeout=90) as response:
                return json.load(response)
        except HTTPError as error:
            detail = json.loads(error.read()).get("error", {})
            kind = detail.get("type", "unknown") if isinstance(detail, dict) else "unknown"
            raise ValueError(f"{method} {path}: HTTP {error.code} ({kind})") from None

    return request


def export_index(request, index, stream):
    path = index_path(index)
    info = request("GET", path)[index]
    if info["mappings"].get("_source", {}).get("enabled") is False:
        raise ValueError("Source index does not provide _source")
    original = info["settings"]["index"]
    keys = ("number_of_shards", "routing_partition_size", "analysis", "similarity", "mapping", "sort")
    settings = {key: original[key] for key in keys if key in original}
    settings["number_of_replicas"] = 0
    version = request("GET", "/")["version"]["number"]

    def write(row):
        stream.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")

    scroll_id = None
    count = 0
    try:
        page = request("POST", path + "/_search?scroll=3m", {
            "size": 100,
            "sort": ["_doc"],
            "stored_fields": ["_routing"],
            "_source": {"exclude_vectors": False},
        })
        write({"index": index, "version": version, "settings": settings, "mappings": info["mappings"]})
        while True:
            scroll_id = page.get("_scroll_id", scroll_id)
            if page.get("timed_out") or page.get("_shards", {}).get("failed"):
                raise ValueError("Source search timed out or returned partial results")
            hits = page["hits"]["hits"]
            if not hits:
                break
            for hit in hits:
                routing = hit.get("_routing") or next(iter(hit.get("fields", {}).get("_routing", [])), None)
                write({"id": hit["_id"], "routing": routing, "source": hit["_source"]})
                count += 1
            stream.flush()
            page = request("POST", "/_search/scroll", {"scroll": "3m", "scroll_id": scroll_id})
    finally:
        if scroll_id:
            try:
                request("DELETE", "/_search/scroll", {"scroll_id": [scroll_id]})
            except (ValueError, URLError):
                print("Could not clear the source scroll; it will expire", file=sys.stderr)
    write({"count": count})
    print(f"Exported {count} documents from {index}", file=sys.stderr)


def import_index(request, index, stream):
    header = json.loads(stream.readline())
    path = index_path(index or header["index"])
    if request("GET", "/")["version"]["number"] != header["version"]:
        raise ValueError("Source and target Elasticsearch versions must match")
    request("PUT", path, {"settings": header["settings"], "mappings": header["mappings"]})
    batch = bytearray()
    count = 0

    def flush():
        if batch:
            result = request("POST", path + "/_bulk", bytes(batch))
            if result.get("errors"):
                failures = [item["create"]["error"]["type"] for item in result["items"] if "error" in item["create"]]
                raise ValueError(f"Bulk write failed: {', '.join(sorted(set(failures)))}")
            batch.clear()

    for line in stream:
        row = json.loads(line)
        if "count" in row:
            if row["count"] != count or stream.read(1):
                raise ValueError("Unexpected source stream document count or trailing data")
            flush()
            request("POST", path + "/_refresh")
            if request("GET", path + "/_count")["count"] != count:
                raise ValueError("Target document count differs from the export")
            print(f"Imported and verified {count} documents in {path[1:]}")
            return
        action = {"_id": row["id"]}
        if row.get("routing") is not None:
            action["routing"] = row["routing"]
        for item in ({"create": action}, row["source"]):
            batch.extend((json.dumps(item, separators=(",", ":")) + "\n").encode())
        count += 1
        if count % 100 == 0 or len(batch) >= 5 * 1024**2:
            flush()
    raise ValueError(f"Source stream ended early; target {path[1:]} may contain partial data")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("export", "import"))
    parser.add_argument("index", nargs="?", help="Source index on export, optional new index name on import")
    parser.add_argument("--url", required=True, help="Elasticsearch base URL")
    parser.add_argument("--env-file", type=Path, help="File holding optional Elasticsearch basic authentication")
    args = parser.parse_args()
    if args.mode == "export" and not args.index:
        parser.error("export requires an index name")
    try:
        request = elastic_client(args.url, args.env_file)
        if args.mode == "export":
            sys.stdout.reconfigure(encoding="utf-8")
            export_index(request, args.index, sys.stdout)
        else:
            sys.stdin.reconfigure(encoding="utf-8")
            import_index(request, args.index, sys.stdin)
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f"Transfer failed: {error}\n")


if __name__ == "__main__":
    main()
