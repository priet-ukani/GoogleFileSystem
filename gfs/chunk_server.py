import logging
import os
import threading
import time
import uuid
from pathlib import Path

import requests
from flask import Flask, jsonify, request

from gfs.chunk_store import ChunkStore
from gfs.codec import decode_bytes, encode_bytes
from gfs.settings import Settings

logger = logging.getLogger(__name__)


def load_server_id(data_dir):
    directory = Path(data_dir)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "server_id"
    if not path.exists():
        path.write_text(uuid.uuid4().hex, encoding="utf-8")
    return path.read_text(encoding="utf-8").strip()


def create_chunk_app(port, data_dir, settings=None, server_id=None):
    settings = settings or Settings.from_env()
    server_id = server_id or load_server_id(data_dir)
    store = ChunkStore(data_dir, settings.chunk_size)
    app = Flask(__name__)
    app.config.update(
        GFS_SETTINGS=settings,
        GFS_SERVER_ID=server_id,
        GFS_STORE=store,
        GFS_URL=os.getenv("GFS_CHUNK_URL", f"http://127.0.0.1:{port}").rstrip("/"),
    )

    @app.get("/health")
    def health():
        return jsonify({"status": "ok", "role": "chunkserver", "server_id": server_id})

    @app.post("/v1/internal/create")
    def create():
        handle = (request.get_json(silent=True) or {}).get("handle", "")
        if not handle:
            return jsonify({"error": "handle_required"}), 400
        store.create(handle)
        return jsonify({"status": "created"})

    @app.post("/v1/internal/apply")
    def apply_replica():
        body = request.get_json(silent=True) or {}
        try:
            valid = requests.get(
                settings.master_url.rstrip("/") + "/v1/leases/validate",
                params={
                    "handle": body["handle"],
                    "primary_id": body["primary_id"],
                    "epoch": int(body["lease_epoch"]),
                },
                timeout=settings.request_timeout,
            )
            if valid.status_code != 200:
                return jsonify({"error": "stale_lease"}), 409
            result = store.apply(
                body["handle"], body["operation_id"], body["kind"],
                int(body["offset"]), decode_bytes(body["data"]),
            )
            return jsonify(result)
        except requests.RequestException as exc:
            return jsonify({"error": str(exc)}), 503
        except (KeyError, ValueError) as exc:
            return jsonify({"error": str(exc)}), 400

    @app.post("/v1/chunks/write")
    def write():
        body = request.get_json(silent=True) or {}
        try:
            handle, epoch = body["handle"], int(body["lease_epoch"])
            valid = requests.get(
                settings.master_url.rstrip("/") + "/v1/leases/validate",
                params={"handle": handle, "primary_id": server_id, "epoch": epoch},
                timeout=settings.request_timeout,
            )
            if valid.status_code != 200:
                return jsonify({"error": "stale_lease"}), 409
            for replica in body.get("replicas", []):
                if replica["server_id"] == server_id:
                    continue
                response = requests.post(
                    replica["url"].rstrip("/") + "/v1/internal/apply",
                    json={
                        "handle": handle, "primary_id": server_id, "lease_epoch": epoch,
                        "operation_id": body["operation_id"], "kind": body["kind"],
                        "offset": int(body["offset"]), "data": body["data"],
                    },
                    timeout=settings.request_timeout,
                )
                if response.status_code != 200:
                    return jsonify({
                        "error": "replica_write_failed",
                        "replica": replica["server_id"],
                    }), 503
            result = store.apply(
                handle, body["operation_id"], body["kind"],
                int(body["offset"]), decode_bytes(body["data"]),
            )
            return jsonify(result)
        except requests.RequestException as exc:
            return jsonify({"error": str(exc)}), 503
        except (KeyError, ValueError) as exc:
            return jsonify({"error": str(exc)}), 400

    @app.get("/v1/chunks/<handle>")
    def read(handle):
        try:
            return jsonify({"handle": handle, "data": encode_bytes(store.read(handle))})
        except FileNotFoundError:
            return jsonify({"error": "chunk_not_found"}), 404

    @app.get("/v1/internal/snapshot/<handle>")
    def snapshot(handle):
        try:
            return jsonify(store.snapshot(handle))
        except FileNotFoundError:
            return jsonify({"error": "chunk_not_found"}), 404

    @app.post("/v1/internal/replicate")
    def replicate():
        body = request.get_json(silent=True) or {}
        try:
            response = requests.get(
                body["source_url"].rstrip("/") + f"/v1/internal/snapshot/{body['handle']}",
                timeout=settings.request_timeout * 2,
            )
            response.raise_for_status()
            store.install_snapshot(response.json())
            return jsonify({"status": "replicated"})
        except (KeyError, ValueError, requests.RequestException) as exc:
            return jsonify({"error": str(exc)}), 503

    app.extensions["gfs_register"] = lambda: register_and_heartbeat(app)
    return app


def register_and_heartbeat(app):
    settings = app.config["GFS_SETTINGS"]
    store = app.config["GFS_STORE"]
    server_id = app.config["GFS_SERVER_ID"]
    url = app.config["GFS_URL"]
    master = settings.master_url.rstrip("/")

    while True:
        try:
            response = requests.post(
                master + "/v1/servers/register",
                json={"server_id": server_id, "url": url, "chunks": store.list_chunks()},
                timeout=settings.request_timeout,
            )
            response.raise_for_status()
            break
        except requests.RequestException:
            logger.warning("Waiting for master registration")
            time.sleep(settings.heartbeat_interval)

    while True:
        try:
            response = requests.post(
                master + "/v1/servers/heartbeat",
                json={"server_id": server_id, "chunks": store.list_chunks()},
                timeout=settings.request_timeout,
            )
            if response.status_code == 409:
                # The master restarted and lost the registration; return to registration.
                break
            response.raise_for_status()
        except requests.RequestException:
            logger.warning("Heartbeat failed")
        time.sleep(settings.heartbeat_interval)


def run_chunk_server(port, data_dir):
    logging.basicConfig(level=os.getenv("GFS_LOG_LEVEL", "INFO"))
    settings = Settings.from_env()
    app = create_chunk_app(port, data_dir, settings)
    threading.Thread(target=register_and_heartbeat, args=(app,), daemon=True).start()
    app.run(host="0.0.0.0", port=port, threaded=True, use_reloader=False)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("port", type=int)
    parser.add_argument("data_dir")
    args = parser.parse_args()
    run_chunk_server(args.port, args.data_dir)
