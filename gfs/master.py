import io
import logging
import threading
import time
from pathlib import Path

import requests
from flask import Flask, jsonify, request, send_file, send_from_directory

from gfs.client import GFSClient

from gfs.metadata import MetadataStore
from gfs.settings import Settings

logger = logging.getLogger(__name__)
UI_DIRECTORY = Path(__file__).resolve().parent.parent / "ui"


def create_master_app(settings=None, store=None):
    settings = settings or Settings.from_env()
    store = store or MetadataStore(settings.metadata_path, settings.replication_factor, settings.lease_seconds)
    app = Flask(__name__)
    app.config.update(
        GFS_SETTINGS=settings,
        GFS_STORE=store,
        GFS_CLIENT_FACTORY=lambda: GFSClient(settings=settings),
    )
    app.config["MAX_CONTENT_LENGTH"] = 16 * 1024 * 1024

    @app.get("/")
    def dashboard():
        return send_from_directory(UI_DIRECTORY, "index.html")

    @app.get("/ui/<path:asset>")
    def dashboard_asset(asset):
        return send_from_directory(UI_DIRECTORY, asset)

    @app.get("/health")
    def health():
        return jsonify({"status": "ok", "role": "master"})

    @app.get("/v1/cluster")
    def cluster():
        return jsonify({
            "live_servers": store.live_servers(),
            "under_replicated_chunks": len(store.under_replicated_chunks()),
            "replication_factor": settings.replication_factor,
        })

    @app.post("/v1/servers/register")
    def register():
        body = request.get_json(silent=True) or {}
        try:
            store.register_server(body["server_id"], body["url"])
            store.heartbeat(body["server_id"], body.get("chunks", []))
            return jsonify({"status": "registered"})
        except (KeyError, ValueError) as exc:
            return jsonify({"error": str(exc)}), 400

    @app.post("/v1/servers/heartbeat")
    def heartbeat():
        body = request.get_json(silent=True) or {}
        if not store.heartbeat(body.get("server_id", ""), body.get("chunks", [])):
            return jsonify({"error": "registration_required"}), 409
        return jsonify({"status": "ok"})

    @app.post("/v1/files")
    def create_file():
        body = request.get_json(silent=True) or {}
        try:
            if store.create_file(body.get("path", "")):
                return jsonify({"status": "created"}), 201
            return jsonify({"error": "file_exists"}), 409
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400

    @app.get("/v1/files")
    def list_files():
        try:
            return jsonify({"files": store.list_files(request.args.get("prefix", "/"))})
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400

    @app.get("/v1/files/info")
    def file_info():
        result = store.file_info(request.args.get("path", ""))
        return (jsonify(result), 200) if result else (jsonify({"error": "not_found"}), 404)

    @app.post("/v1/files/upload")
    def upload_file():
        uploaded = request.files.get("file")
        path = request.form.get("path", "").strip()
        if uploaded is None or not uploaded.filename:
            return jsonify({"error": "file_required"}), 400
        try:
            payload = uploaded.read()
            client = app.config["GFS_CLIENT_FACTORY"]()
            if not client.create(path):
                return jsonify({"error": "file_exists"}), 409
            if payload:
                client.write(path, payload)
            return jsonify({"status": "uploaded", "path": path, "length": len(payload)}), 201
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        except (requests.RequestException, RuntimeError) as exc:
            logger.exception("File upload failed")
            return jsonify({"error": str(exc)}), 503

    @app.get("/v1/files/download")
    def download_file():
        path = request.args.get("path", "")
        try:
            client = app.config["GFS_CLIENT_FACTORY"]()
            client.get_file_info(path)
            payload = client.read(path)
            filename = path.rsplit("/", 1)[-1] or "download"
            return send_file(
                io.BytesIO(payload),
                mimetype="application/octet-stream",
                as_attachment=True,
                download_name=filename,
                max_age=0,
            )
        except requests.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else 503
            if status == 404:
                return jsonify({"error": "not_found"}), 404
            logger.exception("File download failed")
            return jsonify({"error": "storage_read_failed"}), 503
        except (ValueError, RuntimeError, requests.RequestException) as exc:
            logger.exception("File download failed")
            return jsonify({"error": str(exc)}), 400 if isinstance(exc, ValueError) else 503

    @app.errorhandler(413)
    def file_too_large(_error):
        return jsonify({"error": "file_too_large_max_16_mb"}), 413

    @app.put("/v1/files/length")
    def update_length():
        body = request.get_json(silent=True) or {}
        try:
            if store.set_file_length(body.get("path", ""), int(body.get("length", -1))):
                return jsonify({"status": "updated"})
            return jsonify({"error": "not_found"}), 404
        except (ValueError, TypeError) as exc:
            return jsonify({"error": str(exc)}), 400

    @app.post("/v1/chunks/locate")
    def locate():
        body = request.get_json(silent=True) or {}
        try:
            handle, replicas, _ = store.locate_or_allocate(body.get("path", ""), int(body.get("index", -1)))
            for replica in replicas:
                response = requests.post(replica["url"] + "/v1/internal/create",
                                         json={"handle": handle}, timeout=settings.request_timeout)
                response.raise_for_status()
            lease = store.get_lease(handle)
            return jsonify({"handle": handle, "replicas": replicas, "lease": lease,
                            "chunk_size": settings.chunk_size})
        except FileNotFoundError:
            return jsonify({"error": "file_not_found"}), 404
        except (ValueError, TypeError) as exc:
            return jsonify({"error": str(exc)}), 400
        except (RuntimeError, requests.RequestException) as exc:
            return jsonify({"error": str(exc)}), 503

    @app.get("/v1/leases/validate")
    def validate():
        try:
            valid = store.validate_lease(request.args.get("handle", ""),
                                         request.args.get("primary_id", ""),
                                         int(request.args.get("epoch", "-1")))
        except ValueError:
            valid = False
        return jsonify({"valid": valid}), (200 if valid else 409)

    @app.post("/v1/appends/reserve")
    def reserve():
        body = request.get_json(silent=True) or {}
        try:
            result = store.reserve_append(body.get("path", ""), body.get("request_id", ""),
                                          int(body.get("size", 0)), body.get("digest", ""),
                                          settings.chunk_size)
            return jsonify(result)
        except FileNotFoundError:
            return jsonify({"error": "file_not_found"}), 404
        except (ValueError, TypeError) as exc:
            return jsonify({"error": str(exc)}), 400

    @app.post("/v1/appends/complete")
    def complete():
        body = request.get_json(silent=True) or {}
        if store.complete_append(body.get("path", ""), body.get("request_id", "")):
            return jsonify({"status": "committed"})
        return jsonify({"error": "reservation_not_found"}), 404

    app.config["GFS_MAINTENANCE"] = True
    app.extensions["gfs_store"] = store
    return app


def repair_once(store, settings):
    repaired = 0
    for item in store.under_replicated_chunks():
        try:
            response = requests.post(item["target"]["url"] + "/v1/internal/replicate",
                json={"handle": item["handle"], "source_url": item["source"]["url"]},
                timeout=settings.request_timeout * 3)
            response.raise_for_status()
            store.add_replica(item["handle"], item["target"]["server_id"])
            repaired += 1
        except requests.RequestException:
            logger.exception("Replica repair failed for %s", item["handle"])
    return repaired


def maintenance_loop(app):
    settings, store = app.config["GFS_SETTINGS"], app.extensions["gfs_store"]
    while True:
        try:
            store.expire_servers(settings.failure_timeout)
            repair_once(store, settings)
        except Exception:
            logger.exception("Maintenance cycle failed")
        time.sleep(settings.heartbeat_interval)


def run_master():
    import os
    logging.basicConfig(level=os.getenv("GFS_LOG_LEVEL", "INFO"))
    settings = Settings.from_env()
    app = create_master_app(settings)
    threading.Thread(target=maintenance_loop, args=(app,), daemon=True).start()
    app.run(host=settings.master_host, port=settings.master_port, threaded=True, use_reloader=False)


if __name__ == "__main__":
    run_master()
