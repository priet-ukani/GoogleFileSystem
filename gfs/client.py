import hashlib
import uuid

import requests

from gfs.codec import encode_bytes
from gfs.settings import Settings


class GFSClient:
    """Client API for the educational GFS service."""

    def __init__(self, master_url: str | None = None, settings: Settings | None = None):
        self.settings = settings or Settings.from_env()
        self.master_url = (master_url or self.settings.master_url).rstrip("/")
        self.session = requests.Session()

    def _request(self, method: str, path: str, **kwargs):
        response = self.session.request(
            method, self.master_url + path, timeout=self.settings.request_timeout, **kwargs
        )
        response.raise_for_status()
        return response

    def create(self, path: str) -> bool:
        try:
            self._request("POST", "/v1/files", json={"path": path})
            return True
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == 409:
                return False
            raise

    def ls(self, prefix: str = "/"):
        return self._request("GET", "/v1/files", params={"prefix": prefix}).json()["files"]

    def get_file_info(self, path: str):
        return self._request("GET", "/v1/files/info", params={"path": path}).json()

    def _locate(self, path: str, index: int):
        return self._request(
            "POST", "/v1/chunks/locate", json={"path": path, "index": index}
        ).json()

    def _write_part(self, path: str, index: int, kind: str, offset: int,
                    payload: bytes, operation_id: str):
        location = self._locate(path, index)
        lease = location["lease"]
        body = {
            "handle": location["handle"], "lease_epoch": lease["epoch"],
            "kind": kind, "offset": offset, "data": encode_bytes(payload),
            "operation_id": operation_id, "replicas": location["replicas"],
        }
        response = requests.post(
            lease["primary_url"].rstrip("/") + "/v1/chunks/write",
            json=body, timeout=self.settings.request_timeout * 2,
        )
        response.raise_for_status()
        return response.json()

    def write(self, path: str, data: bytes | str, offset: int = 0) -> bool:
        payload = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        if offset < 0:
            raise ValueError("offset must be non-negative")
        cursor = 0
        chunk_size = self.settings.chunk_size
        while cursor < len(payload):
            absolute = offset + cursor
            index, chunk_offset = divmod(absolute, chunk_size)
            size = min(len(payload) - cursor, chunk_size - chunk_offset)
            part = payload[cursor:cursor + size]
            self._write_part(path, index, "write", chunk_offset, part, uuid.uuid4().hex)
            cursor += size
        if payload:
            self._request(
                "PUT", "/v1/files/length",
                json={"path": path, "length": offset + len(payload)},
            )
        return True

    def append(self, path: str, data: bytes | str, request_id: str | None = None) -> int:
        payload = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        if not payload:
            return int(self.get_file_info(path)["length"])
        request_id = request_id or uuid.uuid4().hex
        digest = hashlib.sha256(payload).hexdigest()
        reservation = self._request(
            "POST", "/v1/appends/reserve",
            json={
                "path": path, "request_id": request_id,
                "size": len(payload), "digest": digest,
            },
        ).json()
        start = int(reservation["offset"])
        cursor = 0
        chunk_size = self.settings.chunk_size
        while cursor < len(payload):
            absolute = start + cursor
            index, chunk_offset = divmod(absolute, chunk_size)
            size = min(len(payload) - cursor, chunk_size - chunk_offset)
            part = payload[cursor:cursor + size]
            operation_id = f"{request_id}:{cursor}:{size}"
            self._write_part(path, index, "append", chunk_offset, part, operation_id)
            cursor += size
        self._request(
            "POST", "/v1/appends/complete",
            json={"path": path, "request_id": request_id},
        )
        return start

    def read(self, path: str, offset: int = 0, length: int = -1) -> bytes:
        file_length = int(self.get_file_info(path)["length"])
        if offset < 0 or length < -1:
            raise ValueError("offset must be non-negative; length must be -1 or greater")
        if offset >= file_length or length == 0:
            return b""
        end = file_length if length == -1 else min(file_length, offset + length)
        cursor = offset
        result = bytearray()
        chunk_size = self.settings.chunk_size
        while cursor < end:
            index, chunk_offset = divmod(cursor, chunk_size)
            size = min(end - cursor, chunk_size - chunk_offset)
            location = self._locate(path, index)
            urls = [location["lease"]["primary_url"]]
            urls.extend(
                replica["url"] for replica in location["replicas"]
                if replica["url"] not in urls
            )
            errors = []
            data = None
            for url in urls:
                try:
                    response = requests.get(
                        url.rstrip("/") + f"/v1/chunks/{location['handle']}",
                        timeout=self.settings.request_timeout,
                    )
                    response.raise_for_status()
                    import base64
                    data = base64.b64decode(response.json()["data"], validate=True)
                    break
                except (requests.RequestException, ValueError) as exc:
                    errors.append(str(exc))
            if data is None:
                raise RuntimeError("all replicas failed: " + "; ".join(errors))
            if len(data) < chunk_offset + size:
                raise RuntimeError(f"replica returned truncated chunk {index}")
            result.extend(data[chunk_offset:chunk_offset + size])
            cursor += size
        return bytes(result)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="GFS command-line client")
    parser.add_argument("--master", default=None)
    args = parser.parse_args()
    client = GFSClient(args.master)
    print("Commands: create PATH | ls [PREFIX] | write PATH TEXT | append PATH TEXT | read PATH | exit")
    while True:
        try:
            command = input("gfs> ").strip()
            if command == "exit":
                break
            action, _, rest = command.partition(" ")
            if action == "create":
                print("created" if client.create(rest) else "already exists")
            elif action == "ls":
                print("\n".join(client.ls(rest or "/")))
            elif action in {"write", "append"}:
                path, _, payload = rest.partition(" ")
                if action == "write":
                    client.write(path, payload)
                    print("written")
                else:
                    print(f"appended at offset {client.append(path, payload)}")
            elif action == "read":
                print(client.read(rest).decode("utf-8", errors="replace"))
            else:
                print("unknown command")
        except (requests.RequestException, RuntimeError, ValueError, KeyError) as exc:
            print(f"error: {exc}")
