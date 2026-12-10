import hashlib
import uuid

import requests

from gfs.codec import encode_bytes
from gfs.settings import Settings


class GFSClient:
    """Client for the educational GFS service."""

    def __init__(self, master_url: str | None = None, settings: Settings | None = None):
        self.settings = settings or Settings.from_env()
        self.master_url = (master_url or self.settings.master_url).rstrip("/")
        self.session = requests.Session()

    def _request(self, method: str, path: str, **kwargs):
        response = self.session.request(
            method, self.master_url + path,
            timeout=self.settings.request_timeout, **kwargs,
        )
        response.raise_for_status()
        return response

    def create(self, path: str) -> bool:
        try:
            response = self._request("POST", "/v1/files", json={"path": path})
            return response.status_code == 201
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == 409:
                return False
            raise

    def ls(self, prefix: str = "/"):
        return self._request("GET", "/v1/files", params={"prefix": prefix}).json()["files"]

    def get_file_info(self, path: str):
        return self._request("GET", "/v1/files/info", params={"path": path}).json()

    def _locate(self, path: str, chunk_index: int):
        return self._request(
            "POST", "/v1/chunks/locate",
            json={"path": path, "index": chunk_index},
        ).json()

    def _write_part(self, path: str, chunk_index: int, kind: str, offset: int, payload: bytes,
                    operation_id: str):
        location = self._locate(path, chunk_index)
        lease = location["lease"]
        body = {
            "handle": location["handle"],
            "lease_epoch": lease["epoch"],
            "kind": kind,
            "offset": offset,
            "data": encode_bytes(payload),
            "operation_id": operation_id,
            "replicas": [replica["url"] for replica in location["replicas"]],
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
        if not payload:
            return True
        chunk_size = self.settings.chunk_size
        cursor = 0
        while cursor < len(payload):
            absolute = offset + cursor
            chunk_index = absolute // chunk_size
            chunk_offset = absolute % chunk_size
            size = min(len(payload) - cursor, chunk_size - chunk_offset)
            part = payload[cursor:cursor + size]
            self._write_part(
                path, chunk_index, "write", chunk_offset, part, uuid.uuid4().hex
            )
            cursor += size
        new_length = offset + len(payload)
        self._request("PUT", "/v1/files/length", json={"path": path, "length": new_length})
        return True

    def append(self, path: str, data: bytes | str, request_id: str | None = None) -> int:
        payload = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        if not payload:
            return int(self.get_file_info(path)["length"])
        request_id = request_id or uuid.uuid4().hex
        chunk_size = self.settings.chunk_size
        cursor = 0
        start = None
        while cursor < len(payload):
            info = self.get_file_info(path)
            logical_end = int(info["length"])
            if cursor:
                logical_end = max(logical_end, start + cursor)
            chunk_offset = logical_end % chunk_size
            size = min(len(payload) - cursor, chunk_size - chunk_offset)
            part = payload[cursor:cursor + size]
            part_id = f"{request_id}:{cursor}:{size}"
            digest = hashlib.sha256(part).hexdigest()
            reservation = self._request(
                "POST", "/v1/appends/reserve",
                json={
                    "path": path, "request_id": part_id,
                    "size": len(part), "digest": digest,
                },
            ).json()
            part_offset = int(reservation["offset"])
            if start is None:
                start = part_offset
            # If a prior reservation is pending, its end is the next append position.
            chunk_index, chunk_offset = divmod(part_offset, chunk_size)
            self._write_part(path, chunk_index, "append", chunk_offset, part, part_id)
            self._request(
                "POST", "/v1/appends/complete",
                json={"path": path, "request_id": part_id},
            )
            cursor += size
        return int(start)

    def read(self, path: str, offset: int = 0, length: int = -1) -> bytes:
        info = self.get_file_info(path)
        file_length = int(info["length"])
        if offset < 0 or length < -1:
            raise ValueError("offset must be non-negative and length must be -1 or non-negative")
        if offset >= file_length or length == 0:
            return b""
        end = file_length if length == -1 else min(file_length, offset + length)
        chunk_size = self.settings.chunk_size
        result = bytearray()
        cursor = offset
        while cursor < end:
            chunk_index = cursor // chunk_size
            chunk_offset = cursor % chunk_size
            size = min(end - cursor, chunk_size - chunk_offset)
            location = self._locate(path, chunk_index)
            errors = []
            urls = [location["lease"]["primary_url"]]
            urls.extend(r["url"] for r in location["replicas"] if r["url"] not in urls)
            read_data = None
            for url in urls:
                try:
                    response = requests.get(
                        url.rstrip("/") + f"/v1/chunks/{location['handle']}",
                        timeout=self.settings.request_timeout,
                    )
                    if response.status_code == 200:
                        import base64
                        read_data = base64.b64decode(response.json()["data"], validate=True)
                        break
                    errors.append(f"{url}: HTTP {response.status_code}")
                except (requests.RequestException, ValueError) as exc:
                    errors.append(str(exc))
            if read_data is None:
                raise RuntimeError("all chunk replicas failed: " + "; ".join(errors))
            if len(read_data) < chunk_offset + size:
                raise RuntimeError(f"replica returned truncated chunk {chunk_index}")
            result.extend(read_data[chunk_offset:chunk_offset + size])
            cursor += size
        return bytes(result)


def main():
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


if __name__ == "__main__":
    main()
