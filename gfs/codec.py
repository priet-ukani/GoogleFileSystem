import base64
import hashlib
import json
from typing import Any


def encode_bytes(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def decode_bytes(data: str) -> bytes:
    try:
        return base64.b64decode(data.encode("ascii"), validate=True)
    except (ValueError, UnicodeEncodeError) as exc:
        raise ValueError("data must be valid base64") from exc


def digest_operation(kind: str, offset: int, payload: bytes) -> str:
    h = hashlib.sha256()
    h.update(kind.encode("ascii"))
    h.update(str(offset).encode("ascii"))
    h.update(payload)
    return h.hexdigest()


def json_response(data: Any):
    return json.loads(json.dumps(data))
