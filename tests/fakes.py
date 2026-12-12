from __future__ import annotations

import csv
import io
from collections.abc import Iterable, Iterator

from taxi_pipeline.ingest.soda import SODA_COLUMNS


def make_csv(rows: int, *, header: Iterable[str] = SODA_COLUMNS, start: int = 0) -> str:
    out = io.StringIO()
    writer = csv.writer(out, quoting=csv.QUOTE_ALL, lineterminator="\n")
    columns = list(header)
    writer.writerow(columns)
    for i in range(start, start + rows):
        writer.writerow([f"trip-{i:06d}"] + [""] * (len(columns) - 1))
    return out.getvalue()


class FakeResponse:
    def __init__(self, status_code: int = 200, text: str = "", headers: dict | None = None):
        self.status_code = status_code
        self.text = text
        self.headers = headers or {}
        self.encoding = None


class FakeSession:
    def __init__(self, script: Iterable[FakeResponse | Exception]):
        self.script = list(script)
        self.calls: list[dict] = []
        self.headers: dict[str, str] = {}

    def get(self, url: str, params: dict, timeout: float) -> FakeResponse:
        self.calls.append({"url": url, "params": dict(params), "timeout": timeout})
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


class InMemoryStore:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put_bytes(self, key: str, data: bytes, content_type: str = "") -> None:
        self.objects[key] = data

    def get_bytes(self, key: str) -> bytes:
        return self.objects[key]

    def exists(self, key: str) -> bool:
        return key in self.objects

    def list_keys(self, prefix: str) -> Iterator[str]:
        yield from sorted(k for k in self.objects if k.startswith(prefix))

    def delete_keys(self, keys: Iterable[str]) -> int:
        keys = list(keys)
        for key in keys:
            del self.objects[key]
        return len(keys)
