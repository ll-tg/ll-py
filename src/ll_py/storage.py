from __future__ import annotations

import marshal
import os
from pathlib import Path
from typing import Any, Protocol


class Store(Protocol):
    """Application-owned storage boundary used for small durable runtime values."""

    def get(self, key: str) -> Any: ...
    def set(self, key: str, value: Any) -> None: ...
    def delete(self, key: str) -> None: ...


class FileStore:
    """Small marshal-encoded store suitable for runtime metadata."""

    def __init__(self, path: str):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def _read(self) -> dict[str, Any]:
        try:
            with self.path.open("rb") as handle:
                data = marshal.load(handle)
            if not isinstance(data, dict):
                raise ValueError("store contents must be a mapping")
            return data
        except FileNotFoundError:
            return {}

    def get(self, key: str) -> Any:
        return self._read().get(key)

    def set(self, key: str, value: Any) -> None:
        data = self._read()
        data[key] = value
        temporary = self.path.with_suffix(self.path.suffix + ".tmp")
        with temporary.open("wb") as handle:
            marshal.dump(data, handle)
        os.replace(temporary, self.path)

    def delete(self, key: str) -> None:
        data = self._read()
        if key in data:
            del data[key]
            temporary = self.path.with_suffix(self.path.suffix + ".tmp")
            with temporary.open("wb") as handle:
                marshal.dump(data, handle)
            os.replace(temporary, self.path)
