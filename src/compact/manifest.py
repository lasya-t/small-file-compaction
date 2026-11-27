"""The table's list of live files. Writers change it with one atomic file replace; readers trust only it."""
from __future__ import annotations

import json
import os
from pathlib import Path


class Manifest:
    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.path = self.root / "_manifest.json"

    def load(self) -> dict[str, list[str]]:
        return json.loads(self.path.read_text()) if self.path.exists() else {}

    def _save(self, m: dict) -> None:
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(m))
        os.replace(tmp, self.path)

    def add(self, partition: str, files: list[str]) -> None:
        m = self.load()
        m.setdefault(partition, []).extend(files)
        self._save(m)

    def swap(self, partition: str, new_files: list[str]) -> None:
        m = self.load()
        m[partition] = new_files
        self._save(m)

    def files(self) -> list[str]:
        return [str(self.root / f) for fs in self.load().values() for f in fs]
