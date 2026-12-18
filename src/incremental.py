"""Local manifest and idempotent batch publication primitives."""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from typing import Any, Callable, Mapping


class BatchConflictError(RuntimeError):
    """A batch ID was reused with different source content."""


class BatchAlreadyComplete(RuntimeError):
    """The requested batch has already been published successfully."""


def fingerprint_source(source: str | Path) -> str:
    """Return a deterministic SHA-256 fingerprint of files under source."""
    root = Path(source).expanduser().resolve()
    digest = hashlib.sha256()
    if root.is_file():
        digest.update(root.name.encode()); digest.update(root.read_bytes())
    elif root.is_dir():
        for path in sorted(p for p in root.rglob("*") if p.is_file()):
            digest.update(str(path.relative_to(root)).replace("\\", "/").encode())
            digest.update(path.read_bytes())
    else:
        raise FileNotFoundError(root)
    return digest.hexdigest()


class BatchManifest:
    """Atomic JSON manifest for local batch lifecycle state."""
    def __init__(self, path: str | Path):
        self.path = Path(path).expanduser().resolve(); self.path.parent.mkdir(parents=True, exist_ok=True)

    def _read(self) -> dict[str, Any]:
        return json.loads(self.path.read_text(encoding="utf-8")) if self.path.is_file() else {"version": 1, "batches": {}}

    def _write(self, value: dict[str, Any]) -> None:
        staged = self.path.with_suffix(self.path.suffix + ".tmp")
        staged.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        staged.replace(self.path)

    def get(self, batch_id: str) -> dict[str, Any] | None:
        return self._read()["batches"].get(batch_id)

    def begin(self, batch_id: str, source: str | Path) -> dict[str, Any]:
        value = self._read(); fingerprint = fingerprint_source(source); existing = value["batches"].get(batch_id)
        if existing and existing.get("source_fingerprint") != fingerprint:
            raise BatchConflictError(f"Batch ID {batch_id} conflicts with its recorded source fingerprint")
        if existing and existing.get("status") == "success":
            raise BatchAlreadyComplete(f"Batch {batch_id} is already complete")
        entry = {"batch_id": batch_id, "source_fingerprint": fingerprint, "status": "running", "started_at": datetime.now(timezone.utc).isoformat()}
        value["batches"][batch_id] = entry; self._write(value); return entry

    def finish(self, batch_id: str, *, success: bool, output: str | Path | None = None, error: str | None = None) -> dict[str, Any]:
        value = self._read(); entry = value["batches"].get(batch_id)
        if not entry: raise KeyError(batch_id)
        entry.update(status="success" if success else "failed", completed_at=datetime.now(timezone.utc).isoformat())
        if output is not None: entry["output"] = str(output)
        if error: entry["error"] = error
        self._write(value); return entry


def run_incremental(manifest: BatchManifest, batch_id: str, source: str | Path, publish: Callable[[], str | Path], *, validate: Callable[[str | Path], None] | None = None) -> dict[str, Any]:
    """Stage, validate, and publish one batch; failed batches remain retryable."""
    entry = manifest.begin(batch_id, source)
    try:
        output = publish()
        if validate: validate(output)
        return manifest.finish(batch_id, success=True, output=output)
    except Exception as exc:
        manifest.finish(batch_id, success=False, error=str(exc))
        raise
