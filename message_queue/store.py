"""Persistence: atomic JSON snapshots on disk plus an in-memory store."""
import json
import os
import tempfile

from .errors import PersistenceError

SNAPSHOT_VERSION = 1


class MemoryStore:
    def __init__(self):
        self._data = None

    def save(self, state):
        self._data = json.loads(json.dumps(state))
        return {"bytes": len(json.dumps(state)), "store": "memory"}

    def load(self):
        if self._data is None:
            raise PersistenceError("no snapshot has been saved")
        return json.loads(json.dumps(self._data))

    def exists(self):
        return self._data is not None


class JsonFileStore:
    """Writes via a temp file + os.replace so a crash cannot tear a snapshot."""

    def __init__(self, path):
        self.path = str(path)

    def save(self, state):
        payload = {"snapshot_version": SNAPSHOT_VERSION, "state": state}
        text = json.dumps(payload, ensure_ascii=False, sort_keys=True)
        directory = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(directory, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=directory, suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(text)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, self.path)
        except OSError as exc:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise PersistenceError(f"could not save snapshot: {exc}") from exc
        return {"path": self.path, "bytes": len(text.encode("utf-8"))}

    def load(self):
        if not os.path.exists(self.path):
            raise PersistenceError(f"snapshot not found: {self.path}")
        try:
            with open(self.path, encoding="utf-8") as fh:
                payload = json.load(fh)
        except (OSError, ValueError) as exc:
            raise PersistenceError(f"could not load snapshot: {exc}") from exc
        if payload.get("snapshot_version") != SNAPSHOT_VERSION:
            raise PersistenceError(
                f"unsupported snapshot version {payload.get('snapshot_version')}")
        return payload["state"]

    def exists(self):
        return os.path.exists(self.path)
