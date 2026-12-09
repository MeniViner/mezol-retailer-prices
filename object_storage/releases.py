"""Content-addressed release contract and reachability-aware maintenance."""

import json
import re
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from pathlib import PurePosixPath
from time import monotonic, time
from uuid import uuid4

from .backends import (
    MAX_OBJECT,
    Conflict,
    IntegrityError,
    StorageError,
    UncertainWrite,
    sha256,
)

KINDS = frozenset({"raw", "normalized", "serving", "manifests", "history"})
MAX_STATE = 1_000_000
MAX_MANIFEST = 8_000_000
OBJECT_OVERHEAD = 1024  # Allowance for metadata and keys, not a provider billing formula.
DAY = 86_400


def encode(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()


def decode(body, name):
    def unique(pairs):
        values = dict(pairs)
        if len(values) != len(pairs):
            raise IntegrityError(f"Duplicate key in {name}")
        return values

    try:
        return json.loads(body.decode("utf-8"), object_pairs_hook=unique)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise IntegrityError(f"Invalid JSON in {name}") from exc


def digest(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def nonce(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{32}", value) is not None


def logical_path(value):
    if not isinstance(value, str) or len(value.encode("utf-8", "surrogatepass")) > 1024:
        return False
    if any(ord(char) < 32 or char == "\\" or 0xD800 <= ord(char) <= 0xDFFF for char in value):
        return False
    path = PurePosixPath(value)
    return (
        not path.is_absolute()
        and len(path.parts) >= 2
        and path.parts[0] in KINDS
        and ".." not in path.parts
        and path.as_posix() == value
    )


def read_source(source):
    if isinstance(source, bytes):
        body = source
    else:
        with source.open("rb") as file:
            body = file.read(MAX_OBJECT + 1)
    if len(body) > MAX_OBJECT:
        raise IntegrityError(f"A release object exceeds {MAX_OBJECT:,} bytes")
    return body


@dataclass(frozen=True)
class ObjectRef:
    sha256: str
    size: int


@dataclass(frozen=True)
class Release:
    id: str
    objects: dict[str, ObjectRef]


@dataclass
class State:
    current: str | None = None
    previous: str | None = None
    retired: dict[str, int] = field(default_factory=dict)
    owner: str | None = None
    revision: str | None = None

    @classmethod
    def parse(cls, data):
        keys = {"schema", "current", "previous", "retired", "owner", "revision"}
        if not isinstance(data, dict) or set(data) != keys or type(data["schema"]) is not int or data["schema"] != 1:
            raise IntegrityError("Unsupported release state")
        state = cls(**{key: data[key] for key in keys - {"schema"}})
        roots = [ref for ref in (state.current, state.previous) if ref is not None]
        if not all(digest(ref) for ref in roots):
            raise IntegrityError("Invalid current or previous release ID")
        if len(set(roots)) != len(roots) or (state.previous and not state.current):
            raise IntegrityError("Invalid current and previous releases")
        if not nonce(state.revision) or (state.owner is not None and not nonce(state.owner)):
            raise IntegrityError("Invalid state revision or owner")
        if not isinstance(state.retired, dict) or any(
            not digest(ref) or type(when) is not int or when < 0 or ref in roots
            for ref, when in state.retired.items()
        ):
            raise IntegrityError("Invalid retired releases")
        return state

    def body(self):
        body = encode({"schema": 1, **vars(self)})
        if len(body) > MAX_STATE:
            raise StorageError("Release state limit exceeded. Run a GC plan.")
        return body


class Repository:
    def __init__(self, store, namespace, *, retention_days=7, orphan_days=2, clock=time):
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", namespace):
            raise ValueError("Invalid namespace")
        if any(type(days) is not int or not 1 <= days <= 3650 for days in (retention_days, orphan_days)):
            raise ValueError("Retention and orphan grace must be integer days in [1, 3650]")
        self.store = store
        self.prefix = f"mezol/v1/namespaces/{namespace}/"
        self.state_key = self.prefix + "state.json"
        self.retention = retention_days * DAY
        self.orphan_age = orphan_days * DAY
        self.clock = clock

    def _blob(self, checksum):
        return f"{self.prefix}blobs/sha256/{checksum[:2]}/{checksum}"

    def _manifest(self, release):
        return f"{self.prefix}releases/sha256/{release}.json"

    def _state(self, serving=False):
        record = self.store.get(self.state_key, MAX_STATE, serving=serving)
        if record is None:
            return State(), None
        body, token = record
        return State.parse(decode(body, "state")), token

    def _read_release(self, release, serving=False):
        result = self.store.get(self._manifest(release), MAX_MANIFEST, serving=serving)
        if result is None or sha256(result[0]) != release:
            raise IntegrityError(f"Release manifest missing or corrupt: {release}")
        data = decode(result[0], "release")
        if (
            not isinstance(data, dict) or set(data) != {"schema", "objects"}
            or type(data["schema"]) is not int or data["schema"] != 1
            or not isinstance(data["objects"], dict) or not data["objects"]
        ):
            raise IntegrityError(f"Invalid release manifest: {release}")
        objects = {}
        sizes = {}
        for name, ref in data["objects"].items():
            if (
                not logical_path(name) or not isinstance(ref, dict) or set(ref) != {"sha256", "size"}
                or not digest(ref["sha256"]) or type(ref["size"]) is not int
                or not 0 <= ref["size"] <= MAX_OBJECT
                or sizes.setdefault(ref["sha256"], ref["size"]) != ref["size"]
            ):
                raise IntegrityError(f"Invalid object reference: {name!r}")
            objects[name] = ObjectRef(**ref)
        return Release(release, objects)

    def open_release(self, *, previous=False, serving=True):
        state, _ = self._state(serving=serving)
        release = state.previous if previous else state.current
        if release is None:
            raise StorageError("No requested release")
        return self._read_release(release, serving=serving)

    def serving_cursor(self, *, clock=monotonic):
        """Create a sequential reader that always checks the live, metered pointer."""
        loaded = None
        verified_until = 0.0

        def current():
            nonlocal loaded, verified_until
            state, _ = self._state(serving=True)
            if state.current is None:
                raise StorageError("No current release")
            now = clock()
            if loaded is None or loaded.id != state.current or now >= verified_until:
                verified = self._read_release(state.current, serving=True)
                loaded, verified_until = verified, now + 30
            return loaded

        return current

    def _read_blob(self, ref, serving):
        result = self.store.get(self._blob(ref.sha256), ref.size, serving=serving)
        if result is None or len(result[0]) != ref.size or sha256(result[0]) != ref.sha256:
            raise IntegrityError(f"Object missing or corrupt: {ref.sha256}")
        return result[0]

    def read_entry(self, release, name, *, serving=True):
        ref = release.objects[name]
        if not digest(ref.sha256) or type(ref.size) is not int or not 0 <= ref.size <= MAX_OBJECT:
            raise IntegrityError("Invalid object reference")
        return self._read_blob(ref, serving=serving)

    def _verify(self, release, verified):
        for ref in release.objects.values():
            key = (ref.sha256, ref.size)
            if key not in verified:
                self._read_blob(ref, serving=False)
                verified.add(key)

    def _set_state(self, state, token, *, reserved_day=None):
        state.revision = uuid4().hex
        return self.store.put(self.state_key, state.body(), token, reserved_day=reserved_day)

    @contextmanager
    def _transaction(self, snapshot=None):
        state, token = snapshot if snapshot is not None else self._state()
        if state.owner:
            raise Conflict(f"Namespace has an active or unresolved mutation: {state.owner}")
        owner = uuid4().hex
        reserved = self.store.budget.admit(class_a=2)
        locked = replace(state, owner=owner, retired=dict(state.retired))
        # State and ownership share one CAS. Readers can still use its current release.
        token = self._set_state(locked, token, reserved_day=reserved)
        try:
            yield locked
        except UncertainWrite:
            # Fail closed. A request may still be in flight after a timeout.
            raise
        except Exception:
            self._set_state(replace(state, owner=None), token, reserved_day=reserved)
            raise
        else:
            self._set_state(replace(locked, owner=None), token, reserved_day=reserved)

    def recover(self, expected_owner):
        """Clear an abandoned owner only after the caller has quiesced all its requests."""
        state, token = self._state()
        if not nonce(expected_owner) or state.owner != expected_owner:
            raise Conflict("The expected abandoned owner no longer matches")
        self._set_state(replace(state, owner=None), token)

    def _candidate(self, files):
        if not files:
            raise ValueError("A release must contain at least one file")
        refs = {}
        by_digest = {}
        for name, source in sorted(files.items()):
            if not logical_path(name):
                raise ValueError(f"Invalid logical path: {name!r}")
            body = read_source(source)
            checksum = sha256(body)
            refs[name] = ObjectRef(checksum, len(body))
            by_digest.setdefault(checksum, source)
        manifest = encode({"schema": 1, "objects": {name: vars(ref) for name, ref in refs.items()}})
        if len(manifest) > MAX_MANIFEST:
            raise ValueError("Release manifest is too large")
        return Release(sha256(manifest), refs), manifest, by_digest

    def _admission(self, inventory, release, manifest):
        candidates = {self._blob(ref.sha256): ref.size for ref in release.objects.values()}
        candidates[self._manifest(release.id)] = len(manifest)
        existing = sum(obj.size for obj in inventory.values())
        missing = {key: size for key, size in candidates.items() if key not in inventory}
        for key in candidates.keys() & inventory.keys():
            if inventory[key].size != candidates[key]:
                raise IntegrityError(f"Object size mismatch: {key}")
        state_size = inventory[self.state_key].size if self.state_key in inventory else 0
        projected = existing - state_size + sum(missing.values())
        # Reserve the maximum state growth, and per-key metadata headroom.
        peak = projected + MAX_STATE + OBJECT_OVERHEAD * (len(inventory) + len(missing) + (not state_size))
        return existing, missing, peak

    def _advance(self, state, release):
        if state.previous and state.previous != release:
            state.retired[state.previous] = int(self.clock())
        state.previous, state.current = state.current, release
        state.retired.pop(release, None)

    def publish(self, files, *, apply=False, expected_current=None):
        """Use an empty expected revision to require an uninitialized namespace."""
        release, manifest, sources = self._candidate(files)
        snapshot = self._state()
        state, token = snapshot
        if expected_current is not None and state.current != (expected_current or None):
            raise Conflict("The expected active release has changed")
        if state.current == release.id and apply:
            self._verify(self._read_release(release.id), set())
            if self._state()[1] != token:
                raise Conflict("State changed during repeat verification")
            return {
                "release": release.id, "applied": True, "changed": False,
                "objects": len(release.objects), "uploaded_objects": 0, "uploaded_bytes": 0,
            }

        if apply and state.owner:
            raise Conflict(f"Namespace has an active or unresolved mutation: {state.owner}")
        inventory = self.store.inventory(self.prefix)
        existing, missing, peak = self._admission(inventory, release, manifest)
        report = {
            "release": release.id, "changed": state.current != release.id,
            "objects": len(release.objects), "existing_payload_bytes": existing,
            "new_object_count": len(missing), "new_payload_bytes": sum(missing.values()),
            "admission_peak_bytes": peak, "storage_limit_bytes": self.store.budget.limits.storage_bytes,
            "remaining_class_a_if_applied": 2 + len(missing),
            "candidate_verification_reads": len(set(release.objects.values())) + 1,
        }
        if not apply:
            return {**report, "applied": False}

        self.store.budget.check_storage(peak)
        self.store.budget.check_class_a(report["remaining_class_a_if_applied"])
        # Taking ownership against this exact state fences all intervening mutations
        # by other publishers or GC, so the admission inventory is still valid.
        with self._transaction(snapshot) as locked:
            self._advance(locked, release.id)
            locked.body()
            verified = set()
            if locked.previous:
                self._verify(self._read_release(locked.previous), verified)
            for ref in set(release.objects.values()):
                key = self._blob(ref.sha256)
                if key in missing:
                    body = read_source(sources[ref.sha256])
                    if len(body) != ref.size or sha256(body) != ref.sha256:
                        raise IntegrityError(f"Input changed after hashing: {ref.sha256}")
                    self.store.put(key, body)
                if (ref.sha256, ref.size) not in verified:
                    self._read_blob(ref, serving=False)
            key = self._manifest(release.id)
            if key in missing:
                self.store.put(key, manifest)
            self._read_release(release.id)
        return {
            **report, "applied": True, "uploaded_objects": len(missing),
            "uploaded_bytes": sum(missing.values()),
        }

    def rollback(self, expected_current):
        state, token = self._state()
        if not digest(expected_current) or state.current != expected_current:
            raise Conflict("The expected active release has changed")
        if state.previous is None:
            raise StorageError("No previous release available")
        with self._transaction((state, token)) as locked:
            target = self._read_release(locked.previous)
            verified = set()
            self._verify(target, verified)
            try:
                self._verify(self._read_release(locked.current), verified)
                previous = locked.current
            except IntegrityError:
                previous = None  # Damaged bytes cannot be a rollback target.
            locked.current, locked.previous = target.id, previous
        return {"current": target.id, "previous": previous}

    def status(self):
        state, _ = self._state()
        inventory = self.store.inventory(self.prefix)
        return {
            "state": vars(state),
            "objects": len(inventory),
            "payload_bytes": sum(obj.size for obj in inventory.values()),
            "usage_rolling_32_utc_days": self.store.budget.usage(),
        }

    def _gc_plan(self, state):
        inventory = self.store.inventory(self.prefix)
        now = self.clock()
        kept = {ref for ref, when in state.retired.items() if now - when < self.retention}
        roots = kept | {ref for ref in (state.current, state.previous) if ref is not None}
        protected = set()
        for ref in roots:
            protected.add(self._manifest(ref))
            release = self._read_release(ref)
            for obj in release.objects.values():
                key = self._blob(obj.sha256)
                if key not in inventory or inventory[key].size != obj.size:
                    raise IntegrityError(f"Referenced blob missing or the wrong size: {obj.sha256}")
                protected.add(key)

        # Match complete managed key formats. Unknown keys are never deleted.
        managed = re.compile(r"(?:releases/sha256/[a-f0-9]{64}\.json|blobs/sha256/([a-f0-9]{2})/\1[a-f0-9]{62})")
        candidates = [
            obj for key, obj in sorted(inventory.items())
            if key not in protected and now - obj.modified >= self.orphan_age
            and managed.fullmatch(key[len(self.prefix):])
        ]
        return candidates, kept

    def gc(self, *, apply=False):
        if apply:
            with self._transaction() as locked:
                candidates, kept = self._gc_plan(locked)
                for obj in candidates:
                    self.store.delete(obj.key)
                locked.retired = {ref: locked.retired[ref] for ref in kept}
        else:
            state, _ = self._state()
            candidates, _ = self._gc_plan(state)
        return {
            "applied": apply, "candidate_objects": len(candidates),
            "candidate_bytes": sum(obj.size for obj in candidates),
            "keys": [obj.key for obj in candidates],
        }
