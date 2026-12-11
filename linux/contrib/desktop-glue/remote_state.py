"""Atomic 0600 live voice-remote state and desktop hook persistence (stdlib-only)."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
import fcntl, json, math, os, sys, time, uuid
from pathlib import Path
from typing import TYPE_CHECKING, Callable, Iterator, Mapping, Sequence

DEFAULT_STATE_FILENAME = "openrayneo-remote.json"
DEFAULT_HOOKS_FILENAME = "openrayneo-hooks.json"
VALID_STATES: tuple[str, ...] = ("idle", "listening", "thinking", "tool", "streaming")
DEFAULT_HOOK_TTL_S = 600.0
MAX_DESKTOP_HOOKS = 8

_BOOT_ID_PATH = Path("/proc/sys/kernel/random/boot_id")
_PROC_ROOT = Path("/proc")
_DEAD_PROC_STATES = frozenset({"Z", "X", "x"})
_AGENT_ALIASES: dict[str, str] = {
    "antigravity": "agy", "agy": "agy",
    "claude": "claude", "claude code": "claude", "claude-code": "claude", "claude_code": "claude",
    "codex": "codex", "openai codex": "codex", "openai-codex": "codex",
    "gemini": "gemini", "gemini cli": "gemini", "gemini-cli": "gemini",
}
if TYPE_CHECKING:
    PathArg = str | os.PathLike[str] | None
    EnvMap = Mapping[str, str] | None
    IdentityFn = Callable[[int], tuple[str, int] | None]


def canonical_agent_name(name: str) -> str:
    """Normalize agent display or hook names to canonical supervisor identifiers."""
    cleaned = " ".join(str(name or "").strip().lower().split())
    if not cleaned:
        return ""
    return _AGENT_ALIASES.get(cleaned) or _AGENT_ALIASES.get(cleaned.split()[0], cleaned.split()[0])

def _resolve_path(env: EnvMap, explicit: PathArg, env_key: str, xdg_name: str, cache_name: str) -> Path:
    if explicit is not None:
        raw = os.fspath(explicit)
        if text := (raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)).strip():
            return Path(text).expanduser()
    active = os.environ if env is None else env
    if override := (active.get(env_key) or "").strip():
        return Path(override).expanduser()
    if xdg_runtime := (active.get("XDG_RUNTIME_DIR") or "").strip():
        return Path(xdg_runtime) / xdg_name
    home = (active.get("HOME") or "").strip()
    return (Path(home) if home else Path.home()) / ".cache" / "openrayneo" / cache_name

def state_file_path(env: EnvMap = None, explicit: PathArg = None) -> Path:
    """Resolve voice-remote state path: explicit > env > XDG_RUNTIME_DIR > ~/.cache."""
    return _resolve_path(env, explicit, "OPENRAYNEO_REMOTE_STATE", DEFAULT_STATE_FILENAME, "remote.json")

def hooks_file_path(env: EnvMap = None, explicit: PathArg = None) -> Path:
    """Resolve desktop hooks path: explicit > env > XDG_RUNTIME_DIR > ~/.cache."""
    return _resolve_path(env, explicit, "OPENRAYNEO_HOOKS_STATE", DEFAULT_HOOKS_FILENAME, "hooks.json")

def _valid_pid(pid: object) -> bool:
    return isinstance(pid, int) and not isinstance(pid, bool) and pid > 0

def _finite_float(raw: object) -> float | None:
    return float(raw) if isinstance(raw, (int, float)) and not isinstance(raw, bool) and math.isfinite(raw) else None


@dataclass(frozen=True)
class RemoteState:
    pid: int
    conversation_id: str = ""
    cwd: str = ""
    mode: str = ""
    state: str = "idle"
    active_tool: str = ""
    subagents: tuple[str, ...] = ()
    updated_at: float = 0.0
    owner_token: str = ""
    boot_id: str = ""
    start_ticks: int | None = None

    def __post_init__(self) -> None:
        if not _valid_pid(self.pid):
            raise ValueError(f"invalid pid: {self.pid!r}")
        if self.state not in VALID_STATES:
            raise ValueError(f"invalid remote state: {self.state!r}")
        if not isinstance(self.subagents, tuple):
            object.__setattr__(self, "subagents", tuple(str(s) for s in self.subagents if str(s)))

    @property
    def project(self) -> str:
        return Path(self.cwd.strip()).name or self.cwd.strip()

    @property
    def is_working(self) -> bool:
        return self.state != "idle"

    def to_dict(self) -> dict[str, object]:
        return {**asdict(self), "subagents": list(self.subagents)}

    @classmethod
    def from_dict(cls, data: object) -> RemoteState | None:
        if not isinstance(data, dict) or not _valid_pid(data.get("pid")):
            return None
        state_val = str(data.get("state") or "idle")
        if state_val not in VALID_STATES:
            return None
        raw_sub, raw_ticks = data.get("subagents"), data.get("start_ticks")
        sub = tuple(str(x) for x in raw_sub if str(x)) if isinstance(raw_sub, (list, tuple)) else ()
        ticks = raw_ticks if (isinstance(raw_ticks, int) and not isinstance(raw_ticks, bool) and raw_ticks >= 0) else None
        return cls(
            pid=data["pid"], conversation_id=str(data.get("conversation_id") or ""), cwd=str(data.get("cwd") or ""),
            mode=str(data.get("mode") or ""), state=state_val, active_tool=str(data.get("active_tool") or ""),
            subagents=sub, updated_at=_finite_float(data.get("updated_at")) or 0.0,
            owner_token=str(data.get("owner_token") or ""), boot_id=str(data.get("boot_id") or "").strip(), start_ticks=ticks,
        )

@dataclass(frozen=True)
class DesktopHookEntry:
    agent: str
    project: str
    status: str
    summary: str
    updated_at: float

    def to_dict(self) -> dict[str, object]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: object) -> DesktopHookEntry | None:
        if not isinstance(data, dict):
            return None
        agent, updated = canonical_agent_name(str(data.get("agent") or "")), _finite_float(data.get("updated_at"))
        if not agent or updated is None:
            return None
        return cls(
            agent=agent, project=str(data.get("project") or "").strip(),
            status=str(data.get("status") or "done").strip() or "done",
            summary=" ".join(str(data.get("summary") or "").split()), updated_at=updated,
        )


def _stat_fields(pid: int) -> tuple[list[str] | None, bool]:
    try:
        raw = (_PROC_ROOT / str(pid) / "stat").read_text(encoding="utf-8", errors="replace")
    except FileNotFoundError:
        return None, True
    except OSError:
        return None, False
    rparen = raw.rfind(")")
    return (raw[rparen + 1 :].split(), False) if rparen >= 0 else (None, False)

def process_identity(pid: int) -> tuple[str, int] | None:
    """Return Linux ``(boot_id, start_ticks)`` for a live non-zombie PID, or ``None``."""
    if not _valid_pid(pid):
        return None
    try:
        boot_id = _BOOT_ID_PATH.read_text(encoding="utf-8").strip()
        fields, _ = _stat_fields(pid)
        ticks = int(fields[19]) if (fields and len(fields) > 19 and fields[0] not in _DEAD_PROC_STATES) else -1
    except (OSError, ValueError):
        return None
    return (boot_id, ticks) if boot_id and ticks >= 0 else None

def is_pid_alive(pid: int) -> bool:
    """Return True iff ``pid`` is a live, non-zombie process."""
    if not _valid_pid(pid):
        return False
    try:
        os.kill(pid, 0)
    except PermissionError:
        pass
    except OSError:
        return False
    fields, not_found = _stat_fields(pid)
    return (not (_PROC_ROOT / "self").exists()) if not_found else not (fields and fields[0] in _DEAD_PROC_STATES)

def is_state_live(state: RemoteState, *, pid_alive: Callable[[int], bool] = is_pid_alive,
                  identity_fn: IdentityFn = process_identity, require_identity: bool | None = None) -> bool:
    """Verify ``state`` belongs to a live non-zombie process (fail-closed on Linux)."""
    must_verify = sys.platform.startswith("linux") if require_identity is None else bool(require_identity)
    if not pid_alive(state.pid):
        return False
    has_id = bool(state.boot_id) and state.start_ticks is not None
    if must_verify and not has_id:
        return False
    if must_verify or has_id:
        live = identity_fn(state.pid)
        return (not must_verify) if live is None else live == (state.boot_id, state.start_ticks)
    return True


def _ensure_parent_dir(target: Path) -> None:
    parent = target.parent
    if parent.exists():
        return
    missing, cur = [], parent
    while not cur.exists() and cur.parent != cur:
        missing.append(cur)
        cur = cur.parent
    for directory in reversed(missing):
        try:
            os.mkdir(directory, 0o700 if directory == parent else 0o755)
        except FileExistsError:
            continue
        if directory == parent:
            os.chmod(directory, 0o700)

@contextmanager
def _file_lock(target: Path, *, timeout_s: float | None = None) -> Iterator[None]:
    _ensure_parent_dir(target)
    fd = os.open(target.with_name(f"{target.name}.lock"), os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        os.fchmod(fd, 0o600)
        if timeout_s is None:
            fcntl.flock(fd, fcntl.LOCK_EX)
        else:
            deadline = time.monotonic() + max(0.0, float(timeout_s))
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("state file lock timed out") from None
                    time.sleep(min(0.01, max(0.0, deadline - time.monotonic())))
        try:
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)

def _read_json_file(target: Path) -> object | None:
    try:
        with os.fdopen(os.open(target, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)), "r", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return None

def _atomic_write_json(target: Path, payload: object) -> None:
    data = (json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
    tmp = target.with_name(f".{target.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            os.fchmod(handle.fileno(), 0o600)
            handle.write(data)
        os.replace(tmp, target)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def write_remote_state(state: RemoteState, path: PathArg = None, *, env: EnvMap = None,
                       expected_owner: tuple[int, str] | None = None, force_claim: bool = False,
                       skip_if_live: bool = False) -> bool:
    """Atomically write ``state`` under flock, honoring optional ownership/liveness guards."""
    target = state_file_path(env=env, explicit=path)
    with _file_lock(target):
        if skip_if_live:
            existing = RemoteState.from_dict(_read_json_file(target))
            if existing is not None and is_state_live(existing):
                return False
        if expected_owner is not None and not force_claim:
            existing = RemoteState.from_dict(_read_json_file(target))
            if existing is None or (existing.pid, existing.owner_token) != expected_owner:
                return False
        _atomic_write_json(target, state.to_dict())
        return True

def read_remote_state(path: PathArg = None, *, env: EnvMap = None, require_live: bool = True,
                      pid_alive: Callable[[int], bool] = is_pid_alive, identity_fn: IdentityFn = process_identity,
                      require_identity: bool | None = None) -> RemoteState | None:
    """Read and validate the live voice-remote state file, or ``None``."""
    state = RemoteState.from_dict(_read_json_file(state_file_path(env=env, explicit=path)))
    if state is None or (require_live and not is_state_live(
        state, pid_alive=pid_alive, identity_fn=identity_fn, require_identity=require_identity
    )):
        return None
    return state

def clear_remote_state(path: PathArg = None, *, env: EnvMap = None,
                       pid: int | None = None, owner_token: str | None = None,
                       timeout_s: float | None = None) -> bool:
    """Unlink the remote state file under flock only when it exists and owner matches."""
    target = state_file_path(env=env, explicit=path)
    if not (target.exists() or target.is_symlink()):
        return False
    with _file_lock(target, timeout_s=timeout_s):
        if not (target.exists() or target.is_symlink()):
            return False
        if pid is not None or owner_token is not None:
            cur = RemoteState.from_dict(_read_json_file(target))
            if cur is None or (pid is not None and cur.pid != pid) or (owner_token is not None and cur.owner_token != owner_token):
                return False
        target.unlink(missing_ok=True)
        return True


class RemoteStateTracker:
    """Owner-guarded live publisher for ``openrayneo-remote.json``."""

    def __init__(self, path: PathArg = None, *, env: EnvMap = None, cwd: str = "",
                 mode: str = "accept-edits", conversation_id: str = "", state: str = "idle",
                 pid: int | None = None, owner_token: str | None = None,
                 identity_fn: IdentityFn = process_identity, now_fn: Callable[[], float] = time.time,
                 claim_if_live: bool = True) -> None:
        self.path, self.pid = state_file_path(env=env, explicit=path), (os.getpid() if pid is None else int(pid))
        self.owner_token = owner_token or uuid.uuid4().hex
        self._now_fn, self._displaced, self._closed, self._cleaned = now_fn, False, False, False
        ident = identity_fn(self.pid)
        self.boot_id, self.start_ticks = (ident[0], ident[1]) if ident is not None else ("", None)
        self._current = RemoteState(
            pid=self.pid, conversation_id=str(conversation_id or ""), cwd=str(cwd or ""),
            mode=str(mode or ""), state=state, updated_at=float(self._now_fn()),
            owner_token=self.owner_token, boot_id=self.boot_id, start_ticks=self.start_ticks,
        )
        try:
            if not write_remote_state(self._current, self.path, force_claim=claim_if_live, skip_if_live=not claim_if_live):
                self._displaced = True
        except OSError:
            pass

    @property
    def displaced(self) -> bool: return self._displaced
    @property
    def current_state(self) -> RemoteState: return self._current

    def update(self, state: str | None = None, *, conversation_id: str | None = None,
               cwd: str | None = None, mode: str | None = None,
               active_tool: str | None = None, subagents: Sequence[str] | None = None) -> bool:
        """Atomically update the owned state file; permanent no-op once displaced."""
        if self._closed or self._displaced:
            return False
        changes: dict[str, object] = {"updated_at": float(self._now_fn())}
        if state is not None:
            changes["state"] = state
            if state == "idle":
                changes.update(active_tool="", subagents=())
        for k, v in (("conversation_id", conversation_id), ("cwd", cwd), ("mode", mode), ("active_tool", active_tool)):
            if v is not None:
                changes[k] = str(v)
        if subagents is not None:
            changes["subagents"] = tuple(str(s) for s in subagents if str(s))
        candidate = replace(self._current, **changes)
        try:
            if not write_remote_state(candidate, self.path, expected_owner=(self.pid, self.owner_token), force_claim=False):
                self._displaced = True
                return False
        except OSError:
            self._current = candidate
            return False
        self._current = candidate
        return True

    def close(self, *, timeout_s: float | None = None) -> bool:
        """Remove the state file only if this tracker still owns it."""
        self._closed = True
        if self._cleaned or self._displaced:
            return False
        try:
            removed = clear_remote_state(self.path, pid=self.pid, owner_token=self.owner_token, timeout_s=timeout_s)
        except (OSError, TimeoutError):
            return False
        self._cleaned = True
        return removed

    def __enter__(self) -> RemoteStateTracker: return self
    def __exit__(self, *_exc: object) -> None: self.close()


def _parse_hook_entries(raw: object) -> list[DesktopHookEntry]:
    items = raw.get("entries") if isinstance(raw, dict) else raw
    return [p for item in items if (p := DesktopHookEntry.from_dict(item)) is not None] if isinstance(items, list) else []

def _normalize_hooks(entries: Sequence[DesktopHookEntry], *, now: float,
                     max_age_s: float, max_entries: int) -> list[DesktopHookEntry]:
    by_key: dict[tuple[str, str], DesktopHookEntry] = {}
    for entry in entries:
        if now - entry.updated_at <= max_age_s:
            key = (entry.agent, entry.project)
            if key not in by_key or entry.updated_at >= by_key[key].updated_at:
                by_key[key] = entry
    return sorted(by_key.values(), key=lambda e: e.updated_at, reverse=True)[: max(0, max_entries)]

def record_desktop_hook(agent: str, project: str, status: str, summary: str = "", *,
                        path: PathArg = None, env: EnvMap = None, updated_at: float | None = None,
                        max_age_s: float = DEFAULT_HOOK_TTL_S, max_entries: int = MAX_DESKTOP_HOOKS) -> DesktopHookEntry | None:
    """Upsert one canonical desktop hook entry under flock with TTL and count caps."""
    if not (canon := canonical_agent_name(agent)):
        return None
    now = time.time() if updated_at is None else float(updated_at)
    entry = DesktopHookEntry(
        agent=canon, project=str(project or "").strip(), status=str(status or "done").strip() or "done",
        summary=" ".join(str(summary or "").split()), updated_at=now,
    )
    target = hooks_file_path(env=env, explicit=path)
    with _file_lock(target):
        merged = _normalize_hooks([*_parse_hook_entries(_read_json_file(target)), entry],
                                  now=now, max_age_s=max_age_s, max_entries=max_entries)
        _atomic_write_json(target, {"entries": [item.to_dict() for item in merged]})
    return entry

def read_desktop_hooks(path: PathArg = None, *, env: EnvMap = None, now: float | None = None,
                       max_age_s: float = DEFAULT_HOOK_TTL_S, max_entries: int = MAX_DESKTOP_HOOKS) -> list[DesktopHookEntry]:
    """Read non-expired desktop hook entries sorted newest-first."""
    entries = _parse_hook_entries(_read_json_file(hooks_file_path(env=env, explicit=path)))
    return _normalize_hooks(entries, now=time.time() if now is None else float(now),
                            max_age_s=max_age_s, max_entries=max_entries) if entries else []
