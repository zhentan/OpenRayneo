"""Pure 20x5 Unicode-width-aware HUD grid formatter and hybrid agent board renderer."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import os, re, sys, unicodedata
from pathlib import Path
from typing import Iterable, Sequence

_GLUE_DIR = os.path.dirname(os.path.abspath(__file__))
if _GLUE_DIR not in sys.path:
    sys.path.insert(0, _GLUE_DIR)

from remote_state import DEFAULT_HOOK_TTL_S, DesktopHookEntry, RemoteState, canonical_agent_name  # noqa: E402

GRID_WIDTH = 20
GRID_ROWS = 5

_ANSI_RE = re.compile(r"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\))")
_AGENT_LINE_RE = re.compile(
    r"^(?P<agent>\S+)\s+pid=(?P<pid>\d+)\s+(?P<state>idle|working)\s+"
    r"generation=(?P<generation>\d+)\s+cwd=(?P<cwd>.+)$"
)
_TOOL_SHORT: dict[str, str] = {
    "run_command": "run", "bash": "run", "shell": "run",
    "read_file": "read", "view_file": "read",
    "edit_file": "edit", "write_file": "edit", "write_to_file": "edit",
    "replace_file_content": "edit", "multi_replace_file_content": "edit",
    "grep_search": "find", "find_by_name": "find", "search_web": "web",
    "invoke_subagent": "sub", "subagent": "sub",
}
_HOOK_MARKERS: dict[str, str] = {"error": "!", "attention": "?"}

__all__ = [
    "GRID_WIDTH", "GRID_ROWS", "AgentSession", "char_width", "display_width",
    "format_row", "format_grid", "parse_supervisor_status", "extract_battery",
    "render_agent_board",
]


def _is_combining(ch: str) -> bool:
    """True for zero-width Unicode combining marks and variation selectors (FE00..FE0F)."""
    return (0xFE00 <= ord(ch) <= 0xFE0F) or unicodedata.category(ch) in ("Mn", "Mc", "Me")


def char_width(ch: str) -> int:
    """Display cell width (2 for East Asian Wide/Fullwidth, 0 for control/combining, else 1)."""
    if _is_combining(ch) or unicodedata.category(ch) in ("Cc", "Cf", "Cs"):
        return 0
    return 2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1


def display_width(text: str) -> int:
    """Total fixed-grid column width of `text`."""
    return sum(char_width(ch) for ch in text)


def _fit_text(line: str, max_cols: int) -> tuple[str, int]:
    """Sanitize and truncate ``line`` to at most ``max_cols`` display columns."""
    if max_cols <= 0:
        return "", 0
    cleaned = _ANSI_RE.sub("", str(line)).replace("\t", " ")
    out: list[str] = []
    cols = 0
    for ch in cleaned:
        if ch in ("\r", "\n"):
            continue
        if _is_combining(ch):
            if out:
                out.append(ch)
            continue
        w = char_width(ch)
        if w == 0:
            continue
        if cols + w > max_cols:
            break
        out.append(ch)
        cols += w
    return "".join(out), cols


def format_row(line: str, width: int = GRID_WIDTH) -> str:
    """Sanitize, truncate, and right-pad one row to exact `width` display cells."""
    text, cols = _fit_text(line, width)
    return text + (" " * (width - cols)) if cols < width else text


def format_grid(lines: Iterable[str], width: int = GRID_WIDTH, rows: int = GRID_ROWS) -> str:
    """Format `lines` into an exact `width x rows` newline-joined display grid."""
    items = list(lines)[:rows]
    items.extend("" for _ in range(rows - len(items)))
    return "\n".join(format_row(line, width=width) for line in items)


@dataclass(frozen=True)
class AgentSession:
    agent: str
    pid: int
    state: str
    generation: int
    cwd: str

    @property
    def project(self) -> str:
        stripped = self.cwd.strip()
        return Path(stripped).name or stripped


def parse_supervisor_status(output: str) -> list[AgentSession]:
    """Parse ``tui-agent-supervisor status`` stdout into AgentSession rows."""
    sessions: list[AgentSession] = []
    for raw in output.splitlines():
        line = raw.strip()
        if not line or line == "No supervised agent sessions.":
            continue
        match = _AGENT_LINE_RE.match(line)
        if match:
            sessions.append(AgentSession(
                agent=match.group("agent"), pid=int(match.group("pid")),
                state=match.group("state"), generation=int(match.group("generation")),
                cwd=match.group("cwd").strip(),
            ))
    return sessions


def extract_battery(payload: dict) -> int | None:
    """Extract battery percentage (0..100) from `/v1/glasses/status` JSON."""
    if not isinstance(payload, dict):
        return None
    reply = payload.get("reply")
    candidates = (payload.get("generalStatus"), reply.get("generalStatus") if isinstance(reply, dict) else None, payload)
    for source in candidates:
        if isinstance(source, dict):
            val = source.get("battery")
            if isinstance(val, (int, float)) and not isinstance(val, bool) and -0.5 <= val <= 100.5:
                level = int(round(val))
                if 0 <= level <= 100:
                    return level
    return None


def _format_agent_row(session: AgentSession, width: int = GRID_WIDTH) -> str:
    marker = "*" if session.state == "working" else "\u00b7"
    proj, agent = session.project, session.agent
    avail = width - 2
    proj_w, agent_w = display_width(proj), display_width(agent)
    if proj_w + 1 + agent_w <= avail:
        return f"{marker} {proj}{' ' * (avail - proj_w - agent_w)}{agent}"
    return f"{marker} {proj}"


def _format_tagged_row(marker: str, left: str, right: str, width: int = GRID_WIDTH) -> str:
    prefix = f"{marker} "
    avail = width - display_width(prefix)
    if avail <= 0:
        return format_row(marker, width=width)
    clean_right, right_w = _fit_text(right, max(0, avail - 2)) if right else ("", 0)
    if clean_right and avail - 1 - right_w >= 1:
        clean_left, left_w = _fit_text(left, avail - 1 - right_w)
        return f"{prefix}{clean_left}{' ' * (avail - left_w - right_w)}{clean_right}"
    clean_left, _ = _fit_text(left, avail)
    return f"{prefix}{clean_left}"


def _remote_detail_parts(remote: RemoteState) -> tuple[str, str]:
    """Return ``(badge, full_detail)`` for active tool/subagent, or ``('', '')``."""
    tool = " ".join(_ANSI_RE.sub("", str(remote.active_tool or "")).split())
    subs = [s for s in (" ".join(_ANSI_RE.sub("", str(x)).split()) for x in remote.subagents) if s]
    if tool:
        if ":" in tool:
            head, rest = (part.strip() for part in tool.split(":", 1))
            short = _TOOL_SHORT.get(head.lower(), head.split("_")[0][:6] or "tool")
            badge = f"[{short}+{len(subs)}]" if subs else f"[{short}]"
            return badge, f"{badge} {rest}" if rest else f"{badge} {head}"
        short = _TOOL_SHORT.get(tool.lower())
        if subs:
            tag = short or tool.split("_")[0][:6] or "tool"
            badge = f"[{tag}+{len(subs)}]"
            return badge, f"{badge} {', '.join(subs)}"
        return (f"[{short}]" if short else "[tool]"), f"[tool] {tool}"
    if subs:
        return ("[sub]" if len(subs) == 1 else f"[{len(subs)}sub]"), f"[sub] {', '.join(subs)}"
    return "", ""


def _format_remote_row(remote: RemoteState, width: int = GRID_WIDTH, *, compact_detail: bool = False) -> str:
    marker = ">" if remote.is_working else "\u00b7"
    proj = remote.project.strip() or "agy"
    if not compact_detail:
        return _format_tagged_row(marker, proj, "voice", width=width)
    badge, full_detail = _remote_detail_parts(remote)
    if not badge:
        return _format_tagged_row(marker, proj, "voice", width=width)
    avail = width - 2
    clean_proj, proj_w = _fit_text(proj, avail)
    clean_full, full_w = _fit_text(full_detail, avail)
    clean_badge, badge_w = _fit_text(badge, max(0, avail - 2))
    if proj_w + 1 + full_w <= avail:
        return f"{marker} {clean_proj}{' ' * (avail - proj_w - full_w)}{clean_full}"
    rem = avail - proj_w - 1
    if rem >= badge_w + 3:
        trimmed = _fit_text(full_detail, rem)[0].rstrip()
        trimmed_w = display_width(trimmed)
        if trimmed_w >= badge_w:
            return f"{marker} {clean_proj}{' ' * (avail - proj_w - trimmed_w)}{trimmed}"
    return _format_tagged_row(marker, proj, clean_badge, width=width)


def _format_remote_detail(remote: RemoteState, width: int = GRID_WIDTH) -> str:
    _, full_detail = _remote_detail_parts(remote)
    return format_row(f"  {full_detail}", width=width) if full_detail else ""


def _format_hook_row(entry: DesktopHookEntry, width: int = GRID_WIDTH) -> str:
    marker = _HOOK_MARKERS.get(entry.status.strip().lower(), "\u00b7")
    agent = canonical_agent_name(entry.agent)
    label = entry.project.strip() or entry.summary.strip() or "(hook)"
    return _format_tagged_row(marker, label, agent, width=width)


def _select_unique_hooks(
    active_hooks: Sequence[DesktopHookEntry], seen_desktop: set[tuple[str, str]],
) -> list[DesktopHookEntry]:
    selected: list[DesktopHookEntry] = []
    for entry in sorted(active_hooks, key=lambda h: h.updated_at, reverse=True):
        key = (canonical_agent_name(entry.agent), entry.project.strip())
        if key[0] and key not in seen_desktop:
            seen_desktop.add(key)
            selected.append(entry)
    return selected


def render_agent_board(
    sessions: Sequence[AgentSession] | None, battery: int | None, *,
    remote_state: RemoteState | None = None, desktop_hooks: Sequence[DesktopHookEntry] = (),
    now: datetime | None = None, now_ts: float | None = None,
    hook_ttl_s: float = DEFAULT_HOOK_TTL_S, width: int = GRID_WIDTH, rows: int = GRID_ROWS,
) -> str:
    """Render the compact `20x5` hybrid coding-agent watch board honoring Contract 5."""
    bat = f"BAT {battery}%" if battery is not None else "BAT --%"
    header = f"AGENTS{' ' * max(1, width - len('AGENTS') - len(bat))}{bat}"
    max_body = max(0, rows - 2)
    sup_sessions = [] if sessions is None else sorted(sessions, key=lambda s: 0 if s.state == "working" else 1)
    active_hooks = [
        h for h in (desktop_hooks or ())
        if canonical_agent_name(h.agent) and (now_ts is None or (now_ts - h.updated_at) <= hook_ttl_s)
    ]

    if remote_state is None and not active_hooks:
        if sessions is None:
            body_rows = ["supervisor n/a"]
        elif not sup_sessions:
            body_rows = ["(no active agents)"]
        else:
            body_rows = [_format_agent_row(s, width=width) for s in sup_sessions[:max_body]]
    elif max_body == 0:
        body_rows = []
    else:
        seen_desktop = {(canonical_agent_name(s.agent), s.project.strip()) for s in sup_sessions}
        desktop_rows = [_format_agent_row(s, width=width) for s in sup_sessions]
        desktop_rows.extend(_format_hook_row(h, width=width) for h in _select_unique_hooks(active_hooks, seen_desktop))
        if remote_state is None:
            body_rows = desktop_rows[:max_body]
        else:
            remaining = max_body - 1
            shown_desktop = desktop_rows[:remaining]
            detail_row = _format_remote_detail(remote_state, width=width)
            if detail_row and len(shown_desktop) < remaining:
                body_rows = [_format_remote_row(remote_state, width=width), detail_row, *shown_desktop]
            else:
                body_rows = [_format_remote_row(remote_state, width=width, compact_detail=bool(detail_row)), *shown_desktop]

    body_rows.extend("" for _ in range(max_body - len(body_rows)))
    clock = (now or datetime.now()).strftime("%H:%M")
    footer = f"{clock}{' ' * max(1, width - len(clock) - len('[Crown=off]'))}[Crown=off]"
    return format_grid([header, *body_rows, footer], width=width, rows=rows)
