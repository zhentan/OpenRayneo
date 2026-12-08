"""Hermetic tests for remote_state.py and canonical hook persistence in rayneo_notify.py."""

from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

TESTS_DIR = Path(__file__).resolve().parent
GLUE_DIR = TESTS_DIR.parent
for path in (str(TESTS_DIR), str(GLUE_DIR)):
    if path not in sys.path:
        sys.path.insert(0, path)

import rayneo_notify  # noqa: E402
import remote_state  # noqa: E402
from test_desktop_glue import MockBridge, NOTIFY_SCRIPT, health, notify_routes  # noqa: E402


def _read_proc_identity_direct(pid: int) -> tuple[str, int]:
    boot_id = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="utf-8").strip()
    raw = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    fields = raw[raw.rfind(")") + 1 :].split()
    return boot_id, int(fields[19])


def _isolated_hook_env(base_dir: str, *, primary_url: str, primary_token: str = "test-tok",
                       **extra: str) -> dict[str, str]:
    root = Path(base_dir)
    home, xdg_runtime, xdg_config = root / "home", root / "runtime", root / "config"
    for directory in (home, xdg_runtime, xdg_config):
        directory.mkdir(parents=True, exist_ok=True)
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(home),
        "XDG_RUNTIME_DIR": str(xdg_runtime),
        "XDG_CONFIG_HOME": str(xdg_config),
        "OPENRAYNEO_PRIMARY_URL": primary_url,
        "OPENRAYNEO_TOKEN": primary_token,
    }
    env.update(extra)
    return env


class RemoteStatePathAndModelTests(unittest.TestCase):
    def test_canonical_path_precedence_without_and_with_overrides(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = str(Path(tmp) / "home")
            runtime = str(Path(tmp) / "run")
            override_state = str(Path(tmp) / "custom-remote.json")
            override_hooks = str(Path(tmp) / "custom-hooks.json")
            explicit_state = str(Path(tmp) / "explicit-remote.json")
            explicit_hooks = str(Path(tmp) / "explicit-hooks.json")

            # Fallback ~/.cache/openrayneo/{remote,hooks}.json when XDG_RUNTIME_DIR is unset or empty.
            for xdg_env in ({"HOME": home}, {"HOME": home, "XDG_RUNTIME_DIR": ""}):
                self.assertEqual(
                    remote_state.state_file_path(env=xdg_env),
                    Path(home) / ".cache" / "openrayneo" / "remote.json",
                )
                self.assertEqual(
                    remote_state.hooks_file_path(env=xdg_env),
                    Path(home) / ".cache" / "openrayneo" / "hooks.json",
                )

            # Default $XDG_RUNTIME_DIR/openrayneo-{remote,hooks}.json without overrides.
            xdg_only = {"HOME": home, "XDG_RUNTIME_DIR": runtime}
            self.assertEqual(
                remote_state.state_file_path(env=xdg_only),
                Path(runtime) / "openrayneo-remote.json",
            )
            self.assertEqual(
                remote_state.hooks_file_path(env=xdg_only),
                Path(runtime) / "openrayneo-hooks.json",
            )

            # Env overrides beat XDG_RUNTIME_DIR.
            with_env = {
                **xdg_only,
                "OPENRAYNEO_REMOTE_STATE": override_state,
                "OPENRAYNEO_HOOKS_STATE": override_hooks,
            }
            self.assertEqual(remote_state.state_file_path(env=with_env), Path(override_state))
            self.assertEqual(remote_state.hooks_file_path(env=with_env), Path(override_hooks))

            # Explicit path beats env overrides.
            self.assertEqual(
                remote_state.state_file_path(env=with_env, explicit=explicit_state),
                Path(explicit_state),
            )
            self.assertEqual(
                remote_state.hooks_file_path(env=with_env, explicit=explicit_hooks),
                Path(explicit_hooks),
            )

    def test_canonical_agent_names_and_remote_state_properties(self):
        cases = {
            "antigravity": "agy", "Antigravity": "agy", "  AGY ": "agy",
            "claude": "claude", "Claude Code": "claude", "claude-code": "claude",
            "codex": "codex", "OpenAI Codex": "codex",
            "gemini": "gemini", "Gemini CLI": "gemini",
            "Aider v2": "aider", "cursor": "cursor", "": "", "   ": "",
        }
        for raw, expected in cases.items():
            self.assertEqual(remote_state.canonical_agent_name(raw), expected, raw)

        idle = remote_state.RemoteState(pid=os.getpid(), cwd="/work/OpenRayneo", state="idle")
        self.assertEqual(idle.project, "OpenRayneo")
        self.assertFalse(idle.is_working)
        self.assertEqual(idle.to_dict()["subagents"], [])

        tool = remote_state.RemoteState(
            pid=os.getpid(), conversation_id="cid-1", cwd="/work/OpenRayneo",
            mode="plan", state="tool", active_tool="run_command", subagents=("scout",),
            updated_at=123.5, owner_token="tok", boot_id="boot", start_ticks=42,
        )
        self.assertTrue(tool.is_working)
        self.assertEqual(remote_state.RemoteState.from_dict(tool.to_dict()), tool)

        with self.assertRaises(ValueError):
            remote_state.RemoteState(pid=0, state="idle")
        with self.assertRaises(ValueError):
            remote_state.RemoteState(pid=True, state="idle")
        with self.assertRaises(ValueError):
            remote_state.RemoteState(pid=os.getpid(), state="bogus")

    def test_permissions_0600_files_0700_new_cache_dir_and_preserve_existing_0755_parent(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            home.mkdir(mode=0o755)
            env_cache = {"HOME": str(home)}
            tracker = remote_state.RemoteStateTracker(env=env_cache, cwd="/work/proj")
            try:
                cache_dir = home / ".cache" / "openrayneo"
                state_path = cache_dir / "remote.json"
                lock_path = cache_dir / "remote.json.lock"
                self.assertEqual(tracker.path, state_path)
                self.assertEqual(stat.S_IMODE(cache_dir.stat().st_mode), 0o700)
                self.assertEqual(stat.S_IMODE(state_path.stat().st_mode), 0o600)
                self.assertEqual(stat.S_IMODE(lock_path.stat().st_mode), 0o600)
            finally:
                tracker.close()

            # Existing caller-supplied 0755 directory MUST NOT have its mode altered.
            existing_parent = Path(tmp) / "caller_0755"
            existing_parent.mkdir()
            os.chmod(existing_parent, 0o755)
            self.assertEqual(stat.S_IMODE(existing_parent.stat().st_mode), 0o755)

            explicit_state = existing_parent / "openrayneo-remote.json"
            explicit_hooks = existing_parent / "openrayneo-hooks.json"
            tracker2 = remote_state.RemoteStateTracker(explicit_state, cwd="/work/proj")
            try:
                remote_state.record_desktop_hook("claude", "proj", "done", "ok", path=explicit_hooks)
                self.assertEqual(stat.S_IMODE(existing_parent.stat().st_mode), 0o755)
                self.assertEqual(stat.S_IMODE(explicit_state.stat().st_mode), 0o600)
                self.assertEqual(stat.S_IMODE(explicit_hooks.stat().st_mode), 0o600)
            finally:
                tracker2.close()


class ProcessIdentityAndLivenessTests(unittest.TestCase):
    def test_tracker_writes_real_proc_identity_and_rejects_pid_reuse_zombie_dead_and_missing_boot_id(self):
        real_boot_id, real_ticks = _read_proc_identity_direct(os.getpid())
        self.assertEqual(remote_state.process_identity(os.getpid()), (real_boot_id, real_ticks))
        for bad_pid in (True, False, 0, -1):
            self.assertFalse(remote_state.is_pid_alive(bad_pid))
            self.assertIsNone(remote_state.process_identity(bad_pid))

        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "openrayneo-remote.json"
            with remote_state.RemoteStateTracker(state_path, cwd="/work/OpenRayneo", mode="plan") as tracker:
                raw = json.loads(state_path.read_text(encoding="utf-8"))
                self.assertEqual(raw["pid"], os.getpid())
                self.assertEqual(raw["boot_id"], real_boot_id)
                self.assertEqual(raw["start_ticks"], real_ticks)

                loaded = remote_state.read_remote_state(state_path)
                self.assertIsNotNone(loaded)
                self.assertEqual((loaded.boot_id, loaded.start_ticks), (real_boot_id, real_ticks))

                # Unavailable boot-ID source on Linux MUST fail closed (never relax!).
                missing_boot = Path(tmp) / "nonexistent-boot-id"
                with mock.patch.object(remote_state, "_BOOT_ID_PATH", missing_boot):
                    self.assertIsNone(remote_state.process_identity(os.getpid()))
                    self.assertIsNone(remote_state.read_remote_state(state_path))
                self.assertIsNone(remote_state.read_remote_state(state_path, identity_fn=lambda _p: None))

                # Non-Linux explicit opt-out still allows live PID without identity.
                self.assertIsNotNone(
                    remote_state.read_remote_state(
                        state_path, identity_fn=lambda _p: None, require_identity=False
                    )
                )

            # Mismatched boot_id, mismatched start_ticks, or missing identity fields all return None.
            bad_variants = (
                {"boot_id": "wrong-boot-id", "start_ticks": real_ticks},
                {"boot_id": real_boot_id, "start_ticks": real_ticks + 999},
                {"boot_id": "", "start_ticks": real_ticks},
                {"boot_id": real_boot_id, "start_ticks": None},
                {"boot_id": "", "start_ticks": None},
            )
            for overrides in bad_variants:
                bad_state = remote_state.RemoteState(
                    pid=os.getpid(), cwd="/work/proj", state="thinking", updated_at=time.time(),
                    owner_token="tok", **overrides,
                )
                remote_state.write_remote_state(bad_state, state_path)
                self.assertIsNone(remote_state.read_remote_state(state_path), overrides)

            # Real unreaped Linux zombie ('Z') -> rejected even with real boot_id + start_ticks;
            # after wait(), dead PID is also rejected.
            proc = subprocess.Popen([sys.executable, "-c", "pass"])
            zombie_pid = proc.pid
            zombie_ticks = None
            try:
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    stat_text = Path(f"/proc/{zombie_pid}/stat").read_text(encoding="utf-8")
                    fields = stat_text[stat_text.rfind(")") + 1 :].split()
                    if fields[0] == "Z":
                        zombie_ticks = int(fields[19])
                        break
                    time.sleep(0.01)
                self.assertIsNotNone(zombie_ticks, "child never entered Z state")
                self.assertFalse(remote_state.is_pid_alive(zombie_pid))
                self.assertIsNone(remote_state.process_identity(zombie_pid))
                zstate = remote_state.RemoteState(
                    pid=zombie_pid, cwd="/work/z", state="tool", updated_at=time.time(),
                    owner_token="ztok", boot_id=real_boot_id, start_ticks=zombie_ticks,
                )
                remote_state.write_remote_state(zstate, state_path)
                self.assertIsNone(remote_state.read_remote_state(state_path))
            finally:
                proc.wait(timeout=5)

            self.assertFalse(remote_state.is_pid_alive(zombie_pid))
            self.assertIsNone(remote_state.process_identity(zombie_pid))
            self.assertIsNone(remote_state.read_remote_state(state_path))


class OwnershipAndConcurrencyTests(unittest.TestCase):
    def test_strict_non_recreating_ownership_across_displaced_trackers(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "openrayneo-remote.json"

            # Scenario 1: A claims -> B claims -> A late update -> A close leaves B intact.
            tracker_a = remote_state.RemoteStateTracker(state_path, cwd="/work/a", mode="auto")
            tracker_b = remote_state.RemoteStateTracker(state_path, cwd="/work/b", mode="plan")
            self.assertNotEqual(tracker_a.owner_token, tracker_b.owner_token)

            self.assertFalse(tracker_a.update(state="thinking", conversation_id="a-cid"))
            self.assertTrue(tracker_a.displaced)
            self.assertFalse(tracker_a.close())

            live = remote_state.read_remote_state(state_path)
            self.assertIsNotNone(live)
            self.assertEqual(live.owner_token, tracker_b.owner_token)
            self.assertEqual(live.cwd, "/work/b")
            self.assertTrue(tracker_b.update(state="tool", active_tool="run_command"))
            self.assertTrue(tracker_b.close())
            self.assertFalse(state_path.exists())

            # Scenario 2: A claims -> B claims -> B closes (unlinks) -> A late update does NOT recreate.
            tracker_a2 = remote_state.RemoteStateTracker(state_path, cwd="/work/a2")
            tracker_b2 = remote_state.RemoteStateTracker(state_path, cwd="/work/b2")
            self.assertTrue(tracker_b2.close())
            self.assertFalse(state_path.exists())

            self.assertFalse(tracker_a2.update(state="streaming"))
            self.assertTrue(tracker_a2.displaced)
            self.assertFalse(state_path.exists())
            self.assertFalse(tracker_a2.update(state="idle"))
            self.assertFalse(state_path.exists())
            self.assertFalse(tracker_a2.close())

    def test_concurrent_record_desktop_hook_writers_lose_zero_entries(self):
        with tempfile.TemporaryDirectory() as tmp:
            hooks_path = Path(tmp) / "openrayneo-hooks.json"
            worker = (
                "import sys; sys.path.insert(0, sys.argv[1]); import remote_state; "
                "remote_state.record_desktop_hook(sys.argv[2], sys.argv[3], 'done', sys.argv[4], path=sys.argv[5])"
            )
            procs = [
                subprocess.Popen(
                    [sys.executable, "-c", worker, str(GLUE_DIR), "claude", f"proj-{i}", f"msg-{i}", str(hooks_path)],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                )
                for i in range(6)
            ]
            for proc in procs:
                _, err = proc.communicate(timeout=15)
                self.assertEqual(proc.returncode, 0, err)
            entries = remote_state.read_desktop_hooks(hooks_path)
            self.assertEqual(len(entries), 6)
            self.assertEqual({e.project for e in entries}, {f"proj-{i}" for i in range(6)})
            self.assertEqual(stat.S_IMODE(hooks_path.stat().st_mode), 0o600)

    def test_hook_retention_exact_ttl_boundary_dedup_and_max_cap(self):
        with tempfile.TemporaryDirectory() as tmp:
            hooks_path = Path(tmp) / "openrayneo-hooks.json"
            t0 = 1000.0
            remote_state.record_desktop_hook("Antigravity", "OpenRayneo", "done", "first", path=hooks_path, updated_at=t0)
            # Exact TTL boundary: retained at +DEFAULT_HOOK_TTL_S, pruned at +DEFAULT_HOOK_TTL_S + 0.1.
            at_boundary = remote_state.read_desktop_hooks(hooks_path, now=t0 + remote_state.DEFAULT_HOOK_TTL_S)
            self.assertEqual(len(at_boundary), 1)
            self.assertEqual((at_boundary[0].agent, at_boundary[0].project), ("agy", "OpenRayneo"))
            past_boundary = remote_state.read_desktop_hooks(hooks_path, now=t0 + remote_state.DEFAULT_HOOK_TTL_S + 0.1)
            self.assertEqual(past_boundary, [])

            # Canonical dedup: "agy" overwrites "Antigravity" on the same project.
            remote_state.record_desktop_hook("agy", "OpenRayneo", "error", "updated", path=hooks_path, updated_at=t0 + 5.0)
            deduped = remote_state.read_desktop_hooks(hooks_path, now=t0 + 10.0)
            self.assertEqual(len(deduped), 1)
            self.assertEqual((deduped[0].status, deduped[0].summary), ("error", "updated"))

            # MAX_DESKTOP_HOOKS=8 cap keeps 8 newest sorted newest-first.
            for idx in range(10):
                remote_state.record_desktop_hook(
                    "claude-code", f"proj-{idx}", "done", f"s-{idx}",
                    path=hooks_path, updated_at=t0 + 100.0 + idx,
                )
            capped = remote_state.read_desktop_hooks(hooks_path, now=t0 + 120.0)
            self.assertEqual(len(capped), remote_state.MAX_DESKTOP_HOOKS)
            self.assertEqual([e.project for e in capped], [f"proj-{i}" for i in range(9, 1, -1)])
            self.assertTrue(all(e.agent == "claude" for e in capped))


class NotifyHookPersistenceSubprocessTests(unittest.TestCase):
    def setUp(self):
        self.servers: list[MockBridge] = []

    def tearDown(self):
        for server in self.servers:
            server.close()

    def bridge(self, routes) -> MockBridge:
        server = MockBridge(routes)
        self.servers.append(server)
        return server

    def test_antigravity_hook_returns_under_1s_while_hooks_lock_held_then_persists_agy(self):
        bridge = self.bridge(notify_routes(health(data_ready=True)))
        with tempfile.TemporaryDirectory() as tmp:
            env = _isolated_hook_env(tmp, primary_url=bridge.url, primary_token="ag-tok")
            hooks_path = remote_state.hooks_file_path(env=env)
            lock_path = hooks_path.with_name(f"{hooks_path.name}.lock")
            lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_EX)
                payload = {
                    "hookEventName": "Stop", "terminationReason": "NO_TOOL_CALL",
                    "lastUserInput": "Ship Slice B", "error": "",
                    "workspacePaths": ["/work/OpenRayneo"], "conversationId": "c-1",
                }
                started = time.monotonic()
                proc = subprocess.run(
                    [sys.executable, NOTIFY_SCRIPT, "--hook", "antigravity"],
                    input=json.dumps(payload), capture_output=True, text=True, env=env, timeout=5,
                )
                elapsed = time.monotonic() - started
                self.assertEqual(proc.returncode, 0, proc.stderr)
                self.assertEqual(proc.stdout, "{}")
                self.assertLess(elapsed, 1.0)
                self.assertFalse(hooks_path.exists())
            finally:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
                os.close(lock_fd)

            deadline = time.monotonic() + 10.0
            entries = []
            while time.monotonic() < deadline:
                entries = remote_state.read_desktop_hooks(env=env)
                if entries:
                    break
                time.sleep(0.02)
            post = bridge.wait_for_post(timeout=5.0)
            self.assertIsNotNone(post, "detached child did not deliver to isolated MockBridge")
            self.assertEqual(post["headers"]["Authorization"], "Bearer ag-tok")
            self.assertEqual(len(entries), 1)
            self.assertEqual((entries[0].agent, entries[0].project, entries[0].status), ("agy", "OpenRayneo", "done"))
            self.assertEqual(entries[0].summary, "Done: Ship Slice B")
            self.assertEqual(stat.S_IMODE(hooks_path.stat().st_mode), 0o600)

    def test_claude_and_codex_hooks_persist_canonical_entries_via_real_cli(self):
        bridge = self.bridge(notify_routes(health(data_ready=True)))
        with tempfile.TemporaryDirectory() as tmp:
            env = _isolated_hook_env(tmp, primary_url=bridge.url, primary_token="cli-tok")
            cases = (
                ("claude", {"hook_event_name": "Stop", "cwd": "/work/alpha", "last_assistant_message": "Tests green"}),
                ("claude", {"hook_event_name": "Notification", "cwd": "/work/beta", "message": "Needs approval"}),
                ("codex", {"hook_event_name": "Stop", "cwd": "/work/gamma", "last_assistant_message": "Patch applied"}),
            )
            for kind, payload in cases:
                proc = subprocess.run(
                    [sys.executable, NOTIFY_SCRIPT, "--hook", kind],
                    input=json.dumps(payload), capture_output=True, text=True, env=env, timeout=10,
                )
                self.assertEqual((proc.returncode, proc.stdout), (0, ""), proc.stderr)

            entries = remote_state.read_desktop_hooks(env=env)
            by_key = {(e.agent, e.project): (e.status, e.summary) for e in entries}
            self.assertEqual(
                by_key,
                {
                    ("claude", "alpha"): ("done", "Tests green"),
                    ("claude", "beta"): ("attention", "Needs approval"),
                    ("codex", "gamma"): ("done", "Patch applied"),
                },
            )
            self.assertEqual(len(bridge.posts()), 3)
            self.assertEqual(stat.S_IMODE(remote_state.hooks_file_path(env=env).stat().st_mode), 0o600)

    def test_voice_agent_suppressed_and_skipped_hooks_leave_hooks_file_untouched(self):
        bridge = self.bridge(notify_routes(health(data_ready=True)))
        with tempfile.TemporaryDirectory() as tmp:
            suppressed_env = _isolated_hook_env(
                tmp, primary_url=bridge.url, primary_token="tok", OPENRAYNEO_VOICE_AGENT="1"
            )
            hooks_path = remote_state.hooks_file_path(env=suppressed_env)
            for kind, payload, expected_out in (
                ("antigravity", {"workspacePaths": ["/work/p"], "lastUserInput": "hi"}, "{}"),
                ("claude", {"hook_event_name": "Stop", "cwd": "/work/p", "last_assistant_message": "hi"}, ""),
                ("codex", {"hook_event_name": "Stop", "cwd": "/work/p", "last_assistant_message": "hi"}, ""),
            ):
                proc = subprocess.run(
                    [sys.executable, NOTIFY_SCRIPT, "--hook", kind],
                    input=json.dumps(payload), capture_output=True, text=True, env=suppressed_env, timeout=10,
                )
                self.assertEqual((proc.returncode, proc.stdout), (0, expected_out), proc.stderr)

            normal_env = _isolated_hook_env(tmp, primary_url=bridge.url, primary_token="tok")
            for kind, payload, expected_out in (
                ("antigravity", {"terminationReason": "USER_CANCELED", "workspacePaths": ["/work/p"]}, "{}"),
                ("claude", {"hook_event_name": "SubagentStop", "cwd": "/work/p"}, ""),
            ):
                proc = subprocess.run(
                    [sys.executable, NOTIFY_SCRIPT, "--hook", kind],
                    input=json.dumps(payload), capture_output=True, text=True, env=normal_env, timeout=10,
                )
                self.assertEqual((proc.returncode, proc.stdout), (0, expected_out), proc.stderr)

            time.sleep(0.15)
            self.assertFalse(hooks_path.exists())
            self.assertEqual(bridge.posts(), [])

    def test_remote_state_module_has_no_python39_incompatible_runtime_unions(self):
        import ast
        tree = ast.parse((GLUE_DIR / "remote_state.py").read_text(encoding="utf-8"))
        bad = [
            node.lineno for node in tree.body
            if not (isinstance(node, ast.If) and isinstance(node.test, ast.Name) and node.test.id == "TYPE_CHECKING")
            and not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
            and any(isinstance(sub, ast.BinOp) and isinstance(sub.op, ast.BitOr) for sub in ast.walk(node))
        ]
        self.assertEqual(bad, [], f"module-level runtime '|' union breaks Python 3.9 import at lines {bad}")


if __name__ == "__main__":
    unittest.main()
