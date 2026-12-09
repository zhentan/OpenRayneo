"""Hermetic tests for Smart Crown short-press cancellation (Path A & Path B)."""

from __future__ import annotations

import os
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

TESTS_DIR = Path(__file__).resolve().parent
GLUE_DIR = TESTS_DIR.parent
for _p in (str(TESTS_DIR), str(GLUE_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from test_desktop_glue import event, native  # noqa: E402
from test_voice_agent_ux import StreamVoiceClient  # noqa: E402
from test_voice_remote import (  # noqa: E402
    _PCM, _ev_init, _ev_res, _ev_tool, _isolated_env, _make_session, _make_voice_bridge,
    _read_jsonl, _wait_dead, _wait_for,
)
import crown_cancel as cc  # noqa: E402
import rayneo_dictate  # noqa: E402
import rayneo_voice_agent as va  # noqa: E402
import remote_state as rs  # noqa: E402


def _native_click(
    sequence=0, events=(), *, active=False, capturing=False, wake_id=None, rc=None,
    click_seq=0, click_ts=None,
) -> dict:
    snap = native(sequence, events, active=active, capturing=capturing, wake_id=wake_id, rc=rc)
    snap["crownClickSequence"] = click_seq
    snap["crownClickReceivedAt"] = click_ts
    return snap


def _exit_event(sequence: int, wake_id: str | None, body: dict | None, received_at: float = 1.0) -> dict:
    return {"sequence": sequence, "kind": "exit", "wakeID": wake_id, "receivedAt": received_at, "body": body}


class CrownCancelTests(unittest.TestCase):
    def test_classifiers_formatting_and_cli_flag_wiring(self):
        self.assertTrue(cc.is_rewakeup_abort_exit(_exit_event(1, "w1", {"rc": 15, "text": "Rewakeup abort"})))
        self.assertTrue(cc.is_rewakeup_abort_exit(_exit_event(1, "w1", {"rc": 15})))
        self.assertTrue(cc.is_rewakeup_abort_exit(_exit_event(1, "w1", {"text": "Rewakeup abort"})))
        for non_abort in (None, {}, {"rc": 0}, {"rc": True}, {"text": "user exit"}):
            self.assertFalse(cc.is_rewakeup_abort_exit(_exit_event(1, "w1", non_abort)), non_abort)

        self.assertTrue(cc.is_button_wake(event(1, "wake", "w1", rc=3)))
        self.assertFalse(cc.is_button_wake(event(1, "wake", "w1", rc=1)))
        self.assertFalse(cc.is_button_wake(event(1, "wake", "w1", rc=2)))
        self.assertFalse(cc.is_button_wake(event(1, "next_round", "w1", rc=3)))
        self.assertFalse(cc.is_button_wake({"sequence": 1, "kind": "wake", "wakeID": "w1", "body": {"rc": True}}))

        self.assertEqual(cc.snapshot_crown_click_seq({"crownClickSequence": 0}), 0)
        self.assertEqual(cc.snapshot_crown_click_seq({"crownClickSequence": 7}), 7)
        for bad in ({}, {"crownClickSequence": None}, {"crownClickSequence": True}, {"crownClickSequence": -1}):
            self.assertIsNone(cc.snapshot_crown_click_seq(bad), bad)

        self.assertEqual(cc.format_cancelled_chunk(has_emitted=False), ("Cancelled.", "Cancelled."))
        self.assertEqual(cc.format_cancelled_chunk(has_emitted=True), ("\nCancelled.", "Cancelled."))

        parser = va.build_parser(env={})
        self.assertFalse(parser.parse_args([]).no_crown_cancel)
        self.assertTrue(parser.parse_args(["--no-crown-cancel"]).no_crown_cancel)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bridge = _make_voice_bridge("w-cli")
            self.addCleanup(bridge.close)
            env = _isolated_env(root)
            captured, orig_va = [], va.VoiceAgent
            with mock.patch.object(
                va, "VoiceAgent", side_effect=lambda *a, **kw: (captured.append(orig_va(*a, **kw)) or captured[-1]),
            ):
                for extra, expected in (([], True), (["--no-crown-cancel"], False), (["--backend", "oneshot", "--no-crown-cancel"], False)):
                    stop, ready, rc_box = threading.Event(), threading.Event(), []
                    def _run(argv=extra, st=stop, rd=ready, box=rc_box):
                        with mock.patch.dict(os.environ, env, clear=True):
                            box.append(va.run_voice_agent_cli(
                                ["--base-url", bridge.url, "--no-preload", "--no-ui", "--poll-interval-s", "0.02", *argv],
                                recorder_factory=lambda: (lambda _s: _PCM),
                                transcriber_factory=lambda: (lambda _p: ""),
                                stop_event=st, on_ready=rd.set,
                            ))
                    t = threading.Thread(target=_run, daemon=True)
                    t.start()
                    self.assertTrue(ready.wait(4.0))
                    stop.set()
                    t.join(3.0)
                    self.assertEqual(rc_box, [0])
                    self.assertEqual(captured[-1].enable_crown_cancel, expected, extra)

    def test_path_a_same_poll_rewakeup_abort_and_button_wake_cancels_cleanly_and_preserves_cid(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            state_path, gate, sig = root / "remote.json", root / "gate", root / "sig"
            plan = {"turns": [
                {"events": [
                    _ev_init("cid-path-a"),
                    _ev_tool(1, "run_command", "running", tool_args={"command": "cargo test"}),
                    {"_signal_file": str(sig), "_wait_file": str(gate), "_timeout_s": 8.0},
                    _ev_res("should never finish"),
                ]},
                {"events": [_ev_res("resumed ok")]},
            ]}
            sess, plan_p, log_p = _make_session(root, plan, "path_a", timeout_s=8.0)
            tracker = rs.RemoteStateTracker(path=state_path, cwd=str(root), mode="accept-edits")
            tx = iter(["run long tests", "next question"])
            clk = [100.0]

            w1 = event(2, "wake", "w1", rc=1)
            ex = _exit_event(3, "w1", {"rc": 15, "text": "Rewakeup abort"})
            w2 = event(4, "wake", "w2", rc=3)
            w3 = event(5, "next_round", "w3", rc=3)
            client = StreamVoiceClient([
                _native_click(1, [], click_seq=0),
                _native_click(2, [w1], active=True, wake_id="w1", rc=1, click_seq=0),
                _native_click(4, [w1, ex, w2], active=True, wake_id="w2", rc=3, click_seq=0),
                _native_click(4, [w1, ex, w2], active=True, wake_id="w2", rc=3, click_seq=1),
                _native_click(5, [w1, ex, w2, w3], active=True, wake_id="w3", rc=3, click_seq=1),
            ])
            agent = va.VoiceAgent(
                client, lambda _s: _PCM, lambda _p: next(tx), sess,
                show_thinking=True, stream_replies=True, dismiss_on_empty=True,
                enable_meta_commands=True, state_tracker=tracker,
                cwd=str(root), mode="accept-edits", monotonic=lambda: clk[0],
            )
            poller = rayneo_dictate.CrownPoller(client, agent.start_turn, on_exit=agent.on_exit)
            try:
                agent.sync_snapshot(poller.poll_once())  # baseline
                agent.sync_snapshot(poller.poll_once())  # wake w1
                self.assertTrue(_wait_for(
                    lambda: sig.exists() and (s := rs.read_remote_state(state_path)) is not None and s.state == "tool",
                ))
                stub_pid = int(sig.read_text(encoding="utf-8").strip())

                # Same poll delivers exit(rc=15) + button wake(rc=3): drives Strix OS start->stop->asr->reply without recording!
                clk[0] = 101.0
                agent.sync_snapshot(poller.poll_once())
                self.assertTrue(_wait_dead(stub_pid))
                self.assertFalse(agent.busy)
                self.assertEqual(client.exit_calls, [])
                w2_ops = [c[0] for c in client.calls if len(c) > 1 and c[1] == "w2"]
                self.assertEqual(w2_ops, ["start_native_assistant", "stop_native_assistant", "post_native_asr", "post_native_reply"])
                w2_replies = [(t, f) for wid, t, f in client.reply_events if wid == "w2"]
                self.assertEqual(w2_replies, [("Cancelled.", True)])
                self.assertEqual(agent.last_reply, "Cancelled.")

                # Trailing KEY_PRESS (crownClickSequence=1) 63 ms later is suppressed cleanly.
                clk[0] = 101.07
                agent.sync_snapshot(poller.poll_once())
                self.assertEqual([r for r in client.reply_events if r[0] == "w2"], [("w2", "Cancelled.", True)])

                # State tracker returned cleanly to idle with conversation_id preserved.
                st = rs.read_remote_state(state_path)
                self.assertEqual((st.state, st.conversation_id, st.active_tool, st.subagents), ("idle", "cid-path-a", "", ()))
                self.assertEqual(sess.conversation_id, "cid-path-a")

                # Next round resumes the preserved conversation_id cleanly!
                plan_p.write_text('{"turns": [{"events": [{"event": "result", "result": {"status": "SUCCESS", "response": "resumed ok"}}]}]}', encoding="utf-8")
                clk[0] = 101.5
                agent.sync_snapshot(poller.poll_once())
                agent.wait(4.0)
                self.assertEqual(agent.last_reply, "resumed ok")
                spawns = [e for e in _read_jsonl(log_p) if e["kind"] == "spawn"]
                self.assertEqual(len(spawns), 2)
                self.assertEqual(spawns[1]["argv"][spawns[1]["argv"].index("--resume") + 1], "cid-path-a")
            finally:
                agent.stop(wait=True, timeout=3.0)

    def test_path_a_split_polls_preserve_oneshot_history_and_expired_window_listens_normally(self):
        client = StreamVoiceClient()
        clk = [10.0]
        in_resp = threading.Event()
        prompts: list[str] = []
        tx = iter(["first q", "slow q", "follow up", "idle btn"])

        def responder(prompt: str, cancel: threading.Event):
            prompts.append(prompt)
            if prompt.endswith("slow q"):
                in_resp.set()
                cancel.wait(5.0)
                raise va.TurnCancelledError("crown abort")
            return f"ans-{len(prompts)}"

        agent = va.VoiceAgent(
            client, lambda _s: _PCM, lambda _p: next(tx), responder,
            history_ttl_s=0.0, monotonic=lambda: clk[0],
        )
        try:
            self.assertTrue(agent.start_turn(event(1, "wake", "w1", rc=1)))
            agent.wait(3.0)
            self.assertEqual(agent.history, [("first q", "ans-1")])

            self.assertTrue(agent.start_turn(event(2, "next_round", "w2", rc=1)))
            self.assertTrue(in_resp.wait(3.0))

            # Poll 1: exit(rc=15) alone + sync_snapshot(active=False); worker unwinds before wake(rc=3) arrives!
            clk[0] = 11.0
            agent.on_exit(_exit_event(3, "w2", {"rc": 15, "text": "Rewakeup abort"}))
            agent.sync_snapshot(_native_click(3, [], active=False, wake_id="w2", click_seq=0))
            agent.wait(3.0)
            self.assertEqual(agent.history, [("first q", "ans-1")])

            # Poll 2: wake(rc=3) drives start/stop/asr/"Cancelled." without recording and preserves history.
            clk[0] = 11.1
            self.assertTrue(agent.start_turn(event(4, "wake", "w3", rc=3)))
            self.assertEqual([c[0] for c in client.calls if len(c) > 1 and c[1] == "w3"], ["start_native_assistant", "stop_native_assistant", "post_native_asr", "post_native_reply"])
            self.assertEqual(([r for r in client.reply_events if r[0] == "w3"], agent.history), ([("w3", "Cancelled.", True)], [("first q", "ans-1")]))

            # Follow-up next_round carries prior history!
            clk[0] = 11.5
            self.assertTrue(agent.start_turn(event(5, "next_round", "w4", rc=3)))
            agent.wait(3.0)
            self.assertIn("User: first q", prompts[-1])
            self.assertIn("User: follow up", prompts[-1])

            # Idle button wake(rc=3) opens mic and completes a normal voice turn.
            clk[0] = 20.0
            self.assertTrue(agent.start_turn(event(6, "wake", "w5", rc=3)))
            agent.wait(3.0)
            self.assertIn("w5", [c[1] for c in client.calls if c[0] == "start_native_assistant"])
            self.assertEqual(agent.last_reply, "ans-4")
        finally:
            agent.stop(wait=True, timeout=3.0)

    def test_path_b_standalone_click_grace_append_dedup_scroll_and_no_emitted(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            state_path, gate, sig = root / "remote_b.json", root / "gate_b", root / "sig_b"
            plan = {"turns": [
                {"events": [
                    _ev_init("cid-path-b"),
                    _ev_tool(1, "run_command", "running", tool_args={"command": "pytest"}),
                    {"_signal_file": str(sig), "_wait_file": str(gate), "_timeout_s": 8.0},
                    _ev_res("never"),
                ]},
            ]}
            sess, plan_p, log_p = _make_session(root, plan, "path_b", timeout_s=8.0)
            tracker = rs.RemoteStateTracker(path=state_path, cwd=str(root), mode="plan")
            client, clk, tx = StreamVoiceClient(), [200.0], iter(["run pytest", "follow up"])
            agent = va.VoiceAgent(
                client, lambda _s: _PCM, lambda _p: next(tx), sess,
                show_thinking=True, stream_replies=True, enable_meta_commands=True,
                state_tracker=tracker, cwd=str(root), mode="plan", monotonic=lambda: clk[0],
            )
            try:
                agent.sync_snapshot(_native_click(0, [], active=False, click_seq=4))
                self.assertTrue(agent.start_turn(event(1, "wake", "wb1", rc=1)))
                self.assertTrue(_wait_for(
                    lambda: sig.exists() and any("[run_command: pytest]" in t for _, t, _ in client.reply_events),
                ))
                stub_pid = int(sig.read_text(encoding="utf-8").strip())

                # 1. Click inside 0.35s grace window is ignored AND absorbed into baseline.
                clk[0] = 200.20
                agent.sync_snapshot(_native_click(1, [], active=True, wake_id="wb1", rc=1, click_seq=5))
                time.sleep(0.05)
                os.kill(stub_pid, 0)
                self.assertTrue(agent.busy)

                # 2. Past grace with unchanged click_seq (e.g. Scroll telemetry) stays running!
                clk[0] = 200.50
                agent.sync_snapshot(_native_click(1, [], active=True, wake_id="wb1", rc=1, click_seq=5))
                time.sleep(0.05)
                os.kill(stub_pid, 0)
                self.assertTrue(agent.busy)

                # 3. Fresh click after grace cancels & appends "\nCancelled." (final=True), and double-click dedups!
                clk[0] = 200.60
                agent.sync_snapshot(_native_click(1, [], active=True, wake_id="wb1", rc=1, click_seq=6))
                clk[0] = 200.65
                agent.sync_snapshot(_native_click(1, [], active=True, wake_id="wb1", rc=1, click_seq=7))
                self.assertTrue(_wait_dead(stub_pid))
                agent.wait(4.0)

                wb1 = [(t, f) for wid, t, f in client.reply_events if wid == "wb1"]
                finals = [chunk for chunk in wb1 if chunk[1]]
                self.assertEqual(finals, [("\nCancelled.", True)], wb1)
                self.assertEqual(agent.last_reply, "Cancelled.")
                st = rs.read_remote_state(state_path)
                self.assertEqual((st.state, st.conversation_id, st.active_tool, st.subagents), ("idle", "cid-path-b", "", ()))
                self.assertEqual(sess.conversation_id, "cid-path-b")

                # 4. Next turn resumes preserved cid-path-b.
                plan_p.write_text('{"turns": [{"events": [{"event": "result", "result": {"status": "SUCCESS", "response": "after b"}}]}]}', encoding="utf-8")
                clk[0] = 201.0
                self.assertTrue(agent.start_turn(event(2, "next_round", "wb2", rc=1)))
                agent.wait(4.0)
                self.assertEqual(agent.last_reply, "after b")
                spawns = [e for e in _read_jsonl(log_p) if e["kind"] == "spawn"]
                self.assertEqual(spawns[1]["argv"][spawns[1]["argv"].index("--resume") + 1], "cid-path-b")
            finally:
                agent.stop(wait=True, timeout=3.0)

        # 5. Path B with nothing emitted yet (show_thinking=False) posts "Cancelled." without leading newline.
        client2, clk2, in_resp2 = StreamVoiceClient(), [50.0], threading.Event()
        def _wait_resp(_p, cancel):
            in_resp2.set()
            cancel.wait(5.0)
            raise va.TurnCancelledError("crown")
        ag2 = va.VoiceAgent(
            client2, lambda _s: _PCM, lambda _p: "silent work", _wait_resp,
            show_thinking=False, stream_replies=False, monotonic=lambda: clk2[0],
        )
        try:
            self.assertTrue(ag2.start_turn(event(1, "wake", "w-empty-emit", rc=1)))
            self.assertTrue(in_resp2.wait(3.0))
            clk2[0] = 51.0
            ag2.sync_snapshot(_native_click(1, [], active=True, wake_id="w-empty-emit", rc=1, click_seq=1))
            ag2.wait(3.0)
            self.assertEqual(client2.reply_events, [("w-empty-emit", "Cancelled.", True)])
        finally:
            ag2.stop(wait=True, timeout=3.0)

    def test_voice_rewake_overlay_detached_bridge_restart_and_no_crown_cancel_flag(self):
        # 1. Voice re-wake (rc=2) while working still runs overlay "status" without killing responder!
        client, clk, in_resp, release = StreamVoiceClient(), [10.0], threading.Event(), threading.Event()
        tx = iter(["long task", "status"])
        def _resp(_p, cancel):
            in_resp.set()
            while not release.is_set() and not cancel.is_set():
                time.sleep(0.01)
            return "finished"
        ag = va.VoiceAgent(
            client, lambda _s: _PCM, lambda _p: next(tx), _resp,
            enable_meta_commands=True, enable_crown_cancel=True, monotonic=lambda: clk[0],
        )
        try:
            self.assertTrue(ag.start_turn(event(1, "wake", "w1", rc=1)))
            self.assertTrue(in_resp.wait(3.0))
            self.assertTrue(ag.start_turn(event(2, "wake", "w2", rc=2)))
            self.assertTrue(_wait_for(lambda: any("Status:" in t for wid, t, _ in client.reply_events if wid == "w2")))
            self.assertTrue(ag.busy, "voice re-wake overlay must not cancel primary")
            # Detached by overlay/captions -> crown click does NOT cancel background primary!
            clk[0] = 12.0
            ag.sync_snapshot(_native_click(2, [], active=True, wake_id="w1", rc=1, click_seq=9))
            self.assertTrue(ag.busy)
            release.set()
            ag.wait(3.0)
        finally:
            release.set()
            ag.stop(wait=True, timeout=3.0)

        # 2. Voice wake (rc=2) after exit(rc=15) listens normally (does NOT post "Cancelled.").
        client_v, clk_v, in_v = StreamVoiceClient(), [30.0], threading.Event()
        tx_v = iter(["first", "voice follow"])
        def _resp_v(p, cancel):
            if p == "first":
                in_v.set()
                cancel.wait(5.0)
                raise va.TurnCancelledError("exit")
            return "voice ok"
        ag_v = va.VoiceAgent(client_v, lambda _s: _PCM, lambda _p: next(tx_v), _resp_v, monotonic=lambda: clk_v[0])
        try:
            ag_v.start_turn(event(1, "wake", "wv1", rc=1))
            self.assertTrue(in_v.wait(3.0))
            ag_v.on_exit(_exit_event(2, "wv1", {"rc": 15, "text": "Rewakeup abort"}))
            ag_v.wait(3.0)
            clk_v[0] = 30.1
            self.assertTrue(ag_v.start_turn(event(3, "wake", "wv2", rc=2)))
            ag_v.wait(3.0)
            self.assertEqual(ag_v.last_reply, "voice ok")
            self.assertIn("wv2", [c[1] for c in client_v.calls if c[0] == "start_native_assistant"])
        finally:
            ag_v.stop(wait=True, timeout=3.0)

        # 3. enable_crown_cancel=False disables BOTH Path A and Path B; bridge restart drop never cancels.
        client_off, clk_off, in_off, rel_off = StreamVoiceClient(), [40.0], threading.Event(), threading.Event()
        tx_off = iter(["work", "ignored"])
        def _resp_off(p, cancel):
            in_off.set()
            while not rel_off.is_set() and not cancel.is_set():
                time.sleep(0.01)
            if cancel.is_set():
                raise va.TurnCancelledError("cancelled")
            return "still ok"
        ag_off = va.VoiceAgent(
            client_off, lambda _s: _PCM, lambda _p: next(tx_off), _resp_off,
            enable_crown_cancel=False, monotonic=lambda: clk_off[0],
        )
        try:
            ag_off.sync_snapshot(_native_click(0, [], active=False, click_seq=5))
            ag_off.start_turn(event(1, "wake", "wo1", rc=1))
            self.assertTrue(in_off.wait(3.0))
            # Path B disabled: click after grace does NOT cancel!
            clk_off[0] = 45.0
            ag_off.sync_snapshot(_native_click(1, [], active=True, wake_id="wo1", rc=1, click_seq=6))
            # Bridge restart (click_seq drops to 0) does NOT cancel!
            ag_off.sync_snapshot(_native_click(1, [], active=True, wake_id="wo1", rc=1, click_seq=0))
            self.assertTrue(ag_off.busy)
            # Path A disabled: exit(rc=15) + wake(rc=3) opens mic normally instead of posting "Cancelled."!
            ag_off.on_exit(_exit_event(2, "wo1", {"rc": 15, "text": "Rewakeup abort"}))
            ag_off.wait(3.0)
            rel_off.set()
            self.assertTrue(ag_off.start_turn(event(3, "wake", "wo2", rc=3)))
            ag_off.wait(3.0)
            self.assertIn("wo2", [c[1] for c in client_off.calls if c[0] == "start_native_assistant"])
            self.assertEqual(ag_off.last_reply, "still ok")
        finally:
            rel_off.set()
            ag_off.stop(wait=True, timeout=3.0)

    def test_cross_path_dedup_and_captions_detached_protection(self):
        # 1. Path B already posted "\nCancelled." on w1 -> subsequent exit(rc=15) + wake(rc=3) does NOT duplicate!
        client, clk, in_resp = StreamVoiceClient(), [10.0], threading.Event()
        tx = iter(["slow", "fresh after cancel"])
        def _resp(p, cancel):
            if p == "slow":
                in_resp.set()
                cancel.wait(5.0)
                raise va.TurnCancelledError("crown")
            return "fresh ok"
        ag = va.VoiceAgent(
            client, lambda _s: _PCM, lambda _p: next(tx), _resp,
            show_thinking=True, stream_replies=True, monotonic=lambda: clk[0],
        )
        try:
            ag.start_turn(event(1, "wake", "w1", rc=1))
            self.assertTrue(in_resp.wait(3.0))
            clk[0] = 11.0
            ag.sync_snapshot(_native_click(1, [], active=True, wake_id="w1", rc=1, click_seq=1))
            ag.wait(3.0)
            self.assertEqual([r for r in client.reply_events if r[2]], [("w1", "\nCancelled.", True)])
            # Late exit(rc=15) + idle wake(rc=3) must NOT post a second "Cancelled."!
            ag.on_exit(_exit_event(2, "w1", {"rc": 15, "text": "Rewakeup abort"}))
            ag.start_turn(event(3, "wake", "w2", rc=3))
            ag.wait(3.0)
            self.assertEqual(ag.last_reply, "fresh ok")
            self.assertEqual(len([r for r in client.reply_events if "Cancelled." in r[1]]), 1)
        finally:
            ag.stop(wait=True, timeout=3.0)

        # 2. Captions (0x13) takeover detaches 0x0d -> neither crown click nor exit(rc=15) cancels background work!
        client_cap, clk_cap, in_cap, rel_cap = StreamVoiceClient(), [20.0], threading.Event(), threading.Event()
        client_cap.get_captions = lambda: {"active": True, "phase": "active"}
        def _cap_resp(_p, cancel):
            in_cap.set()
            while not rel_cap.is_set() and not cancel.is_set():
                time.sleep(0.01)
            return "bg done"
        ag_cap = va.VoiceAgent(
            client_cap, lambda _s: _PCM, lambda _p: "bg work", _cap_resp,
            enable_meta_commands=True, monotonic=lambda: clk_cap[0],
        )
        try:
            ag_cap.start_turn(event(1, "wake", "wc1", rc=1))
            self.assertTrue(in_cap.wait(3.0))
            ag_cap.sync_snapshot(_native_click(1, [], active=False, wake_id="wc1", click_seq=0))
            clk_cap[0] = 22.0
            ag_cap.sync_snapshot(_native_click(1, [], active=True, wake_id="wc1", rc=1, click_seq=1))
            ag_cap.on_exit(_exit_event(2, "wc1", {"rc": 15, "text": "Rewakeup abort"}))
            self.assertTrue(ag_cap.busy, "detached 0x13 session must survive crown click and exit")
            rel_cap.set()
            ag_cap.wait(3.0)
        finally:
            rel_cap.set()
            ag_cap.stop(wait=True, timeout=3.0)

    def test_audit_p1_thinking_window_and_inflight_path_b_to_path_a_handoff(self):
        # 1a & 1b. Path A and Path B while Thinking... POST is in-flight (before invoke_responder).
        for mode in ("path_a", "path_b"):
            in_think, go_think, clk = threading.Event(), threading.Event(), [10.0]
            class GateClient(StreamVoiceClient):
                def post_native_reply(self, wid, text, query="", final=True):
                    if wid == "wt" and text == va.THINKING_TEXT and not final:
                        in_think.set(); go_think.wait(4.0)
                    return super().post_native_reply(wid, text, query, final=final)
            c, resp_mock = GateClient(), mock.Mock(return_value="should not run")
            tx = iter(["seed", "think q"])
            ag = va.VoiceAgent(
                c, lambda _s: _PCM, lambda _p: next(tx),
                lambda p, _cx: "s1" if p == "seed" else resp_mock(p),
                history_ttl_s=0.0, show_thinking=True, stream_replies=True, monotonic=lambda: clk[0],
            )
            try:
                ag.start_turn(event(1, "wake", "ws", rc=1)); ag.wait(3.0)
                ag.start_turn(event(2, "next_round", "wt", rc=1))
                self.assertTrue(in_think.wait(3.0))
                if mode == "path_a":
                    ag.on_exit(_exit_event(3, "wt", {"rc": 15, "text": "Rewakeup abort"}))
                    go_think.set()
                    self.assertTrue(ag.start_turn(event(4, "wake", "wb", rc=3)))
                    self.assertEqual(([r for r in c.reply_events if r[0] == "wb"], ag.history), ([("wb", "Cancelled.", True)], [("seed", "s1")]))
                    self.assertEqual([x[0] for x in c.calls if len(x) > 1 and x[1] == "wb"], ["start_native_assistant", "stop_native_assistant", "post_native_asr", "post_native_reply"])
                else:
                    clk[0] = 11.0
                    ag.sync_snapshot(_native_click(2, [], active=True, wake_id="wt", rc=1, click_seq=1))
                    go_think.set(); ag.wait(3.0)
                    self.assertEqual([r for r in c.reply_events if r[0] == "wt" and r[2]], [("wt", "\nCancelled.", True)])
                resp_mock.assert_not_called()
            finally:
                go_think.set(); ag.stop(wait=True, timeout=3.0)

        # 2a (w1 gets 409 -> w2 posts Cancelled.) & 2b (w1 gets 202 -> w2 skips duplicate).
        for w1_status in (409, 202):
            in_resp, in_post, go_post, clk = threading.Event(), threading.Event(), threading.Event(), [20.0]
            class RaceClient(StreamVoiceClient):
                def post_native_reply(self, wid, text, query="", final=True):
                    if wid == "wr1" and final and "Cancelled." in text:
                        in_post.set(); go_post.wait(4.0)
                        if w1_status == 409:
                            raise rayneo_dictate.BridgeHTTPError(409, {"error": "round changed"})
                    return super().post_native_reply(wid, text, query, final=final)
            c2 = RaceClient()
            def _slow(_p, cancel, ir=in_resp):
                ir.set(); cancel.wait(4.0); raise va.TurnCancelledError("crown")
            ag2 = va.VoiceAgent(c2, lambda _s: _PCM, lambda _p: "go", _slow, show_thinking=True, monotonic=lambda: clk[0])
            try:
                ag2.start_turn(event(1, "wake", "wr1", rc=1))
                self.assertTrue(in_resp.wait(3.0))
                clk[0] = 21.0
                ag2.sync_snapshot(_native_click(1, [], active=True, wake_id="wr1", rc=1, click_seq=1))
                self.assertTrue(in_post.wait(3.0))
                ag2.on_exit(_exit_event(2, "wr1", {"rc": 15, "text": "Rewakeup abort"}))
                btn_res = []
                t_btn = threading.Thread(target=lambda: btn_res.append(ag2.start_turn(event(3, "wake", "wr2", rc=3))), daemon=True)
                t_btn.start(); time.sleep(0.05); go_post.set(); t_btn.join(3.0); ag2.wait(3.0)
                self.assertEqual(btn_res, [True])
                w2_ops = [x[0] for x in c2.calls if len(x) > 1 and x[1] == "wr2"]
                self.assertEqual(w2_ops, ["start_native_assistant", "stop_native_assistant", "post_native_asr", "post_native_reply"] if w1_status == 409 else ["exit_native"])
                finals = [r for r in c2.reply_events if r[2]]
                self.assertEqual(finals, [("wr2", "Cancelled.", True)] if w1_status == 409 else [("wr1", "\nCancelled.", True)])
                self.assertEqual(c2.exit_calls, [] if w1_status == 409 else ["wr2"])
            finally:
                go_post.set(); ag2.stop(wait=True, timeout=3.0)

    def test_audit_p2_stale_guard_direct_cancel_and_bridge_timestamps(self):
        # 3 & 4. Stale worker guard + join timeout skips Cancelled./idle + direct_active_cancel atomically cancels.
        with tempfile.TemporaryDirectory() as tmp:
            st_p = Path(tmp) / "st.json"
            tracker = rs.RemoteStateTracker(path=st_p, cwd=tmp, mode="plan", state="tool")
            c_g = StreamVoiceClient()
            ag_g = va.VoiceAgent(c_g, lambda _s: _PCM, lambda _p: "q", lambda _p, _c: "ok", state_tracker=tracker)
            old_ev, new_ev = threading.Event(), threading.Event()
            ag_g._in_responder, ag_g._crown_cancel_event = True, new_ev
            cc.finish_crown_inference(ag_g, "old", old_ev, threading.Event())
            self.assertTrue(ag_g._in_responder and ag_g._crown_cancel_event is new_ev)

            # Direct active cancel sets _cancel_event atomically under _lock.
            ag_g._wake_id, ag_g._capturing = "wa1", False
            ag_g._stop_event, ag_g._cancel_event, ag_g._reply_suppressed = threading.Event(), threading.Event(), threading.Event()
            with ag_g._lock:
                claimed, src = cc.try_consume_crown_button_wake(ag_g, event(2, "wake", "wa2", rc=3))
                self.assertTrue(claimed and src == "wa1" and ag_g._cancel_event.is_set())

            # Join timeout must NOT post Cancelled. or flip state_tracker to idle.
            with mock.patch.object(ag_g, "_cancel_primary_and_wait", return_value=False):
                self.assertTrue(cc.complete_crown_button_cancel(ag_g, "wa2", "wa1", lambda _m: None))
            self.assertEqual((c_g.reply_events, rs.read_remote_state(st_p).state), ([], "tool"))
            ag_g.stop(wait=True, timeout=2.0)

        # 5. Bridge timestamps under slow poll (>=2s), idle wake rc=3 delayed KEY_PRESS, and sequence-drop reset.
        clk, wall, in_r = [100.0], [1700000010.0], threading.Event()
        c_ts = StreamVoiceClient()
        def _resp_ts(p, cancel):
            if p == "long":
                in_r.set(); cancel.wait(5.0); raise va.TurnCancelledError("crown")
            return "ok"
        tx_ts = iter(["long", "idle q", "after restart"])
        ag_ts = va.VoiceAgent(c_ts, lambda _s: _PCM, lambda _p: next(tx_ts), _resp_ts, monotonic=lambda: clk[0], wall_time=lambda: wall[0])
        try:
            w1 = {**event(1, "wake", "wt1", rc=1), "receivedAt": 1700000010.0}
            ag_ts.start_turn(w1); self.assertTrue(in_r.wait(3.0))
            # Path A with 3s poll delay: bridge timestamps 35ms apart still pair cleanly!
            ag_ts.on_exit(_exit_event(2, "wt1", {"rc": 15, "text": "Rewakeup abort"}, received_at=1700000010.500))
            ag_ts.wait(3.0)
            clk[0], wall[0] = 103.5, 1700000013.5
            w2 = {**event(3, "wake", "wt2", rc=3), "receivedAt": 1700000010.535}
            self.assertTrue(ag_ts.start_turn(w2))
            self.assertEqual([r for r in c_ts.reply_events if r[0] == "wt2"], [("wt2", "Cancelled.", True)])
            # Idle wake rc=3 whose +63ms KEY_PRESS is polled after capture + 0.5s grace must NOT cancel itself!
            in_r.clear(); clk[0], wall[0] = 110.0, 1700000020.0
            w3 = {**event(4, "wake", "wt3", rc=3), "receivedAt": 1700000020.0}
            ag_ts.responder = lambda _p, c: (in_r.set(), c.wait(5.0), (_ for _ in ()).throw(va.TurnCancelledError("c")))
            ag_ts.start_turn(w3); self.assertTrue(in_r.wait(3.0))
            clk[0], wall[0] = 111.5, 1700000021.5
            ag_ts.sync_snapshot(_native_click(4, [], active=True, wake_id="wt3", rc=3, click_seq=1, click_ts=1700000020.063))
            self.assertTrue(ag_ts.busy, "delayed KEY_PRESS from idle wake rc=3 must not cancel turn it started")
            # Real click after grace DOES cancel!
            ag_ts.sync_snapshot(_native_click(4, [], active=True, wake_id="wt3", rc=3, click_seq=2, click_ts=1700000021.5))
            ag_ts.wait(3.0)
            self.assertEqual([r for r in c_ts.reply_events if r[0] == "wt3" and r[2]], [("wt3", "Cancelled.", True)])
            # Sequence drop (bridge restart) clears armed _interrupt_until!
            ag_ts._crown_cancel._interrupt_until = 999.0
            ag_ts.sync_snapshot(_native_click(0, [], active=False, click_seq=0, click_ts=None))
            self.assertFalse(ag_ts._crown_cancel.is_interrupt_pending(112.0))
        finally:
            ag_ts.stop(wait=True, timeout=3.0)


if __name__ == "__main__":
    unittest.main()
