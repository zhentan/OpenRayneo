"""Targeted regression tests for Round 2 Smart Crown cancel race & restart edge cases."""

from __future__ import annotations

import sys
import threading
import unittest
from pathlib import Path

TESTS_DIR = Path(__file__).resolve().parent
GLUE_DIR = TESTS_DIR.parent
for _p in (str(TESTS_DIR), str(GLUE_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from test_crown_cancel import _exit_event, _native_click  # noqa: E402
from test_desktop_glue import event  # noqa: E402
from test_voice_agent_ux import StreamVoiceClient  # noqa: E402
from test_voice_remote import _PCM  # noqa: E402
import rayneo_dictate  # noqa: E402
import rayneo_voice_agent as va  # noqa: E402


class CrownCancelRaceRegressionTests(unittest.TestCase):
    def test_path_b_409_finishing_before_poll_still_arms_path_a_for_button_wake(self):
        """Finding #1 (P1): Path B 409 completes & _run_turn exits before exit(rc=15) is polled."""
        in_resp = threading.Event()
        clk = [10.0]

        class RejectCancelClient(StreamVoiceClient):
            def post_native_reply(self, wid, text, query="", final=True):
                if wid == "w1" and final and "Cancelled." in text:
                    raise rayneo_dictate.BridgeHTTPError(409, {"error": "round changed"})
                return super().post_native_reply(wid, text, query, final=final)

        w0 = event(2, "wake", "w0", rc=1)
        w1 = event(3, "next_round", "w1", rc=1)
        ex = _exit_event(4, "w1", {"rc": 15, "text": "Rewakeup abort"})
        w2 = event(5, "wake", "w2", rc=3)
        client = RejectCancelClient([
            _native_click(1, [], click_seq=0),
            _native_click(5, [w1, ex, w2], active=True, wake_id="w2", rc=3, click_seq=1),
        ])
        tx = iter(["seed", "long task"])

        def _resp(prompt, cancel):
            if prompt == "seed":
                return "s1"
            in_resp.set()
            cancel.wait(4.0)
            raise va.TurnCancelledError("crown")

        ag = va.VoiceAgent(
            client, lambda _s: _PCM, lambda _p: next(tx), _resp,
            history_ttl_s=0.0, show_thinking=True, stream_replies=True, monotonic=lambda: clk[0],
        )
        poller = rayneo_dictate.CrownPoller(client, ag.start_turn, on_exit=ag.on_exit)
        try:
            ag.sync_snapshot(poller.poll_once())  # baseline seq=1
            self.assertTrue(ag.start_turn(w0))
            ag.wait(3.0)
            self.assertEqual(ag.history, [("seed", "s1")])

            self.assertTrue(ag.start_turn(w1))
            self.assertTrue(in_resp.wait(3.0))

            # Path B triggers, gets HTTP 409, and primary thread COMPLETELY exits before poll runs!
            clk[0] = 11.0
            ag.sync_snapshot(_native_click(3, [w1], active=True, wake_id="w1", rc=1, click_seq=1))
            ag.wait(3.0)
            self.assertFalse(ag.busy)
            self.assertIsNone(ag._wake_id)

            # Next poll dispatches exit(rc=15, w1) + wake(rc=3, w2): Path A drives start/stop/asr/reply on w2!
            clk[0] = 11.2
            ag.sync_snapshot(poller.poll_once())
            self.assertEqual([r for r in client.reply_events if r[0] == "w2"], [("w2", "Cancelled.", True)])
            self.assertEqual([c[0] for c in client.calls if len(c) > 1 and c[1] == "w2"],
                             ["start_native_assistant", "stop_native_assistant", "post_native_asr", "post_native_reply"])
            self.assertEqual(ag.history, [("seed", "s1")])
            self.assertEqual(client.exit_calls, [])
        finally:
            ag.stop(wait=True, timeout=3.0)

    def test_bridge_restart_poll_order_clears_armed_interrupt_before_sync_snapshot(self):
        """Finding #3 (P2): start_turn(wake seq=1) runs before sync_snapshot on bridge restart."""
        in_resp = threading.Event()
        clk = [100.0]
        w1 = {**event(10, "wake", "w1", rc=1), "receivedAt": 1700000010.0}
        ex = _exit_event(11, "w1", {"rc": 15, "text": "Rewakeup abort"}, received_at=1700000010.5)
        # Bridge restarted: sequence dropped from 11 -> 1; user presses button while idle!
        w_new = {**event(1, "wake", "w-new", rc=3), "receivedAt": 1700000011.0}
        client = StreamVoiceClient([
            _native_click(9, [], click_seq=0),
            _native_click(11, [w1, ex], active=False, wake_id="w1", click_seq=0),
            _native_click(1, [w_new], active=True, wake_id="w-new", rc=3, click_seq=0),
        ])
        tx = iter(["old work", "fresh after restart"])

        def _resp(prompt, cancel):
            if prompt == "old work":
                in_resp.set()
                cancel.wait(4.0)
                raise va.TurnCancelledError("exit")
            return "fresh ok"

        ag = va.VoiceAgent(client, lambda _s: _PCM, lambda _p: next(tx), _resp, monotonic=lambda: clk[0])
        poller = rayneo_dictate.CrownPoller(client, ag.start_turn, on_exit=ag.on_exit)
        try:
            ag.sync_snapshot(poller.poll_once())  # baseline seq=9
            self.assertTrue(ag.start_turn(w1))
            self.assertTrue(in_resp.wait(3.0))

            # Poll delivers exit(rc=15, seq=11), arming _interrupt_until & _interrupt_exit_seq=11.
            ag.sync_snapshot(poller.poll_once())
            ag.wait(3.0)
            self.assertTrue(ag._crown_cancel.is_interrupt_pending(clk[0]))

            # Post-restart poll: sequence=1 <= 11 arrives in start_turn BEFORE sync_snapshot!
            clk[0] = 100.5
            ag.sync_snapshot(poller.poll_once())
            ag.wait(3.0)
            self.assertIn("w-new", [c[1] for c in client.calls if c[0] == "start_native_assistant"])
            self.assertEqual(ag.last_reply, "fresh ok")
            self.assertEqual([r for r in client.reply_events if "Cancelled." in r[1]], [])
        finally:
            ag.stop(wait=True, timeout=3.0)

    def test_equal_real_epoch_ms_timestamps_pair_across_slow_poll_while_mock_sentinels_expire(self):
        """Finding #4 (P2): same real Unix ms (>=1e9) pairs across slow poll; mock 1.0 still expires."""
        # 1. Real Unix epoch equal ms across 3.0s poll delay -> pairs as Path A!
        clk, in_r = [50.0], threading.Event()
        c_real = StreamVoiceClient()

        def _slow(_p, cancel):
            in_r.set()
            cancel.wait(4.0)
            raise va.TurnCancelledError("exit")

        ag_real = va.VoiceAgent(c_real, lambda _s: _PCM, lambda _p: "work", _slow, monotonic=lambda: clk[0])
        try:
            ag_real.start_turn({**event(1, "wake", "w1", rc=1), "receivedAt": 1700000010.0})
            self.assertTrue(in_r.wait(3.0))
            ag_real.on_exit(_exit_event(2, "w1", {"rc": 15, "text": "Rewakeup abort"}, received_at=1700000010.500))
            ag_real.wait(3.0)
            clk[0] = 53.5  # > 2.0s monotonic poll delay, but same bridge millisecond!
            self.assertTrue(ag_real.start_turn({**event(3, "wake", "w2", rc=3), "receivedAt": 1700000010.500}))
            self.assertEqual([r for r in c_real.reply_events if r[0] == "w2"], [("w2", "Cancelled.", True)])
            self.assertEqual([c[0] for c in c_real.calls if len(c) > 1 and c[1] == "w2"],
                             ["start_native_assistant", "stop_native_assistant", "post_native_asr", "post_native_reply"])
        finally:
            ag_real.stop(wait=True, timeout=3.0)

        # 2. Mock sentinel equal timestamps (1.0 < 1e9) after 3.0s monotonic expiry -> opens mic normally!
        clk2, in_r2 = [60.0], threading.Event()
        c_mock = StreamVoiceClient()
        tx2 = iter(["work", "idle mock"])

        def _resp2(p, cancel):
            if p == "work":
                in_r2.set()
                cancel.wait(4.0)
                raise va.TurnCancelledError("exit")
            return "mock ok"

        ag_mock = va.VoiceAgent(c_mock, lambda _s: _PCM, lambda _p: next(tx2), _resp2, monotonic=lambda: clk2[0])
        try:
            ag_mock.start_turn(event(1, "wake", "wm1", rc=1))
            self.assertTrue(in_r2.wait(3.0))
            ag_mock.on_exit(_exit_event(2, "wm1", {"rc": 15, "text": "Rewakeup abort"}, received_at=1.0))
            ag_mock.wait(3.0)
            clk2[0] = 63.5  # expired monotonic window; mock 1.0 must NOT keep window open!
            self.assertTrue(ag_mock.start_turn(event(3, "wake", "wm2", rc=3)))
            ag_mock.wait(3.0)
            self.assertIn("wm2", [c[1] for c in c_mock.calls if c[0] == "start_native_assistant"])
            self.assertEqual(ag_mock.last_reply, "mock ok")
        finally:
            ag_mock.stop(wait=True, timeout=3.0)

    def test_path_a_409_does_not_arm_undelivered_cancel_for_subsequent_button_wake(self):
        """Round 3 P2: Path A reply 409 on w2 must NOT re-arm Path A and swallow rapid w3."""
        in_resp, clk = threading.Event(), [10.0]

        class RejectW2Client(StreamVoiceClient):
            def post_native_reply(self, wid, text, query="", final=True):
                if wid == "w2":
                    raise rayneo_dictate.BridgeHTTPError(409, {"error": "w2 superseded by w3"})
                return super().post_native_reply(wid, text, query, final=final)

        client = RejectW2Client()
        tx = iter(["long work", "fresh prompt on w3"])

        def _resp(prompt, cancel):
            if prompt == "long work":
                in_resp.set()
                cancel.wait(4.0)
                raise va.TurnCancelledError("crown")
            return "w3 ok"

        ag = va.VoiceAgent(client, lambda _s: _PCM, lambda _p: next(tx), _resp, monotonic=lambda: clk[0])
        try:
            self.assertTrue(ag.start_turn(event(1, "wake", "w1", rc=1)))
            self.assertTrue(in_resp.wait(3.0))

            # Path A cancels w1; w2's "Cancelled." gets 409 because a rapid second press (w3) superseded w2.
            ag.on_exit(_exit_event(2, "w1", {"rc": 15, "text": "Rewakeup abort"}))
            self.assertTrue(ag.start_turn(event(3, "wake", "w2", rc=3)))
            self.assertFalse(ag.busy)

            # w2's queued exit(rc=15) must NOT re-arm Path A; rapid w3 must open the mic and answer!
            ag.on_exit(_exit_event(4, "w2", {"rc": 15, "text": "Rewakeup abort"}))
            self.assertTrue(ag.start_turn(event(5, "wake", "w3", rc=3)))
            ag.wait(3.0)
            self.assertIn("w3", [c[1] for c in client.calls if c[0] == "start_native_assistant"])
            self.assertEqual(ag.last_reply, "w3 ok")
            self.assertEqual([r for r in client.reply_events if "Cancelled." in r[1]], [])
        finally:
            ag.stop(wait=True, timeout=3.0)

    def test_path_a_handshake_409_on_start_or_asr_aborts_cleanly_without_leaking_capture(self):
        """Strix OS Path A handshake: 409 on start or ASR aborts cleanly (and stops capture if started)."""
        for fail_stage in ("start", "asr"):
            in_resp, clk = threading.Event(), [10.0]

            class FailHandshakeClient(StreamVoiceClient):
                def start_native_assistant(self, wake_id, duration=120):
                    if wake_id == "w2" and fail_stage == "start":
                        self.calls.append(("start_native_assistant", wake_id, duration))
                        raise rayneo_dictate.BridgeHTTPError(409, {"error": "superseded"})
                    return super().start_native_assistant(wake_id, duration=duration)

                def post_native_asr(self, wake_id, text, final=True):
                    if wake_id == "w2" and fail_stage == "asr":
                        self.calls.append(("post_native_asr", wake_id, text, final))
                        raise rayneo_dictate.BridgeHTTPError(409, {"error": "superseded"})
                    return super().post_native_asr(wake_id, text, final=final)

            client = FailHandshakeClient()
            tx = iter(["long work", "fresh prompt on w3"])
            rec_calls = []

            def _rec(_s):
                rec_calls.append("rec")
                return _PCM

            def _resp(prompt, cancel):
                if prompt == "long work":
                    in_resp.set()
                    cancel.wait(4.0)
                    raise va.TurnCancelledError("crown")
                return f"w3-{fail_stage}-ok"

            ag = va.VoiceAgent(client, _rec, lambda _p: next(tx), _resp, monotonic=lambda: clk[0])
            try:
                self.assertTrue(ag.start_turn(event(1, "wake", "w1", rc=1)))
                self.assertTrue(in_resp.wait(3.0))
                ag.on_exit(_exit_event(2, "w1", {"rc": 15, "text": "Rewakeup abort"}))
                self.assertTrue(ag.start_turn(event(3, "wake", "w2", rc=3)))
                w2_ops = [c[0] for c in client.calls if len(c) > 1 and c[1] == "w2"]
                expected = (
                    ["start_native_assistant"] if fail_stage == "start"
                    else ["start_native_assistant", "stop_native_assistant", "post_native_asr"]
                )
                self.assertEqual(w2_ops, expected, fail_stage)
                self.assertEqual(len(rec_calls), 1, "Path A cancel must never invoke PipeWireRecorder")

                # Subsequent rapid w3 still opens mic and answers normally.
                ag.on_exit(_exit_event(4, "w2", {"rc": 15, "text": "Rewakeup abort"}))
                self.assertTrue(ag.start_turn(event(5, "wake", "w3", rc=3)))
                ag.wait(3.0)
                self.assertEqual(ag.last_reply, f"w3-{fail_stage}-ok")
                self.assertEqual(len(rec_calls), 2)
            finally:
                ag.stop(wait=True, timeout=3.0)


if __name__ == "__main__":
    unittest.main()
