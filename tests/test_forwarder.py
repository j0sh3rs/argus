"""Behavior tests for forwarder.py. Run: python -m unittest discover tests

Needs aiohttp importable (the forwarder imports it at module load).
"""

import asyncio
import importlib.util
import os
import tempfile
import unittest
from pathlib import Path

SRC = Path(__file__).parent.parent / "charts/argus/files/forwarder.py"
spec = importlib.util.spec_from_file_location("forwarder", SRC)
fw = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fw)


class FakeResp:
    def __init__(self, status=200, body=None):
        self.status, self._body, self.headers = status, body or {}, {}

    async def json(self):
        return self._body

    async def text(self):
        return str(self._body)


class FakeSession:
    """Records calls; per-method response override via `.responses`."""

    def __init__(self):
        self.calls, self.responses = [], {}

    async def _call(self, method, url, **kw):
        self.calls.append((method, url, kw))
        await asyncio.sleep(0)  # yield so concurrent callers interleave
        return self.responses.get(method, FakeResp())

    async def put(self, url, **kw):
        return await self._call("put", url, **kw)

    async def patch(self, url, **kw):
        return await self._call("patch", url, **kw)

    async def post(self, url, **kw):
        return await self._call("post", url, **kw)


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        fw.PROPOSALS_DB = os.path.join(self.tmp.name, "p.db")
        fw.GITHUB_TOKEN = "t"
        fw.HINDSIGHT_URL = ""
        self.addCleanup(self.tmp.cleanup)

    def proposal(self):
        return fw._create_proposal(
            fingerprint="fp", alertname="A", severity="warning", namespace="ns",
            repo="o/r", pr_url="https://github.com/o/r/pull/1", pr_number=1, triage="t",
        )


class ProposalTransition(Base):
    def test_concurrent_approvals_merge_once(self):
        pid, s = self.proposal(), FakeSession()

        async def go():
            return await asyncio.gather(
                *(fw._transition_proposal(s, pid, "approve", a) for a in ("discord", "rest")),
                return_exceptions=True,
            )

        results = asyncio.run(go())
        self.assertEqual(sum(c[0] == "put" for c in s.calls), 1)
        self.assertEqual(sum(isinstance(r, fw.ProposalNotPending) for r in results), 1)
        self.assertEqual(fw._get_proposal(pid)["status"], "merged")

    def test_reject_and_revise_set_status(self):
        s = FakeSession()
        a, b = self.proposal(), self.proposal()
        asyncio.run(fw._transition_proposal(s, a, "reject", "x"))
        asyncio.run(fw._transition_proposal(s, b, "revise", "x"))
        self.assertEqual(fw._get_proposal(a)["status"], "rejected")
        self.assertEqual(fw._get_proposal(b)["status"], "needs-revision")

    def test_missing_proposal(self):
        with self.assertRaises(fw.ProposalNotFound):
            asyncio.run(fw._transition_proposal(FakeSession(), 99, "approve", "x"))


class Notifications(Base):
    def test_buttons_only_on_last_discord_chunk(self):
        s = FakeSession()
        asyncio.run(fw._post_discord(s, "http://w", "x" * (fw.DISCORD_MAX + 5), {"components": [1]}))
        payloads = [c[2]["json"] for c in s.calls]
        self.assertEqual(len(payloads), 2)
        self.assertNotIn("components", payloads[0])
        self.assertIn("components", payloads[1])

    def test_sinks_detects_slack_only(self):
        fw._DEFAULT_WEBHOOK = ""
        fw.CHANNEL_WEBHOOKS = {k: "" for k in fw.CHANNEL_WEBHOOKS}
        fw.SLACK_BOT_TOKEN, fw.SLACK_CHANNELS["warning"] = "xoxb", "C1"
        self.assertEqual(fw._sinks(), (False, True))


class IncidentMemory(Base):
    def test_triage_memo_survives_reopen_and_pops_once(self):
        fw._remember_triage("fp", "verdict")
        self.assertEqual(fw._pop_triage("fp"), "verdict")
        self.assertEqual(fw._pop_triage("fp"), "")

    def test_recall_distinguishes_failure_from_empty(self):
        fw.HINDSIGHT_URL = "http://h"
        alert = {"labels": {"alertname": "A"}}
        s = FakeSession()
        s.responses["post"] = FakeResp(404)
        self.assertEqual(asyncio.run(fw._recall_incidents(s, alert)), "")
        s.responses["post"] = FakeResp(500)
        self.assertIsNone(asyncio.run(fw._recall_incidents(s, alert)))

    def test_recall_respects_char_budget(self):
        fw.HINDSIGHT_URL, fw.HINDSIGHT_RECALL_MAX_CHARS = "http://h", 30
        s = FakeSession()
        s.responses["post"] = FakeResp(200, {"results": [{"text": "a" * 100}, {"text": "short"}]})
        out = asyncio.run(fw._recall_incidents(s, {"labels": {}}))
        self.assertEqual(out, "- short")


class RetainTriage(Base):
    def test_same_verdict_retained_once_changed_verdict_again(self):
        fw.HINDSIGHT_URL = "http://h"
        fw._last_retained_sig.clear()
        alert = {"labels": {"alertname": "A"}, "startsAt": "t"}
        s = FakeSession()

        def retain(text):
            asyncio.run(fw._retain_triage(s, alert, "fp-dedupe", fw.Investigation(text, True)))

        retain("**Verdict**: transient - blip")
        retain("**Verdict**: transient - different prose")
        self.assertEqual(len(s.calls), 1)
        retain("**Verdict**: real - now broken")
        self.assertEqual(len(s.calls), 2)
        # the persisted memo still holds the latest verdict for resolutions
        self.assertIn("real", fw._pop_triage("fp-dedupe"))

    def test_failed_investigation_not_retained(self):
        fw.HINDSIGHT_URL = "http://h"
        s = FakeSession()
        asyncio.run(fw._retain_triage(s, {"labels": {}}, "fp-x", fw.Investigation("_Holmes timed out_", False)))
        self.assertEqual(s.calls, [])


class Investigate(Base):
    def test_finish_reason_not_stop_is_not_ok(self):
        s = FakeSession()
        s.responses["post"] = FakeResp(200, {"response": "partial", "metadata": {"finish_reason": "length"}})
        inv = asyncio.run(fw._investigate(s, {"labels": {}}))
        self.assertFalse(inv.ok)

    def test_http_error_is_not_ok(self):
        s = FakeSession()
        s.responses["post"] = FakeResp(500, {})
        self.assertFalse(asyncio.run(fw._investigate(s, {"labels": {}})).ok)


if __name__ == "__main__":
    unittest.main()
