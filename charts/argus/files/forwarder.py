"""Argus forwarder — Alertmanager -> HolmesGPT -> Discord, with HITL.

Phase 2: Routes triage to Discord channels by severity.
Phase 3: Resolves alert namespace to GitHub repo; Holmes opens fix PRs.
Phase 5: Alert-tuning assessment in every triage.
Phase 4: Human-in-the-loop approve/reject via Discord buttons.
Phase 6: Incident memory via Hindsight (optional, HINDSIGHT_URL). Prior
  incidents are recalled into the triage prompt; triage summaries,
  resolutions, and proposal outcomes are retained into one bank.

Phase 4 architecture:
  - discord.py Client (gateway) receives button interactions natively.
  - aiohttp web server (same loop) receives Alertmanager webhooks.
  - SQLite proposals store with audit trail (lifts the pnf-ops pattern).
  - On triage containing a PR URL: insert proposal, post buttons.
  - Approve → merge PR via GitHub API (if GITHUB_TOKEN set) or mark
    approved-pending-merge.
  - Reject → record reason, optionally close the PR.

Graceful degradation: if DISCORD_BOT_TOKEN is unset, runs webhook-only
(no buttons, no interactions) — backwards compatible with phase 2/3/5.

Safety: forwarder has NO cluster RBAC. Holmes owns read-only investigation.
This service speaks HTTP to Holmes, Discord (gateway + REST), and GitHub.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import signal
import sqlite3
import time
from contextlib import closing
from datetime import datetime
from pathlib import Path
from typing import Any, NamedTuple, Optional
from urllib.parse import quote, urlparse

from aiohttp import ClientSession, ClientTimeout, web

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("argus-forwarder")

HOLMES_URL = os.environ.get("HOLMES_URL", "http://argus-holmes:80")
HOLMES_MODEL = os.environ.get("HOLMES_MODEL", "auto")
HOLMES_TIMEOUT = int(os.environ.get("HOLMES_TIMEOUT_SEC", "300"))
INVESTIGATE_SEVERITIES = {
    s.strip().lower()
    for s in os.environ.get("INVESTIGATE_SEVERITIES", "critical,warning").split(",")
    if s.strip()
}
DEDUPE_TTL = int(os.environ.get("DEDUPE_TTL_SEC", "3600"))
DISCORD_MAX = 1900

# --- Phase 2: multi-channel routing --------------------------------------- #
_DEFAULT_WEBHOOK = os.environ.get("DISCORD_WEBHOOK_DEFAULT", "")
CHANNEL_WEBHOOKS: dict[str, str] = {
    "critical": os.environ.get("DISCORD_WEBHOOK_CRITICAL", _DEFAULT_WEBHOOK),
    "warning": os.environ.get("DISCORD_WEBHOOK_WARNING", _DEFAULT_WEBHOOK),
    "info": os.environ.get("DISCORD_WEBHOOK_INFO", ""),
    "deals": os.environ.get("DISCORD_WEBHOOK_DEALS", ""),
}

# --- Changelog channel ---------------------------------------------------- #
# A running ledger of argus activity, separate from the severity-routed alert
# channels: every triage (activity feed) + every proposal lifecycle transition
# (change ledger). No-op when unset (empty webhook -> _post_discord returns).
CHANGELOG_WEBHOOK = os.environ.get("DISCORD_WEBHOOK_CHANGELOG", "")


async def _post_changelog(session: ClientSession, line: str) -> None:
    await _post_discord(session, CHANGELOG_WEBHOOK, line)
    await _post_slack(session, SLACK_CHANGELOG_CHANNEL, line)


def _no_pr_reason() -> str:
    """Why a triage produced no PR.

    Holmes can only propose a fix when the github MCP addon is on AND a token
    is present. With them off, EVERY triage ends without a PR — saying "no
    change proposed" reads as a judgement Holmes never made, so name the real
    reason instead.
    """
    if not GITHUB_TOKEN:
        return "analysis only (PR proposals disabled)"
    return "no fix proposed"


# --- Slack (dual-emit alongside Discord) ---------------------------------- #
# Every alert/changelog post also goes to Slack when a bot token + channel are
# configured. No-op when either is unset, so Discord-only keeps working.
SLACK_BOT_TOKEN = os.environ.get("SLACK_BOT_TOKEN", "")
SLACK_CHANNELS: dict[str, str] = {
    "critical": os.environ.get("SLACK_CHANNEL_CRITICAL", ""),
    "warning": os.environ.get("SLACK_CHANNEL_WARNING", ""),
    "info": os.environ.get("SLACK_CHANNEL_INFO", ""),
}
SLACK_CHANGELOG_CHANNEL = os.environ.get("SLACK_CHANNEL_CHANGELOG", "")


def _slack_channel(severity: str) -> str:
    return SLACK_CHANNELS.get(severity) or SLACK_CHANNELS.get("warning", "")


async def _post_slack(session: ClientSession, channel: str, text: str) -> None:
    if not SLACK_BOT_TOKEN or not channel:
        return
    # Discord bold (**x**) -> Slack mrkdwn (*x*); emoji shortcodes work in both.
    text = text.replace("**", "*")
    try:
        resp = await session.post(
            "https://slack.com/api/chat.postMessage",
            headers={"Authorization": f"Bearer {SLACK_BOT_TOKEN}"},
            json={"channel": channel, "text": text},
            timeout=ClientTimeout(total=20),
        )
        body = await resp.json()
        if not body.get("ok"):
            log.warning("slack post failed: %s", body.get("error"))
    except Exception as exc:  # noqa: BLE001
        log.warning("slack post error: %s", exc)

# --- Phase 3: project-agnostic repo mapping ------------------------------- #
REPO_MAPPINGS: dict[str, str] = json.loads(os.environ.get("REPO_MAPPINGS", "{}"))

# --- Phase 4: HITL bot ---------------------------------------------------- #
DISCORD_BOT_TOKEN = os.environ.get("DISCORD_BOT_TOKEN", "")
DISCORD_CONTROL_CHANNEL_ID = os.environ.get("DISCORD_CONTROL_CHANNEL_ID", "")
GITHUB_TOKEN = os.environ.get("GITHUB_TOKEN", "")
PROPOSALS_DB = os.environ.get("PROPOSALS_DB", "/data/proposals.db")

# --- Phase 6: incident memory (Hindsight) --------------------------------- #
# Unset HINDSIGHT_URL = feature off. Recall is done here (not as a Holmes
# toolset) so it costs no tool-schema tokens and can't be skipped by the model.
HINDSIGHT_URL = os.environ.get("HINDSIGHT_URL", "").rstrip("/")
HINDSIGHT_API_KEY = os.environ.get("HINDSIGHT_API_KEY", "")
HINDSIGHT_BANK = os.environ.get("HINDSIGHT_BANK", "incidents")
HINDSIGHT_RECALL_MAX_CHARS = int(os.environ.get("HINDSIGHT_RECALL_MAX_CHARS", "1500"))
HINDSIGHT_TIMEOUT = int(os.environ.get("HINDSIGHT_TIMEOUT_SEC", "20"))
# Named retain strategy from the bank's config (e.g. "document" when sharing
# a coding-agent bank whose default strategy expects git commits). "" = bank
# default.
HINDSIGHT_STRATEGY = os.environ.get("HINDSIGHT_STRATEGY", "")

_PR_URL_RE = re.compile(
    r"https?://github\.com/([\w.-]+/[\w.-]+)/pull/(\d+)", re.IGNORECASE
)

_recent: dict[str, float] = {}


def _resolve_webhook(severity: str) -> str:
    return CHANNEL_WEBHOOKS.get(severity, _DEFAULT_WEBHOOK)


async def _notify(
    session: ClientSession,
    severity: str,
    text: str,
    *,
    components: Optional[dict[str, Any]] = None,
) -> None:
    """Send to every sink for this severity. Buttons are Discord-only."""
    await _post_discord(session, _resolve_webhook(severity), text, components)
    await _post_slack(session, _slack_channel(severity), text)


def _sinks() -> tuple[bool, bool]:
    """(discord, slack) — whether any alert sink is configured."""
    has_discord = bool(_DEFAULT_WEBHOOK) or any(CHANNEL_WEBHOOKS.values())
    has_slack = bool(SLACK_BOT_TOKEN) and (
        any(SLACK_CHANNELS.values()) or bool(SLACK_CHANGELOG_CHANNEL)
    )
    return has_discord, has_slack


def _resolve_repo(namespace: str) -> str | None:
    if not REPO_MAPPINGS:
        return None
    return REPO_MAPPINGS.get(namespace) or REPO_MAPPINGS.get("default")


# --------------------------------------------------------------------------- #
#  Dedupe
# --------------------------------------------------------------------------- #


def _is_duplicate(fingerprint: str) -> bool:
    now = time.time()
    for k in [k for k, v in _recent.items() if now - v > DEDUPE_TTL]:
        _recent.pop(k, None)
    if fingerprint in _recent:
        return True
    _recent[fingerprint] = now
    return False


def _fingerprint(alert: dict[str, Any]) -> str:
    if fp := alert.get("fingerprint"):
        return fp
    labels = alert.get("labels", {})
    return hashlib.sha256(json.dumps(labels, sort_keys=True).encode()).hexdigest()[:16]


# --------------------------------------------------------------------------- #
#  Phase 4: SQLite proposals store (lifts pnf-ops pattern, made generic)
# --------------------------------------------------------------------------- #


def _db() -> sqlite3.Connection:
    Path(PROPOSALS_DB).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(PROPOSALS_DB, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS proposals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            fingerprint TEXT NOT NULL,
            alertname TEXT NOT NULL,
            severity TEXT,
            namespace TEXT,
            repo TEXT,
            pr_url TEXT,
            pr_number INTEGER,
            triage TEXT,
            status TEXT NOT NULL DEFAULT 'pending',
            actor TEXT,
            note TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_proposals_status ON proposals(status);
        CREATE INDEX IF NOT EXISTS idx_proposals_fingerprint ON proposals(fingerprint);

        CREATE TABLE IF NOT EXISTS triage_memo (
            fingerprint TEXT PRIMARY KEY,
            analysis TEXT NOT NULL,
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS approvals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            proposal_id INTEGER NOT NULL,
            state TEXT NOT NULL,
            actor TEXT NOT NULL,
            note TEXT,
            created_at TEXT NOT NULL,
            FOREIGN KEY (proposal_id) REFERENCES proposals(id)
        );
        """
    )
    conn.commit()
    return conn


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _create_proposal(
    *,
    fingerprint: str,
    alertname: str,
    severity: str,
    namespace: str,
    repo: str,
    pr_url: str,
    pr_number: Optional[int],
    triage: str,
) -> int:
    with closing(_db()) as conn:
        cur = conn.execute(
            """INSERT INTO proposals
               (fingerprint, alertname, severity, namespace, repo, pr_url,
                pr_number, triage, status, created_at, updated_at)
               VALUES (?,?,?,?,?,?,?,?,'pending',?,?)""",
            (
                fingerprint,
                alertname,
                severity,
                namespace,
                repo,
                pr_url,
                pr_number,
                triage,
                _now(),
                _now(),
            ),
        )
        conn.commit()
        proposal_id = cur.lastrowid
        assert proposal_id is not None, "INSERT succeeded but lastrowid is None"
        return proposal_id


def _get_proposal(proposal_id: int) -> Optional[sqlite3.Row]:
    with closing(_db()) as conn:
        return conn.execute(
            "SELECT * FROM proposals WHERE id=?", (proposal_id,)
        ).fetchone()


def _set_proposal_status(
    proposal_id: int, status: str, actor: str, note: str
) -> Optional[sqlite3.Row]:
    with closing(_db()) as conn:
        row = conn.execute(
            "SELECT * FROM proposals WHERE id=?", (proposal_id,)
        ).fetchone()
        if not row:
            return None
        conn.execute(
            "INSERT INTO approvals(proposal_id,state,actor,note,created_at) VALUES (?,?,?,?,?)",
            (proposal_id, status, actor, note, _now()),
        )
        conn.execute(
            "UPDATE proposals SET status=?, actor=?, note=?, updated_at=? WHERE id=?",
            (status, actor, note, _now(), proposal_id),
        )
        conn.commit()
        return conn.execute(
            "SELECT * FROM proposals WHERE id=?", (proposal_id,)
        ).fetchone()


class ProposalNotFound(Exception):
    pass


class ProposalNotPending(Exception):
    def __init__(self, row: sqlite3.Row) -> None:
        super().__init__(row["status"])
        self.row = row


_TRANSITION_EMOJI = {
    "merged": ":white_check_mark:",
    "approved-pending-merge": ":white_check_mark:",
    "rejected": ":no_entry:",
    "needs-revision": ":pencil:",
}


async def _transition_proposal(
    session: ClientSession, proposal_id: int, action: str, actor: str, note: str = ""
) -> tuple[Optional[sqlite3.Row], str, str]:
    """The one place a proposal moves out of 'pending'.

    action: approve | reject | revise. Returns (row, status, message).
    The pending->processing claim is atomic, so two concurrent callers
    (Discord button + REST) can never both merge/close the PR.
    A crash mid-transition leaves the row 'processing'; _main resets those
    to 'pending' at boot (single writer then), so the human can retry.
    """
    if action not in ("approve", "reject", "revise"):
        raise ValueError(action)
    with closing(_db()) as conn:
        claimed = conn.execute(
            "UPDATE proposals SET status='processing', actor=?, updated_at=? "
            "WHERE id=? AND status='pending'",
            (actor, _now(), proposal_id),
        ).rowcount
        conn.commit()
    row = _get_proposal(proposal_id)
    if row is None:
        raise ProposalNotFound(proposal_id)
    if not claimed:
        raise ProposalNotPending(row)

    if action == "approve":
        merged, msg = await _merge_pr(session, row["repo"], row["pr_number"])
        status = "merged" if merged else "approved-pending-merge"
    elif action == "reject":
        _, msg = await _close_pr(session, row["repo"], row["pr_number"])
        status = "rejected"
    else:
        status, msg = "needs-revision", "human requested revision"
    full = f"{note} ({msg})" if note else msg

    updated = _set_proposal_status(proposal_id, status, actor, full)
    await _retain_proposal_outcome(session, row, status, actor, full)
    await _post_changelog(
        session,
        f"{_TRANSITION_EMOJI[status]} **{status}** #{proposal_id} "
        f"`{row['alertname']}` by {actor} → {row['pr_url']}",
    )
    return updated, status, msg


def _extract_pr(triage: str) -> Optional[tuple[str, str, int]]:
    """Pull (repo, pr_url, pr_number) out of Holmes's triage response."""
    m = _PR_URL_RE.search(triage)
    if not m:
        return None
    repo, num = m.group(1), int(m.group(2))
    return repo, m.group(0), num


# --------------------------------------------------------------------------- #
#  Phase 6: incident memory (Hindsight recall + retain)
# --------------------------------------------------------------------------- #

# Latest triage per fingerprint, so a resolution can carry its verdict.
# Persisted (not in-memory) so a pod restart between firing and resolution
# doesn't drop it.
_TRIAGE_MEMO_TTL = 7 * 86400


def _remember_triage(fp: str, analysis: str) -> None:
    with closing(_db()) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO triage_memo(fingerprint,analysis,created_at) "
            "VALUES (?,?,?)",
            (fp, analysis, _now()),
        )
        cutoff = time.strftime(
            "%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - _TRIAGE_MEMO_TTL)
        )
        conn.execute("DELETE FROM triage_memo WHERE created_at < ?", (cutoff,))
        conn.commit()


def _pop_triage(fp: str) -> str:
    with closing(_db()) as conn:
        row = conn.execute(
            "SELECT analysis FROM triage_memo WHERE fingerprint=?", (fp,)
        ).fetchone()
        conn.execute("DELETE FROM triage_memo WHERE fingerprint=?", (fp,))
        conn.commit()
        return row[0] if row else ""


class Investigation(NamedTuple):
    """Holmes outcome. ok=False: `text` is an error note, not a verdict."""

    text: str
    ok: bool

# fingerprint -> signature of the last triage retained to Hindsight. Unlike
# the triage memo it survives resolution, so an alert that flaps (fires, resolves,
# re-fires with the same conclusion) is retained once, not once per firing.
_LAST_TRIAGE_MAX = 500
# shortcut: in-memory, so a forwarder restart retains one repeat per fingerprint.
_last_retained_sig: dict[str, str] = {}


def _triage_signature(analysis: str) -> str:
    """The triage verdict (real/cascade/transient), else the normalised text.

    Root-cause prose is deliberately not compared: replayed over 133 stored
    triages it never repeated verbatim, so comparing it suppressed nothing
    (the verdict alone suppressed 32%). shortcut: a changed root cause under
    an unchanged verdict is not re-retained, upgrade if that proves costly.
    """
    text = re.sub(r"[*_`]", "", analysis)
    verdict = re.search(r"verdict\W{0,4}\s*(real|cascade|transient)", text, re.I)
    if verdict:
        return verdict.group(1).lower()
    return re.sub(r"\s+", " ", text).strip().lower()

# Label keys that identify *what* broke, in priority order, for recall queries.
_SUBJECT_LABELS = (
    "deployment", "statefulset", "daemonset", "job_name", "pod",
    "container", "persistentvolumeclaim", "node", "instance", "service",
)


def _hindsight_headers() -> dict[str, str]:
    h = {"Content-Type": "application/json"}
    if HINDSIGHT_API_KEY:
        h["Authorization"] = f"Bearer {HINDSIGHT_API_KEY}"
    return h


def _hindsight_memories_url(suffix: str = "") -> str:
    bank = quote(HINDSIGHT_BANK, safe="")
    return f"{HINDSIGHT_URL}/v1/default/banks/{bank}/memories{suffix}"


async def _hindsight_post(
    session: ClientSession,
    suffix: str,
    payload: dict[str, Any],
    what: str,
    *,
    empty_on_404: bool = False,
) -> Optional[dict[str, Any]]:
    """POST to the Hindsight bank. The only place that knows URL/auth/errors.

    Returns the JSON body, or None on any failure (logged, never raised).
    empty_on_404 treats a missing bank (nothing retained yet) as {}.
    """
    try:
        resp = await session.post(
            _hindsight_memories_url(suffix),
            json=payload,
            headers=_hindsight_headers(),
            timeout=ClientTimeout(total=HINDSIGHT_TIMEOUT),
        )
        if resp.status == 404 and empty_on_404:
            return {}
        if resp.status >= 400:
            log.warning("hindsight %s HTTP %d: %s", what, resp.status, (await resp.text())[:200])
            return None
        return await resp.json()
    except Exception as exc:  # noqa: BLE001
        log.warning("hindsight %s failed: %s", what, exc)
        return None


def _alert_subject(labels: dict[str, Any]) -> str:
    parts = [f"{k}={labels[k]}" for k in _SUBJECT_LABELS if labels.get(k)]
    return ", ".join(parts[:3])


def _alert_tags(labels: dict[str, Any], kind: str) -> list[str]:
    tags = [
        "argus",
        "source:argus",
        f"kind:{kind}",
        f"alertname:{labels.get('alertname', 'unknown')}",
    ]
    if ns := labels.get("namespace"):
        tags.append(f"namespace:{ns}")
    return tags


async def _recall_incidents(
    session: ClientSession, alert: dict[str, Any]
) -> Optional[str]:
    """Prior incidents for this alert as a bullet list; '' if none, None if recall failed."""
    if not HINDSIGHT_URL:
        return ""
    labels = alert.get("labels", {})
    alertname = labels.get("alertname", "unknown")
    namespace = labels.get("namespace", "")
    subject = _alert_subject(labels)
    query = (
        f"Previous firings of the {alertname} alert"
        + (f" in namespace {namespace}" if namespace else "")
        + (f" ({subject})" if subject else "")
        + ": what was the root cause, and what fixed or resolved it?"
    )
    body = await _hindsight_post(
        session,
        "/recall",
        {"query": query, "budget": "low", "max_tokens": 1024},
        "recall",
        empty_on_404=True,
    )
    if body is None:
        return None
    results = body.get("results") or []

    lines: list[str] = []
    used = 0
    for r in results:
        text = " ".join((r.get("text") or "").split())
        if not text:
            continue
        when = (r.get("occurred_start") or r.get("mentioned_at") or "")[:10]
        line = f"- [{when}] {text}" if when else f"- {text}"
        if used + len(line) > HINDSIGHT_RECALL_MAX_CHARS:
            continue
        lines.append(line)
        used += len(line) + 1
    log.info("hindsight recall %s: %d/%d memories", alertname, len(lines), len(results))
    return "\n".join(lines)


async def _retain(
    session: ClientSession,
    content: str,
    *,
    labels: dict[str, Any],
    kind: str,
    document_id: str,
    timestamp: Optional[str] = None,
    metadata: Optional[dict[str, str]] = None,
) -> None:
    """Store one incident record. Async on the Hindsight side; never raises."""
    if not HINDSIGHT_URL:
        return
    item: dict[str, Any] = {
        "content": content,
        "context": f"argus alert triage record ({kind})",
        "document_id": document_id,
        "tags": _alert_tags(labels, kind),
        "metadata": {
            "alertname": str(labels.get("alertname", "unknown")),
            "severity": str(labels.get("severity", "unknown")),
            "namespace": str(labels.get("namespace", "")),
            "kind": kind,
            **(metadata or {}),
        },
        "timestamp": timestamp or _now(),
    }
    if HINDSIGHT_STRATEGY:
        item["strategy"] = HINDSIGHT_STRATEGY
    if await _hindsight_post(
        session, "", {"items": [item], "async": True}, f"retain {kind}"
    ) is not None:
        log.info("hindsight retain %s %s", kind, document_id)


def _alert_header(alert: dict[str, Any]) -> str:
    labels = alert.get("labels", {})
    subject = _alert_subject(labels)
    return (
        f"Alert {labels.get('alertname', 'unknown')} "
        f"(severity {labels.get('severity', 'unknown')}, "
        f"namespace {labels.get('namespace') or 'n/a'}"
        + (f", {subject}" if subject else "")
        + ")"
    )


async def _retain_triage(
    session: ClientSession, alert: dict[str, Any], fp: str, inv: Investigation
) -> None:
    if not inv.ok:  # timeout/HTTP error, not a triage
        return
    analysis = inv.text
    _remember_triage(fp, analysis)
    sig = _triage_signature(analysis)
    if _last_retained_sig.get(fp) == sig:
        log.info("retain skipped: triage for %s unchanged since last retained", fp[:12])
        return
    _last_retained_sig[fp] = sig
    while len(_last_retained_sig) > _LAST_TRIAGE_MAX:
        _last_retained_sig.pop(next(iter(_last_retained_sig)))
    started = alert.get("startsAt", "")
    summary = alert.get("annotations", {}).get("summary") or alert.get(
        "annotations", {}
    ).get("description", "")
    content = (
        f"{_alert_header(alert)} started firing at {started or 'unknown time'}."
        + (f" Alert summary: {summary}" if summary else "")
        + f"\nAutomated triage by argus/HolmesGPT:\n{analysis}"
    )
    await _retain(
        session,
        content,
        labels=alert.get("labels", {}),
        kind="triage",
        document_id=f"argus:triage:{fp}:{started}",
        timestamp=started or None,
        metadata={"fingerprint": fp},
    )


def _duration(start: str, end: str) -> str:
    try:
        s = datetime.fromisoformat(start.replace("Z", "+00:00"))
        e = datetime.fromisoformat(end.replace("Z", "+00:00"))
        mins = int((e - s).total_seconds() // 60)
    except (ValueError, TypeError):
        return ""
    return f"{mins // 60}h{mins % 60:02d}m" if mins >= 60 else f"{mins}m"


async def _retain_resolution(session: ClientSession, alert: dict[str, Any]) -> None:
    fp = _fingerprint(alert)
    started = alert.get("startsAt", "")
    ended = alert.get("endsAt", "")
    dur = _duration(started, ended)
    triage = _pop_triage(fp)
    content = (
        f"{_alert_header(alert)} resolved at {ended or 'unknown time'}"
        + (f" after firing for {dur}" if dur else "")
        + f" (started {started or 'unknown'})."
        + (
            f"\nThe argus triage for this firing had said:\n{triage[:600]}"
            if triage
            else ""
        )
    )
    await _retain(
        session,
        content,
        labels=alert.get("labels", {}),
        kind="resolved",
        document_id=f"argus:resolved:{fp}:{started}",
        timestamp=ended or None,
        metadata={"fingerprint": fp, "duration": dur},
    )


async def _retain_proposal_outcome(
    session: ClientSession, row: sqlite3.Row, status: str, actor: str, note: str
) -> None:
    labels = {
        "alertname": row["alertname"],
        "severity": row["severity"],
        "namespace": row["namespace"],
    }
    verb = {
        "merged": "approved and merged",
        "approved-pending-merge": "approved (merge pending)",
        "needs-revision": "sent back for revision",
    }.get(status, status)
    content = (
        f"The proposed fix {row['pr_url']} for alert {row['alertname']} "
        f"(namespace {row['namespace'] or 'n/a'}) was {verb} by a human "
        f"reviewer ({actor})." + (f" Note: {note}" if note else "")
    )
    await _retain(
        session,
        content,
        labels=labels,
        kind=f"proposal-{status}",
        document_id=f"argus:proposal:{row['id']}:{status}",
        metadata={"fingerprint": row["fingerprint"], "pr_url": row["pr_url"]},
    )


# --------------------------------------------------------------------------- #
#  Holmes interaction (prompt from phase 2/3/5)
# --------------------------------------------------------------------------- #


def _build_prompt(alert: dict[str, Any], history: str = "") -> str:
    labels = alert.get("labels", {})
    annotations = alert.get("annotations", {})
    namespace = labels.get("namespace", "")
    repo = _resolve_repo(namespace)

    prompt = (
        "A Prometheus alert is firing in this Kubernetes cluster. "
        "Investigate the root cause using your tools (kubectl, logs, "
        "Prometheus metrics) and produce a terse triage.\n\n"
        f"Alertname: {labels.get('alertname', 'unknown')}\n"
        f"Severity:  {labels.get('severity', 'unknown')}\n"
        f"Namespace: {namespace or 'n/a'}\n"
        f"Started:   {alert.get('startsAt', 'n/a')}\n\n"
        f"Labels:\n{json.dumps(labels, indent=2)}\n\n"
        f"Annotations:\n{json.dumps(annotations, indent=2)}\n\n"
        "Output format (keep the triage under ~600 chars):\n"
        "- **Verdict**: real / cascade / transient -- one sentence.\n"
        "- **Root cause**: one or two sentences with concrete evidence "
        "(log lines, metric values).\n"
        "- **Action**: specific -- a command to run or the next diagnostic step.\n"
        "- **Confidence**: low / medium / high.\n"
    )

    if history:
        prompt += (
            "\n**Prior incidents** (from argus's incident memory; may be "
            "unrelated -- verify against live evidence before relying on "
            "them):\n"
            f"{history}\n"
            "If one of these matches, add a **History** line naming it and "
            "what fixed it last time.\n"
        )

    if repo:
        prompt += (
            f"\n**Proposed fix**: If you can identify a specific code or config "
            f"fix, open a pull request against `{repo}` using your GitHub tools. "
            f"Target the repo's default branch. Keep the change minimal and "
            f"focused. Add a clear PR description linking back to this alert. "
            f"Include the PR URL in your triage under **Proposed fix**. "
            f"If the fix is unclear or risky, skip this — do not open "
            f"speculative PRs.\n"
        )

    prompt += (
        "\n**Alert tuning**: Also assess whether this alert is well-tuned. "
        "Query Prometheus for its firing history over the last 7 days "
        '(use metric `ALERTS{alertname="<name>"}`). If it fires frequently '
        "with transient or cascade verdicts, propose a severity downgrade, "
        "threshold adjustment, or `for:` duration increase. If it rarely "
        "fires but represents real impact, consider a severity upgrade. "
        "State your tuning recommendation under **Tuning** (or 'no change')."
    )

    return prompt


def _extract_analysis(data: Any) -> str:
    if isinstance(data, str):
        return data
    if isinstance(data, dict):
        for key in ("response", "analysis", "answer", "content", "text", "output"):
            if val := data.get(key):
                return val if isinstance(val, str) else json.dumps(val, indent=2)
    return json.dumps(data, indent=2)


async def _investigate(
    session: ClientSession, alert: dict[str, Any], history: str = ""
) -> Investigation:
    try:
        resp = await session.post(
            f"{HOLMES_URL}/api/chat",
            json={"ask": _build_prompt(alert, history), "model": HOLMES_MODEL},
            timeout=ClientTimeout(total=HOLMES_TIMEOUT),
        )
        if resp.status >= 400:
            body = await resp.text()
            return Investigation(f"_Holmes returned HTTP {resp.status}: {body[:300]}_", False)
        data = await resp.json()
        analysis = _extract_analysis(data)
        # Holmes reports why the final LLM call stopped. Anything but "stop"
        # (e.g. "tool_calls" after max_steps, "length") means the loop ended
        # mid-investigation and `analysis` is leftover model text, not a verdict.
        meta = data.get("metadata") if isinstance(data, dict) else None
        finish = meta.get("finish_reason") if isinstance(meta, dict) else None
        if finish and finish != "stop":
            return Investigation(
                f"_Holmes ended without a verdict (finish_reason={finish}); "
                f"investigation incomplete. Last output:_\n{analysis[:500]}",
                False,
            )
        return Investigation(analysis, True)
    except asyncio.TimeoutError:
        return Investigation(f"_Holmes timed out after {HOLMES_TIMEOUT}s_", False)
    except Exception as exc:  # noqa: BLE001
        return Investigation(f"_Holmes unreachable: {exc}_", False)


# --------------------------------------------------------------------------- #
#  Discord (webhook posts + bot interactions)
# --------------------------------------------------------------------------- #


async def _post_discord(
    session: ClientSession,
    webhook: str,
    content: str,
    components: Optional[dict[str, Any]] = None,
) -> None:
    """Webhook post, chunked to Discord's cap; buttons ride on the last chunk."""
    if not webhook:
        return
    chunks = [content[i : i + DISCORD_MAX] for i in range(0, len(content), DISCORD_MAX)]
    for n, chunk in enumerate(chunks):
        payload: dict[str, Any] = {"content": chunk, "username": "argus"}
        if components and n == len(chunks) - 1:
            payload.update(components)
        for attempt in range(3):
            try:
                resp = await session.post(
                    webhook,
                    json=payload,
                    timeout=ClientTimeout(total=30),
                )
                if resp.status == 429:
                    retry = float(resp.headers.get("Retry-After", "5"))
                    await asyncio.sleep(retry)
                    continue
                if resp.status >= 400:
                    log.warning("discord %s: %s", resp.status, await resp.text())
                break
            except Exception as exc:  # noqa: BLE001
                log.warning("discord post failed (attempt %d): %s", attempt + 1, exc)
                await asyncio.sleep(2)


async def _merge_pr(
    session: ClientSession, repo: str, pr_number: int
) -> tuple[bool, str]:
    """Merge a GitHub PR. Returns (success, message)."""
    if not GITHUB_TOKEN:
        return False, "GITHUB_TOKEN not set — proposal marked approved-pending-merge"
    try:
        resp = await session.put(
            f"https://api.github.com/repos/{repo}/pulls/{pr_number}/merge",
            headers={
                "Authorization": f"token {GITHUB_TOKEN}",
                "Accept": "application/vnd.github+json",
            },
            json={"merge_method": "squash"},
            timeout=ClientTimeout(total=30),
        )
        if resp.status in (200, 202):
            return True, f"merged {repo}#{pr_number}"
        body = await resp.text()
        return False, f"GitHub {resp.status}: {body[:200]}"
    except Exception as exc:  # noqa: BLE001
        return False, f"merge request failed: {exc}"


async def _close_pr(
    session: ClientSession, repo: str, pr_number: int
) -> tuple[bool, str]:
    if not GITHUB_TOKEN:
        return False, "GITHUB_TOKEN not set — PR left open"
    try:
        resp = await session.patch(
            f"https://api.github.com/repos/{repo}/pulls/{pr_number}",
            headers={
                "Authorization": f"token {GITHUB_TOKEN}",
                "Accept": "application/vnd.github+json",
            },
            json={"state": "closed"},
            timeout=ClientTimeout(total=30),
        )
        if resp.status in (200, 202):
            return True, f"closed {repo}#{pr_number}"
        body = await resp.text()
        return False, f"GitHub {resp.status}: {body[:200]}"
    except Exception as exc:  # noqa: BLE001
        return False, f"close request failed: {exc}"


# --------------------------------------------------------------------------- #
#  Phase 4: discord.py bot (gateway client for button interactions)
# --------------------------------------------------------------------------- #


async def _run_bot(http_session: ClientSession) -> None:
    """Start the discord.py gateway client. No-op if no token."""
    if not DISCORD_BOT_TOKEN:
        log.info("DISCORD_BOT_TOKEN unset — HITL bot dormant (webhook-only mode)")
        return

    try:
        import discord
    except ImportError:
        log.error(
            "discord.py not installed but DISCORD_BOT_TOKEN set — "
            "ensure the venv installs it"
        )
        return

    intents = discord.Intents.default()
    # message_content requires the privileged intent (Bot tab in dev portal)
    # but button interactions don't need it.
    intents.message_content = False
    client = discord.Client(intents=intents)

    @client.event
    async def on_ready() -> None:
        log.info(
            "argus HITL bot connected as %s (id=%s)",
            client.user,
            client.user.id if client.user else "?",
        )

    @client.event
    async def on_interaction(interaction: discord.Interaction) -> None:
        # Button clicks arrive here. custom_id format: argus:<action>:<id>
        try:
            await _handle_button(interaction, http_session)
        except Exception as exc:  # noqa: BLE001
            log.exception("button handler error: %s", exc)
            try:
                await interaction.response.send_message(
                    f":x: Internal error: {exc}", ephemeral=True
                )
            except Exception:
                pass

    # discord.py 2.x uses an explicit setup_hook for slash commands; we
    # only use raw on_interaction for buttons, so no hook needed.
    token_task = asyncio.create_task(client.start(DISCORD_BOT_TOKEN))
    log.info("starting discord gateway client")
    try:
        await token_task
    except asyncio.CancelledError:
        await client.close()
        raise


async def _handle_button(interaction: "Any", http_session: ClientSession) -> None:
    """Handle a Discord button interaction."""
    custom_id = (
        getattr(interaction, "data", {}).get("custom_id", "")
        if hasattr(interaction, "data")
        else ""
    )
    # discord.py normalizes custom_id onto interaction.data; be defensive
    if not custom_id and hasattr(interaction, "message"):
        return

    parts = custom_id.split(":")
    if len(parts) != 3 or parts[0] != "argus":
        return

    _, action, proposal_id_str = parts
    try:
        proposal_id = int(proposal_id_str)
    except ValueError:
        return

    if action not in _ACTION_HEAD:
        await interaction.response.send_message(
            f":x: unknown action '{action}'", ephemeral=True
        )
        return

    actor = (
        getattr(getattr(interaction, "user", None), "name", None)
        or getattr(getattr(interaction, "member", None), "nick", None)
        or "discord-user"
    )

    try:
        row, _, msg = await _transition_proposal(
            http_session, proposal_id, action, actor
        )
    except ProposalNotFound:
        await interaction.response.send_message(
            f":x: proposal {proposal_id} not found", ephemeral=True
        )
        return
    except ProposalNotPending as exc:
        await interaction.response.send_message(
            f":information_source: proposal {proposal_id} already "
            f"{exc.row['status']} by {exc.row['actor']}",
            ephemeral=True,
        )
        return
    await interaction.response.send_message(
        f"{_ACTION_HEAD[action]} by {actor} — {msg}\n"
        f"`{row['alertname']}` → {row['pr_url']}"
    )


_ACTION_HEAD = {
    "approve": ":white_check_mark: **Approved**",
    "reject": ":no_entry: **Rejected**",
    "revise": ":pencil: **Revision requested**",
}


def _button_view(proposal_id: int) -> dict[str, Any]:
    """Discord message components for a proposal. custom_id = argus:<action>:<id>.

    Returns the components payload for the webhook POST. (discord.py isn't
    needed to *render* buttons — only to *receive* their interactions.)
    """
    return {
        "components": [
            {
                "type": 1,  # ActionRow
                "components": [
                    {
                        "type": 2,  # Button
                        "style": 3,  # Success (green)
                        "label": "Approve",
                        "custom_id": f"argus:approve:{proposal_id}",
                    },
                    {
                        "type": 2,
                        "style": 4,  # Danger (red)
                        "label": "Reject",
                        "custom_id": f"argus:reject:{proposal_id}",
                    },
                    {
                        "type": 2,
                        "style": 1,  # Primary (blue)
                        "label": "Revise",
                        "custom_id": f"argus:revise:{proposal_id}",
                    },
                ],
            }
        ]
    }


# --------------------------------------------------------------------------- #
#  Triage flow (creates proposals when Holmes opens a PR)
# --------------------------------------------------------------------------- #


async def _triage(session: ClientSession, alert: dict[str, Any]) -> None:
    labels = alert.get("labels", {})
    alertname = labels.get("alertname", "unknown")
    severity = labels.get("severity", "unknown")
    namespace = labels.get("namespace", "")
    fp = _fingerprint(alert)

    if _is_duplicate(fp):
        log.info("dedupe %s %s", alertname, fp)
        return

    log.info("triage start: %s severity=%s fp=%s", alertname, severity, fp)
    _investigating = f":mag: **Investigating** `{alertname}` ({severity}) `{fp[:12]}`"
    await _notify(session, severity, _investigating)

    history = await _recall_incidents(session, alert) or ""
    inv = await _investigate(session, alert, history)
    analysis = inv.text
    await _retain_triage(session, alert, fp, inv)

    # Phase 4: if Holmes opened a PR, create a proposal row and post the
    # triage with Approve/Reject/Revise buttons. Otherwise plain triage.
    pr = _extract_pr(analysis)
    if pr:
        repo, pr_url, pr_number = pr
        proposal_id = _create_proposal(
            fingerprint=fp,
            alertname=alertname,
            severity=severity,
            namespace=namespace,
            repo=repo,
            pr_url=pr_url,
            pr_number=pr_number,
            triage=analysis,
        )
        _proposed = (
            f":white_check_mark: **Triage + proposed fix** `{alertname}` "
            f"(proposal #{proposal_id})\n{analysis}"
        )
        # Buttons are Discord-only; Slack gets text.
        await _notify(session, severity, _proposed, components=_button_view(proposal_id))
        log.info(
            "triage done: %s proposal #%d pr=%s#%d",
            alertname,
            proposal_id,
            repo,
            pr_number,
        )
        await _post_changelog(
            session,
            f":clipboard: triaged `{alertname}` ({severity}) → "
            f"proposed fix #{proposal_id} {pr_url}",
        )
    else:
        if not inv.ok:
            _triaged = f":warning: **Triage inconclusive** `{alertname}`\n{analysis}"
            log.warning("triage inconclusive: %s", alertname)
        else:
            _triaged = f":white_check_mark: **Triage** `{alertname}`\n{analysis}"
            log.info("triage done: %s (no PR proposed)", alertname)
        await _notify(session, severity, _triaged)
        await _post_changelog(
            session,
            f":memo: triaged `{alertname}` ({severity}) → {_no_pr_reason()}",
        )


_tasks: set[asyncio.Task] = set()


def _spawn(coro: Any) -> None:
    """create_task with a strong ref (else GC can drop it) and failure logging."""
    task = asyncio.create_task(coro)
    _tasks.add(task)

    def _done(t: asyncio.Task) -> None:
        _tasks.discard(t)
        if not t.cancelled() and t.exception():
            log.error("background task failed", exc_info=t.exception())

    task.add_done_callback(_done)


# --------------------------------------------------------------------------- #
#  HTTP server (Alertmanager webhook + admin endpoints)
# --------------------------------------------------------------------------- #


async def _handle_webhook(request: web.Request) -> web.Response:
    try:
        payload = await request.json()
    except Exception:  # noqa: BLE001
        return web.Response(status=400, text="bad json")

    session = request.app["session"]
    for alert in payload.get("alerts", []):
        severity = alert.get("labels", {}).get("severity", "").lower()
        if severity not in INVESTIGATE_SEVERITIES:
            continue
        status = alert.get("status")
        if status == "firing":
            _spawn(_triage(session, alert))
        elif status == "resolved" and HINDSIGHT_URL:
            # Needs Alertmanager send_resolved: true on the argus receiver.
            _spawn(_retain_resolution(session, alert))

    return web.Response(text="queued")


async def _handle_proposals(request: web.Request) -> web.Response:
    """Admin: list pending proposals. GET /proposals[?status=pending]."""
    status = request.query.get("status", "pending")
    with closing(_db()) as conn:
        rows = conn.execute(
            "SELECT id, alertname, severity, repo, pr_url, pr_number, "
            "status, actor, created_at FROM proposals WHERE status=? "
            "ORDER BY created_at DESC LIMIT 50",
            (status,),
        ).fetchall()
    return web.json_response([dict(r) for r in rows])


async def _handle_proposal_action(request: web.Request) -> web.Response:
    """REST fallback (mirrors pnf-ops): POST /proposals/{id}/{approve|reject}.

    Body: {"note": "...", "actor": "..."} (both optional).
    Use this when Discord buttons aren't available (no bot token).
    """
    parts = request.path.strip("/").split("/")
    if len(parts) != 3 or parts[0] != "proposals":
        return web.Response(status=404, text="not found")
    try:
        proposal_id = int(parts[1])
    except ValueError:
        return web.Response(status=400, text="bad proposal id")
    action = parts[2]
    if action not in _ACTION_HEAD:
        return web.Response(status=400, text="action must be approve, reject or revise")

    try:
        body = await request.json()
    except Exception:  # noqa: BLE001
        body = {}
    actor = body.get("actor", "api")
    note = body.get("note", "")

    try:
        updated, _, msg = await _transition_proposal(
            request.app["session"], proposal_id, action, actor, note
        )
    except ProposalNotFound:
        return web.Response(status=404, text="proposal not found")
    except ProposalNotPending as exc:
        return web.json_response(
            {"error": f"already {exc.row['status']}", "proposal": dict(exc.row)},
            status=409,
        )
    return web.json_response(
        {"proposal": dict(updated) if updated else None, "result": msg}
    )


async def _health(_: web.Request) -> web.Response:
    return web.Response(text="ok")


# --------------------------------------------------------------------------- #
#  Main: bot + http server in one asyncio loop
# --------------------------------------------------------------------------- #


async def _main() -> None:
    # Require at least ONE sink — Discord or Slack. This guard predates Slack
    # support and demanded a Discord webhook, so a valid Slack-only deployment
    # crashlooped on startup and took alerting down with it. Still fatal when
    # nothing at all is configured, since that would silently blackhole alerts.
    _has_discord, _has_slack = _sinks()
    if not _has_discord and not _has_slack:
        raise SystemExit(
            "no alert sink configured — set DISCORD_WEBHOOK_DEFAULT / "
            "DISCORD_WEBHOOK_{CRITICAL,WARNING,INFO,DEALS}, or SLACK_BOT_TOKEN "
            "plus SLACK_CHANNEL_{CRITICAL,WARNING,INFO,CHANGELOG}"
        )
    log.info("sinks: discord=%s slack=%s", _has_discord, _has_slack)

    # Initialize DB on startup (creates tables if missing)
    with closing(_db()) as conn:
        swept = conn.execute(
            "UPDATE proposals SET status='pending' WHERE status='processing'"
        ).rowcount
        conn.commit()
        log.info("proposals db ready at %s (reset %d stuck)", PROPOSALS_DB, swept)

    app = web.Application()
    app["session"] = ClientSession()
    app.router.add_post("/webhook", _handle_webhook)
    app.router.add_get("/healthz", _health)
    app.router.add_get("/proposals", _handle_proposals)
    app.router.add_post("/proposals/{id}/{action}", _handle_proposal_action)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", 8080)
    await site.start()
    log.info(
        "listening :8080 holmes=%s model=%s severities=%s dedupe=%ds timeout=%ds "
        "channels=%s repos=%d bot=%s github_merge=%s",
        HOLMES_URL,
        HOLMES_MODEL,
        INVESTIGATE_SEVERITIES,
        DEDUPE_TTL,
        HOLMES_TIMEOUT,
        {k: bool(v) for k, v in CHANNEL_WEBHOOKS.items()},
        len(REPO_MAPPINGS),
        "on" if DISCORD_BOT_TOKEN else "off",
        "on" if GITHUB_TOKEN else "off",
    )

    # Start the discord bot in the same loop. Returns immediately if no token.
    bot_task = asyncio.create_task(_run_bot(app["session"]))

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()
    bot_task.cancel()
    try:
        await bot_task
    except asyncio.CancelledError:
        pass
    await app["session"].close()
    await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(_main())
