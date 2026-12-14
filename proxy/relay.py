"""
Drives live execution progress for jobs running on the remote GPU.

The browser's /ws connection is opened once when the page loads and never
re-created, so once a job starts there is no "future /ws request" to
redirect to the remote — literally proxying the route doesn't work. Instead,
this module opens a dedicated *shadow* websocket from the proxy process
itself to the remote, using the exact same clientId the browser used for
its local connection (and that ComfyUI's /prompt payload carries as
client_id), then re-emits every message the remote sends onto the browser's
already-open local socket by looking it up in PromptServer's own connection
table (keyed by that same id). From the browser's point of view these are
indistinguishable from locally generated progress/log messages.

Flow, per the intended sequence:
  1. Before /prompt is forwarded, ensure_relay_ready() opens (or reuses) the
     shadow connection and waits for the remote's first "status" message,
     which carries the sid it assigned — this is required before the actual
     job starts or the remote's own frontend-facing logic would consider
     the connection mismatched ("running in another tab").
  2. Once ready, subscribes to the remote's internal log stream for this
     clientId (PATCH /internal/logs/subscribe) so remote execution logs
     start arriving as messages on the same shadow socket and get relayed
     into the local console too.
  3. Every remote message (text or binary — progress, previews, logs) is
     immediately re-emitted onto the local socket for that clientId.
  4. On detecting completion for every prompt_id tracked against this
     client, keeps reading and relaying whatever the remote still sends for
     a configurable delay (default 5s) before unsubscribing logs and closing
     the shadow connection, so in-flight progress/log animations (and the
     final "Prompt executed in ..." log line) still reach the UI.
     A job that the remote queues by itself for the same clientId (VHS Meta
     Batch Manager does this for the next batch) never passes through /prompt,
     so the proxy would not know it. Such a job is adopted: when its messages
     arrive, or when the remote's /queue lists it, it is tracked like any other
     job, and the stream stays open until it is done too.
  5. If the stream ends while jobs are still queued/running (the remote was
     preempted, scaled down or crashed), those jobs are lost: it is logged as
     an error, the client's tracked jobs are dropped, and announce_interrupted()
     shows the user an error dialog and resets the queue count in the UI.
  6. If the remote refuses a /prompt submission (for example HTTP 400 because a
     node has a value that is not in its list), nothing was queued, so no
     websocket message will ever end the stream: ComfyUI reports such
     validation errors only in the HTTP answer. release_if_idle() then closes
     the stream, unless this client still has other jobs on the remote.
  7. A watchdog (_idle_watchdog) covers every other way a stream can get stuck
     with no job on it: if this client has had no job on the remote for
     config.IDLE_STREAM_TIMEOUT seconds, the stream is closed the same way, so a
     serverless GPU is not kept awake for nothing.

Before step 1 can even happen (the remote may still be cold-booting), each
waiting /prompt submission is shown in the UI's Job Queue as a placeholder job
(placeholders.py): announce_waiting() marks it "Waiting for a machine", and
announce_pending() sends the browser a locally generated "status" message,
which makes the frontend re-fetch its job list. The remote's real status
messages and jobs take over once the prompt is queued.
"""

import asyncio
import json
import logging
import time
from types import SimpleNamespace
from urllib.parse import urlsplit, urlunsplit

import aiohttp
from server import PromptServer

from . import config as cfgmod
from . import files_cache
from . import forwarder
from . import jobs_cache
from . import keepalive
from . import logsafe
from . import placeholders
from . import state
from . import viewcache

logger = logging.getLogger("ComfyUIProxy")

_relay_tasks = {}   # client_id -> asyncio.Task
_ready_events = {}  # client_id -> asyncio.Event, set once shadow ws is up (or failed)
_pending_prompts = {}  # client_id -> /prompt submissions still waiting on the remote
_closing_tasks = set()  # relay tasks whose socket is already closed and that are only running final cleanup
_remote_sockets = {}  # client_id -> the open shadow websocket to the remote
_released_tasks = set()  # relay tasks closed on purpose by release_if_idle(): nothing was queued for them
_draining_tasks = set()  # relay tasks that saw their jobs finish and are closing by themselves

_COMPLETION_MSG_TYPES = {"execution_success", "execution_error", "execution_interrupted"}

MAX_DOWNLOAD_KEEP_OPEN = 1800.0  # never hold the connection open longer than this just for file downloads

# comfyui-resource-monitor: the websocket event its service sends readings with, and how
# recently the remote must have sent one to a client for the local readings to be held
# back (see remote_streams_resource_monitor()).
RESOURCE_MONITOR_EVENT = "resource-monitor.snapshot"
RESOURCE_MONITOR_FRESH_S = 10.0
_resource_monitor_seen = {}  # client_id -> time.monotonic() when the remote last sent it a reading

# ComfyUI-KikoStats: same idea. Its service broadcasts one reading per second as this
# websocket event; local ones are held back while the remote's own are arriving
# (see remote_streams_kikostats()). RESOURCE_MONITOR_FRESH_S sets "recently" here too.
KIKOSTATS_EVENT = "kikostats.monitor"
_kikostats_seen = {}  # client_id -> time.monotonic() when the remote last sent it a reading

# ComfyUI Advanced Monitor: same idea. Its service broadcasts one reading per refresh
# interval as this websocket event; local ones are held back while the remote's own are
# arriving (see remote_streams_advanced_monitor()).
ADVANCED_MONITOR_EVENT = "cam.monitor"
_advanced_monitor_seen = {}  # client_id -> time.monotonic() when the remote last sent it a reading

# Feixue Universal Monitor: same idea. Its service pushes one reading per refresh
# interval as this websocket event (a full reading, or a small "delta" one between
# full ones); local ones are held back while the remote's own are arriving
# (see remote_streams_feixue_monitor()).
FEIXUE_MONITOR_EVENT = "feixue.monitor"
_feixue_monitor_seen = {}  # client_id -> time.monotonic() when the remote last sent it a reading

WS_CLOSE_TIMEOUT = 10.0  # how long closing the shadow websocket may wait for the remote's close frame
IDLE_CHECK_INTERVAL = 5.0  # how often _idle_watchdog() looks at its stream


def _ws_target_url(base: str, path: str, query: str) -> str:
    parts = urlsplit(base)
    scheme = "wss" if parts.scheme == "https" else "ws"
    return urlunsplit((scheme, parts.netloc, path, query, ""))


def _ws_timeout():
    """Timeout object for ws_connect(). Only the close handshake is bounded
    here: ws_connect()'s `timeout` is NOT a connect/total timeout, and the old
    value (the whole request timeout, 300s by default) let closing a socket
    to an already-gone remote block for that long before cleanup could run.
    aiohttp >= 3.11 takes a ClientWSTimeout; older versions take a float that
    means the same thing (ws_close)."""
    cls = getattr(aiohttp, "ClientWSTimeout", None)
    return cls(ws_close=WS_CLOSE_TIMEOUT) if cls is not None else WS_CLOSE_TIMEOUT


def _auth_headers() -> dict:
    headers = {}
    auth_key = cfgmod.get("auth_key")
    if auth_key:
        headers["Authorization"] = f"Bearer {auth_key}"
    return headers


async def _inject_local(client_id: str, msg: aiohttp.WSMessage):
    """Push a message from the remote directly onto the browser's already-
    open local socket for this client_id, if it's currently connected."""
    try:
        ws = PromptServer.instance.sockets.get(client_id)
    except AttributeError:
        logger.error(
            "[ComfyUI Proxy] PromptServer.instance.sockets is unavailable — "
            "this ComfyUI version's websocket internals may differ from what this proxy expects."
        )
        return
    if ws is None:
        return  # browser not (yet/currently) connected locally; drop silently
    try:
        if msg.type == aiohttp.WSMsgType.TEXT:
            await ws.send_str(logsafe.sanitize_message(msg.data))  # log lines and tracebacks can name the remote's host
        elif msg.type == aiohttp.WSMsgType.BINARY:
            await ws.send_bytes(msg.data)
    except Exception as e:
        logger.warning(f"[ComfyUI Proxy] Failed relaying remote ws message to local client {client_id}: {e}")


def has_active_relay() -> bool:
    """True if any client currently has a live shadow connection to the
    remote — i.e. we already know for a fact the remote is awake, so there's
    no need to separately ping it to check readiness or log about it."""
    return any(not t.done() for t in _relay_tasks.values())


# --- "Run" feedback while the remote is still waking up -------------------
# A cold start can take a minute or more, during which the UI would show
# nothing at all after the user presses Run. These track how many /prompt
# submissions are waiting on the remote per client, and let us tell the
# browser about them through a locally generated "status" message — the same
# message type ComfyUI uses to report its queue size — until the remote's own
# (real) status messages take over once the job is actually queued.

def pending_count(client_id) -> int:
    return _pending_prompts.get(client_id, 0) if client_id else 0


def pending_add(client_id):
    if client_id:
        _pending_prompts[client_id] = _pending_prompts.get(client_id, 0) + 1


def pending_done(client_id):
    if not client_id:
        return
    left = _pending_prompts.get(client_id, 0) - 1
    if left > 0:
        _pending_prompts[client_id] = left
    else:
        _pending_prompts.pop(client_id, None)


def has_relay_for(client_id) -> bool:
    task = _relay_tasks.get(client_id)
    return task is not None and not task.done()


def remote_streams_resource_monitor(client_id) -> bool:
    """True while the remote is sending this client comfyui-resource-monitor
    readings through the shadow stream, so the readings of the local monitor can
    be held back instead of fighting with them."""
    seen = _resource_monitor_seen.get(client_id)
    return seen is not None and time.monotonic() - seen < RESOURCE_MONITOR_FRESH_S


def remote_streams_kikostats(client_id) -> bool:
    """True while the remote is sending this client ComfyUI-KikoStats readings
    through the shadow stream, so the readings of the local one can be held back
    instead of fighting with them."""
    seen = _kikostats_seen.get(client_id)
    return seen is not None and time.monotonic() - seen < RESOURCE_MONITOR_FRESH_S


def remote_streams_advanced_monitor(client_id) -> bool:
    """True while the remote is sending this client ComfyUI Advanced Monitor
    readings through the shadow stream, so the readings of the local one can be
    held back instead of fighting with them."""
    seen = _advanced_monitor_seen.get(client_id)
    return seen is not None and time.monotonic() - seen < RESOURCE_MONITOR_FRESH_S


def remote_streams_feixue_monitor(client_id) -> bool:
    """True while the remote is sending this client Feixue Universal Monitor
    readings through the shadow stream, so the readings of the local one can be
    held back instead of fighting with them."""
    seen = _feixue_monitor_seen.get(client_id)
    return seen is not None and time.monotonic() - seen < RESOURCE_MONITOR_FRESH_S


def _local_clients() -> list:
    try:
        return list(PromptServer.instance.sockets)
    except AttributeError:
        return []


async def _send_to_browsers(payload: dict, client_id=None):
    """Push a locally generated websocket message to one browser (client_id)
    or, without one, to every browser currently connected."""
    msg = SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=json.dumps(payload))
    for cid in ([client_id] if client_id else _local_clients()):
        await _inject_local(cid, msg)


async def announce_pending(client_id=None):
    """Tell the browser(s) the queue size we expect: jobs waiting on the
    remote (placeholders.py) plus jobs already tracked as running there. It is
    the "status" message ComfyUI itself uses, and the frontend answers it by
    re-fetching its job list — so this is also what makes placeholder jobs
    appear in the Job Queue, and disappear again once they're removed."""
    queue_remaining = placeholders.count() + len(state.incomplete_ids())
    await _send_to_browsers(
        {"type": "status", "data": {"status": {"exec_info": {"queue_remaining": queue_remaining}}}},
        client_id,
    )


WAITING_TEXT = "Waiting for a machine — the remote GPU is starting up"
INTERRUPTED_ERROR_TYPE = "RemoteGPUInterrupted"  # the exception type the error dialog shows


async def announce_waiting(client_id, job_id):
    """Mark a placeholder job as waiting for its machine. The frontend reads a
    "notification" message containing "Waiting for a machine" for a job id as
    that job being initialized (the state it shows on ComfyUI Cloud), and
    clears the mark by itself once the job is no longer in its job list."""
    await _send_to_browsers({"type": "notification", "data": {"value": WAITING_TEXT, "id": job_id}}, client_id)


async def announce_interrupted(client_id, prompt_ids, lost: int):
    """Tell the browser that the remote GPU went away while it still had jobs
    queued for this client (preempted / scaled down / crashed mid-job), so
    nobody needs the console open to find out.

    Two local websocket messages, both of kinds ComfyUI itself sends:
      - "execution_error": what the frontend turns into its error dialog when
        a job fails (same fields as a real one; there is no node to point at,
        so node_id/node_type stay empty). One message covers every lost job —
        `lost` is only used in the text — so a big queue doesn't stack up
        dialogs. It carries the first lost prompt_id, if any is known.
      - "status": the new queue size. The caller has already dropped this
        client's tracking, so what is left is placeholders + other clients'
        jobs — which resets the count the UI shows (the frontend also
        re-fetches its job list on it) instead of leaving the lost jobs
        looking queued.
    """
    jobs = f"{lost} queued job{'' if lost == 1 else 's'}" if lost > 0 else "its queued jobs"
    message = (
        f"The remote GPU was interrupted (preempted or scaled down) and {jobs} "
        "did not finish. The queue was reset: run the workflow again to restart."
    )
    await _send_to_browsers(
        {
            "type": "execution_error",
            "data": {
                "prompt_id": next(iter(sorted(prompt_ids)), ""),
                "node_id": "",
                "node_type": "",
                "executed": [],
                "exception_type": INTERRUPTED_ERROR_TYPE,
                "exception_message": message,
                "traceback": [],
                "current_inputs": {},
                "current_outputs": {},
                "timestamp": int(time.time() * 1000),  # ms, like ComfyUI's own
            },
        },
        client_id,
    )
    await announce_pending(client_id)


def _keep_pending_count(client_id, parsed, msg):
    """The remote's very first "status" message (sent as soon as the shadow
    socket connects, before the prompt has been submitted) reports an empty
    queue. Relayed as-is it would flip the badge shown by announce_pending()
    back to 0 until the prompt is really queued, so raise it to the number
    of submissions still waiting. Any other message is returned untouched."""
    pending = pending_count(client_id)
    if pending <= 0 or not isinstance(parsed, dict) or parsed.get("type") != "status":
        return msg
    try:
        exec_info = parsed["data"].setdefault("status", {}).setdefault("exec_info", {})
        exec_info["queue_remaining"] = max(pending, int(exec_info.get("queue_remaining") or 0))
    except Exception:
        return msg
    return SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=json.dumps(parsed))


def cancel_all_relays() -> int:
    """Forcibly stop tracking every active shadow relay immediately, and ask
    the underlying tasks to cancel in the background. Used by the manual
    'Clear stuck state' reset, so a relay wedged talking to a dead/
    unreachable remote doesn't need a full ComfyUI restart to clear.
    Returns immediately rather than waiting for the cancelled tasks' own
    cleanup (unsubscribing logs, closing the socket), since that cleanup
    could itself be slow — or hang — against an unreachable remote, which
    would defeat the point of a manual reset."""
    tasks = list(_relay_tasks.values())
    for t in tasks:
        if not t.done():
            t.cancel()
    _relay_tasks.clear()
    _ready_events.clear()
    return len(tasks)


async def _close_quietly(ws):
    try:
        await ws.close()
    except Exception as e:
        logger.warning(f"[ComfyUI Proxy] Error while closing the remote progress stream: {e}")


def release_if_idle(client_id, reason: str) -> bool:
    """Close this client's shadow websocket when the remote has nothing
    queued for it. A /prompt the remote refuses (HTTP 400 for an invalid node
    value, for example) is reported by ComfyUI only in the HTTP answer, never
    on the websocket, so the stream would otherwise stay open for good with no
    job on it — which also keeps a serverless GPU awake. Does nothing while
    this client has a submission in flight or a tracked job, or when the relay
    is already closing by itself after a finished job. Returns True if it
    started closing the stream."""
    if not client_id or pending_count(client_id) > 0 or state.has_incomplete_job_for_client(client_id):
        return False
    task = _relay_tasks.get(client_id)
    if task is None or task.done() or task in _closing_tasks or task in _draining_tasks:
        return False
    _released_tasks.add(task)
    _closing_tasks.add(task)  # a new /prompt must open a fresh stream instead of reusing this one
    logger.info(f"[ComfyUI Proxy] {reason}; closing the remote GPU progress stream for client {client_id}.")
    ws = _remote_sockets.get(client_id)
    if ws is not None and not ws.closed:
        asyncio.ensure_future(_close_quietly(ws))
    else:
        task.cancel()  # still connecting: nothing to close yet
    return True


async def _idle_watchdog(client_id: str, me):
    """Close this relay's stream when it has been idle for too long: no
    submission in flight and no job tracked for this client for
    config.IDLE_STREAM_TIMEOUT seconds (0 turns this off). A job that is still
    tracked is never touched here — the "status"/completion handling in
    _run_relay() ends those — and a relay that is already closing by itself
    (the post-completion delay or the keep-alive extension) is left alone."""
    idle_since = time.monotonic()
    while True:
        await asyncio.sleep(IDLE_CHECK_INTERVAL)
        if _relay_tasks.get(client_id) is not me or me in _closing_tasks:
            return  # replaced by a newer relay, or already shutting down
        try:
            limit = float(cfgmod.IDLE_STREAM_TIMEOUT)
        except (AttributeError, TypeError, ValueError):
            limit = 0.0
        busy = (
            pending_count(client_id) > 0
            or state.has_incomplete_job_for_client(client_id)
            or me in _draining_tasks
        )
        if busy or limit <= 0:
            idle_since = time.monotonic()
            continue
        idle = time.monotonic() - idle_since
        if idle >= limit:
            release_if_idle(client_id, f"No job on the remote GPU for {idle:.0f}s")
            return


async def _subscribe_logs(base: str, headers: dict, timeout, client_id: str, enabled: bool):
    session = forwarder.get_tracking_session()
    try:
        async with session.request(
            "PATCH", f"{base}/internal/logs/subscribe",
            json={"enabled": enabled, "clientId": client_id},
            headers=headers, timeout=timeout,
        ) as r:
            if r.status >= 400:
                logger.warning(
                    f"[ComfyUI Proxy] Remote log subscription "
                    f"({'enable' if enabled else 'disable'}) returned HTTP {r.status} for client {client_id}"
                )
    except Exception as e:
        logger.warning(
            f"[ComfyUI Proxy] Failed to {'subscribe' if enabled else 'unsubscribe'} "
            f"remote logs for client {client_id}: {e}"
        )


async def ensure_relay_ready(client_id: str, wait_timeout: float):
    """Ensure a shadow relay to the remote is running for this client_id and
    wait (up to wait_timeout) for it to report ready — connected and the
    remote's sid confirmed — before returning, so the local socket is
    guaranteed to start receiving remote progress before the job actually
    starts executing on the remote."""
    if not client_id:
        return

    task = _relay_tasks.get(client_id)
    # A task that is already in its final cleanup (socket closed, but still
    # awaiting a refresh / log unsubscribe) is not "ready": reusing it would
    # leave the new job without a live progress stream.
    if task is None or task.done() or task in _closing_tasks:
        _ready_events[client_id] = asyncio.Event()
        task = asyncio.ensure_future(_run_relay(client_id))
        _relay_tasks[client_id] = task

    ev = _ready_events.get(client_id)
    if ev is not None:
        try:
            await asyncio.wait_for(ev.wait(), timeout=wait_timeout)
        except asyncio.TimeoutError:
            logger.warning(
                f"[ComfyUI Proxy] Timed out waiting for the remote progress stream to be ready "
                f"for client {client_id}; submitting the prompt anyway."
            )


def _signal_ready(client_id: str):
    ev = _ready_events.get(client_id)
    if ev is not None and not ev.is_set():
        ev.set()


def _owns_slot(client_id: str, task) -> bool:
    """True if `task` is still the relay registered for client_id, or if
    nobody is (e.g. cancel_all_relays() already cleared the registry). False
    once a newer relay has taken the slot: a finishing old task must then
    leave that entry, its ready event, its log subscription and its job
    tracking alone — they belong to the newer relay's live connection."""
    current = _relay_tasks.get(client_id)
    return current is None or current is task


def _status_queue_remaining(parsed, default: int) -> int:
    """queue_remaining from a remote "status" message, or `default` if
    `parsed` isn't one (or doesn't carry a usable number)."""
    if not isinstance(parsed, dict) or parsed.get("type") != "status":
        return default
    try:
        exec_info = ((parsed.get("data") or {}).get("status") or {}).get("exec_info") or {}
        value = exec_info.get("queue_remaining")
        return int(value) if value is not None else default
    except (TypeError, ValueError, AttributeError):
        return default


# Remote messages that show a job is running. Each carries the prompt_id of that job.
_ACTIVITY_MSG_TYPES = {"execution_start", "execution_cached", "executed", "progress", "progress_state"}


def _prompt_id_of_activity(parsed):
    """The prompt_id in a message that shows a job is running, else None. The
    "executing" message with node=None is a completion, not activity."""
    if not isinstance(parsed, dict):
        return None
    data = parsed.get("data")
    mtype = parsed.get("type")
    if not isinstance(data, dict):
        return None
    if mtype == "executing" and data.get("node") is None:
        return None
    if mtype in _ACTIVITY_MSG_TYPES or mtype == "executing":
        prompt_id = data.get("prompt_id")
        return prompt_id if isinstance(prompt_id, str) and prompt_id else None
    return None


def _adopt_job(client_id: str, prompt_id, finished_ids) -> bool:
    """Start tracking a job of this client that the proxy did not queue itself.
    A job that this stream already saw complete is never adopted again."""
    if not prompt_id or prompt_id in finished_ids or prompt_id in state.incomplete_ids():
        return False
    state.mark_job_queued(prompt_id, client_id)
    logger.info(
        f"[ComfyUI Proxy] Remote GPU has job {prompt_id} for client {client_id} that did not come through the "
        "proxy (for example, VHS Meta Batch Manager queues the next batch by itself); tracking it now."
    )
    return True


async def _adopt_from_remote_queue(base: str, headers: dict, client_id: str, finished_ids) -> int:
    """Ask the remote's /queue for running or waiting jobs of this client that the
    proxy does not track, and adopt them. Returns how many it adopted."""
    session = forwarder.get_tracking_session()
    try:
        async with session.get(f"{base}/queue", headers=headers, timeout=aiohttp.ClientTimeout(total=30)) as r:
            if r.status >= 400:
                return 0
            data = await r.json(content_type=None)
    except Exception as e:
        logger.warning(f"[ComfyUI Proxy] Could not read the remote queue for client {client_id}: {e}")
        return 0
    if not isinstance(data, dict):
        return 0
    adopted = 0
    for key in ("queue_running", "queue_pending"):
        for item in data.get(key) or []:
            try:
                prompt_id, extra_data = item[1], item[3]
            except (IndexError, KeyError, TypeError):
                continue
            if isinstance(extra_data, dict) and extra_data.get("client_id") == client_id:
                if _adopt_job(client_id, prompt_id, finished_ids):
                    adopted += 1
    return adopted


async def _relay_for(ws_remote, client_id: str, seconds: float, on_text=None) -> bool:
    """Keep reading the remote shadow socket and relaying what it sends onto
    the local one for up to `seconds`, instead of just sleeping. A plain
    sleep leaves everything the remote sends in that window sitting unread
    in the socket's buffer — and when the connection is then closed those
    messages are lost, including the final "Prompt executed in ..." log line
    the remote emits right after its completion message. Returns True if the
    remote closed the socket meanwhile. on_text, if given, is called with the
    parsed JSON (or None) of every text message, so the caller can still see
    what happens in that window."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + seconds
    while True:
        remaining = deadline - loop.time()
        if remaining <= 0:
            return False
        try:
            msg = await ws_remote.receive(timeout=remaining)
        except asyncio.TimeoutError:
            return False
        if msg.type in (aiohttp.WSMsgType.TEXT, aiohttp.WSMsgType.BINARY):
            await _inject_local(client_id, msg)
            if on_text is not None and msg.type == aiohttp.WSMsgType.TEXT:
                try:
                    parsed = json.loads(msg.data)
                except Exception:
                    parsed = None
                on_text(parsed)
        elif msg.type in (
            aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSING,
            aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR,
        ):
            return True


async def _extend_for_view_activity(client_id: str, ws_remote, on_text=None):
    """Keep this relay's already-open websocket connection alive after the
    last job, instead of pinging separately: an open, pending connection is
    what actually counts as "busy" to a scale-to-zero serverless platform,
    not a brief ping that completes and is forgotten the instant it returns.
    Held open for as long as either
      - a viewed file is still being downloaded from the GPU (Auto-download,
        see viewcache.py): /view keeps being forwarded, and the GPU isn't
        shut down underneath the download, until the file is saved locally
        (capped at MAX_DOWNLOAD_KEEP_OPEN so a stuck download can't pin the
        GPU forever), or
      - the opt-in "Keep GPU warm" option is on and /view or /viewvideo
        requests keep arriving (until the configured idle timeout).
    Returns once neither applies, or when the remote closes the socket."""
    loop = asyncio.get_running_loop()
    started = loop.time()
    timeout = keepalive.idle_timeout()
    capped = False
    reason = None
    while True:
        downloading = not capped and viewcache.has_active_downloads()
        if downloading and loop.time() - started > MAX_DOWNLOAD_KEEP_OPEN:
            capped = True
            downloading = False
            logger.warning(
                f"[ComfyUI Proxy] File downloads are still running after {MAX_DOWNLOAD_KEEP_OPEN:g}s; "
                f"not holding the progress stream open for client {client_id} any longer."
            )
        idle_left = 0.0
        if keepalive.enabled():
            idle_left = timeout - keepalive.seconds_since_last_view()
        if not downloading and idle_left <= 0:
            logger.info(
                f"[ComfyUI Proxy] No file downloads in progress and no recent /view activity "
                f"for client {client_id}; ending extension."
            )
            return
        why = "a file download is in progress" if downloading else f"/view activity continues (idle timeout {timeout:g}s)"
        if why != reason:
            reason = why
            logger.info(f"[ComfyUI Proxy] Keeping progress stream open for client {client_id}: {why}...")
        step = 2.0 if downloading else min(10.0, idle_left)
        if await _relay_for(ws_remote, client_id, step, on_text):
            logger.info(f"[ComfyUI Proxy] Remote closed the progress stream for client {client_id}; ending extension.")
            return


async def _run_relay(client_id: str):
    base = forwarder.target_base()
    if not base:
        _signal_ready(client_id)
        return

    headers = _auth_headers()
    timeout = forwarder.get_timeout()
    target = _ws_target_url(base, "/ws", f"clientId={client_id}")
    session = forwarder.get_tracking_session()

    me = asyncio.current_task()
    rid = f"{id(me) & 0xFFFF:04x}"  # short per-task id, to tell overlapping relays apart in the logs
    last_queue_remaining = 0   # most recent queue_remaining the remote reported to us
    finished_clean = False     # saw "no jobs left" for this client (and nothing was queued since)
    cancelled = False          # ended by cancel_all_relays() (manual reset), not by the remote
    ws_remote = None           # the shadow websocket, once connected
    watchdog = None            # _idle_watchdog() task for this stream
    finished_ids = set()       # prompt_ids seen completing on this stream: never adopted again

    def note_common(parsed):
        """Bookkeeping for every remote message, wherever it is read."""
        nonlocal last_queue_remaining
        last_queue_remaining = _status_queue_remaining(parsed, last_queue_remaining)
        files_cache.note_message(parsed)  # remember that a job saved a file to the output folder
        viewcache.note_job_message(parsed)  # remember the output files this job reports
        if isinstance(parsed, dict) and parsed.get("type") == RESOURCE_MONITOR_EVENT:
            _resource_monitor_seen[client_id] = time.monotonic()
        elif isinstance(parsed, dict) and parsed.get("type") == KIKOSTATS_EVENT:
            _kikostats_seen[client_id] = time.monotonic()
        elif isinstance(parsed, dict) and parsed.get("type") == ADVANCED_MONITOR_EVENT:
            _advanced_monitor_seen[client_id] = time.monotonic()
        elif isinstance(parsed, dict) and parsed.get("type") == FEIXUE_MONITOR_EVENT:
            _feixue_monitor_seen[client_id] = time.monotonic()

    def on_activity(parsed):
        """A message shows that a job of this client is running. If the proxy does
        not know that job, adopt it: work is going on again, so do not close."""
        nonlocal finished_clean
        if _adopt_job(client_id, _prompt_id_of_activity(parsed), finished_ids):
            finished_clean = False
            _draining_tasks.discard(me)

    def on_late_text(parsed):
        """For the messages read while the stream waits to close (see below)."""
        note_common(parsed)
        on_activity(parsed)

    logger.info(f"[ComfyUI Proxy] Connecting remote GPU progress stream for client {client_id}... [relay {rid}]")
    try:
        async with session.ws_connect(target, headers=headers, timeout=_ws_timeout(), heartbeat=30) as ws_remote:
            _remote_sockets[client_id] = ws_remote  # lets release_if_idle() close it from outside
            watchdog = asyncio.ensure_future(_idle_watchdog(client_id, me))
            got_sid = False

            async for msg in ws_remote:
                if msg.type == aiohttp.WSMsgType.TEXT:
                    try:
                        parsed = json.loads(msg.data)
                    except Exception:
                        parsed = None

                    note_common(parsed)

                    if not got_sid:
                        # This very first message arrives right after connecting,
                        # before /prompt has even been sent — its queue_remaining
                        # is trivially 0 and must NOT be treated as "job done".
                        got_sid = True
                        sid = None
                        if isinstance(parsed, dict) and parsed.get("type") == "status":
                            sid = (parsed.get("data") or {}).get("sid")
                        if sid and sid != client_id:
                            logger.warning(
                                f"[ComfyUI Proxy] Remote assigned sid {sid} but expected {client_id} — "
                                "the UI may show 'running in another tab' instead of live progress."
                            )
                        else:
                            logger.info(f"[ComfyUI Proxy] Remote GPU progress stream ready for client {client_id}.")
                        asyncio.ensure_future(_subscribe_logs(base, headers, timeout, client_id, True))
                        _signal_ready(client_id)
                        await _inject_local(client_id, _keep_pending_count(client_id, parsed, msg))
                        continue

                    await _inject_local(client_id, msg)
                    on_activity(parsed)

                    finished = False
                    finished_prompt_id = None
                    if isinstance(parsed, dict):
                        mtype = parsed.get("type")
                        data = parsed.get("data") or {}
                        if mtype == "executing" and data.get("node") is None:
                            finished_prompt_id = data.get("prompt_id")
                            finished = True
                        elif mtype in _COMPLETION_MSG_TYPES:
                            finished_prompt_id = data.get("prompt_id")
                            finished = True
                        elif mtype == "status":
                            queue_remaining = ((data.get("status") or {}).get("exec_info") or {}).get("queue_remaining")
                            if queue_remaining == 0:
                                # Authoritative fallback: nothing left running or
                                # queued on the remote at all, regardless of
                                # whether a clean execution_success/error/
                                # executing:null message was ever seen for this
                                # specific job (e.g. it errored out server-side
                                # mid-execution without one).
                                finished = True

                    if finished:
                        # "Auto-download jobs output": the job is done, so fetch the files it saved (for
                        # queue_remaining==0 without a prompt_id: those of every job seen so far).
                        viewcache.download_job_outputs(finished_prompt_id)
                        if finished_prompt_id:
                            finished_ids.add(finished_prompt_id)
                            state.mark_job_done(finished_prompt_id)
                        else:
                            state.clear_all()  # queue_remaining==0 is a global signal, not scoped to one prompt_id
                        if not state.has_incomplete_job_for_client(client_id):
                            finished_clean = True
                            _draining_tasks.add(me)
                            # No separate refresh here: while a job is known
                            # incomplete, _remote_known_active() is already
                            # True, so the frontend's own ordinary /api/jobs
                            # polling keeps the cache warm via the normal
                            # on-demand path — no need to proactively fetch
                            # again right at this exact moment too. The one
                            # refresh that actually matters (after the delay
                            # below, right before this connection closes and
                            # that proof-of-liveness goes away) happens once,
                            # unconditionally, in the finally block.
                            delay = cfgmod.number("post_completion_delay", 0.0, zero_is_valid=True)
                            if delay > 0:
                                logger.info(
                                    f"[ComfyUI Proxy] No jobs left on remote GPU for client {client_id}; "
                                    f"keeping progress stream open {delay:g}s more for final UI updates."
                                )
                                if await _relay_for(ws_remote, client_id, delay, on_late_text):
                                    break  # the remote closed the socket on its own
                            # The remote can hold more jobs of this client that never came
                            # through /prompt (VHS Meta Batch Manager queues the next batch
                            # by itself). Its queue says so: adopt them, so this check sees them.
                            if (not state.has_incomplete_job_for_client(client_id)
                                    and (last_queue_remaining > 0 or delay <= 0)):
                                await _adopt_from_remote_queue(base, headers, client_id, finished_ids)
                            # Re-check: ensure_relay_ready() treats this task as
                            # "already ready" for as long as it's alive, so a
                            # prompt re-submitted during the delay above reuses
                            # this same connection rather than opening a new
                            # one. If that happened, a new job is now tracked
                            # for this client — close the connection instead of
                            # abandoning that job's progress tracking with it.
                            if state.has_incomplete_job_for_client(client_id):
                                finished_clean = False
                                _draining_tasks.discard(me)
                                logger.info(
                                    f"[ComfyUI Proxy] New job queued for client {client_id} during the grace "
                                    "period; keeping the progress stream open instead of closing it."
                                )
                            else:
                                if keepalive.enabled() or viewcache.has_active_downloads():
                                    await _extend_for_view_activity(client_id, ws_remote, on_late_text)
                                # The extension above can run for a while —
                                # a prompt could have been resubmitted during
                                # it too, so check once more before closing.
                                if state.has_incomplete_job_for_client(client_id):
                                    finished_clean = False
                                    _draining_tasks.discard(me)
                                    logger.info(
                                        f"[ComfyUI Proxy] New job queued for client {client_id} during the "
                                        "keep-alive extension; keeping the progress stream open instead of closing it."
                                    )
                                else:
                                    break

                elif msg.type == aiohttp.WSMsgType.BINARY:
                    await _inject_local(client_id, msg)
                elif msg.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSED):
                    break

    except asyncio.CancelledError:
        cancelled = True
        raise
    except asyncio.TimeoutError:
        logger.warning(f"[ComfyUI Proxy] Timed out connecting remote progress stream for client {client_id}")
    except aiohttp.ClientError as e:
        logger.warning(f"[ComfyUI Proxy] Remote progress stream error for client {client_id}: {e}")
    except Exception as e:
        logger.warning(f"[ComfyUI Proxy] Unexpected error in remote progress stream for client {client_id}: {e}")
    finally:
        # From here on this task's own socket is closed; it only runs cleanup.
        # Mark it so ensure_relay_ready() won't reuse it as a live relay while
        # the awaits below are in flight, and snapshot the job state now,
        # before anything else can change it.
        _closing_tasks.add(me)
        if watchdog is not None:
            watchdog.cancel()
        tracked_jobs = state.incomplete_count_for_client(client_id)
        released = me in _released_tasks  # closed by release_if_idle(): not an interruption
        try:
            # The stream ended while jobs were still queued/running: we never
            # saw the "No jobs left on remote GPU" point, so the remote most
            # likely went away mid-job (interrupted / preempted / scaled to
            # zero). A manual reset (cancelled) is not an interruption.
            if not cancelled and not released and (tracked_jobs > 0 or (last_queue_remaining > 0 and not finished_clean)):
                lost = max(tracked_jobs, last_queue_remaining)
                logger.error(
                    f"[ComfyUI Proxy] Remote GPU got interrupted while having "
                    f"{lost} queued job(s) for client {client_id} "
                    f"(last reported queue_remaining={last_queue_remaining}, tracked jobs={tracked_jobs}); "
                    "the remote may have been preempted or scaled down mid-job."
                )
                # Those jobs died with the remote, so they no longer count as
                # queued: stop tracking them (this is also what makes the
                # queue size announced below come out right) and show the user
                # an error dialog like a failed job's, so they find out even
                # without the log console open. If a newer relay has taken over
                # this client, the tracked jobs now include that relay's own
                # (live) ones and can't be told apart from the lost ones — so
                # leave them, and the UI, alone.
                if _owns_slot(client_id, me):
                    lost_ids = state.incomplete_ids_for_client(client_id)
                    state.clear_client(client_id)
                    await announce_interrupted(client_id, lost_ids, lost)
            if _owns_slot(client_id, me):
                _signal_ready(client_id)  # never leave a waiting /prompt hanging on failure
            # Guaranteed final refresh attempt, regardless of how the loop above
            # exited (clean "finished" detection, the remote closing the socket
            # on its own before ever sending a tidy completion message, a
            # timeout, ...). The "finished" branch already does this on the
            # clean path; this covers every other exit path too, so a dropped
            # connection doesn't silently skip caching the last job's result.
            # Best-effort: the remote may genuinely be gone by now, in which
            # case this just fails quietly like any other refresh attempt would.
            if not released:  # nothing ran, so there is nothing new to cache
                files_cache.mark_stale()  # also when no completion message arrived
                await jobs_cache.refresh_known(reason=f"client {client_id} relay closing")
                await files_cache.refresh_known(reason=f"client {client_id} relay closing")
            if not cancelled and finished_clean and not state.has_incomplete_job():
                # The last job of the batch is done: one output scan, not one per job.
                files_cache.scan_output_soon(reason=f"after the last job, client {client_id}")
            # A newer relay for the same client may have subscribed to logs
            # already; don't switch that subscription off underneath it.
            if _owns_slot(client_id, me):
                await _subscribe_logs(base, headers, timeout, client_id, False)
        except Exception as e:
            logger.warning(f"[ComfyUI Proxy] Error while closing remote progress stream for client {client_id}: {e}")
        finally:
            # No awaits from here on, so ownership can't change mid-cleanup.
            # Only release the slot (and the job tracking) if a newer relay
            # for this client hasn't taken it: otherwise this would drop that
            # relay's registration while its websocket stays open, orphaning it.
            if _owns_slot(client_id, me):
                _relay_tasks.pop(client_id, None)
                _ready_events.pop(client_id, None)
                _resource_monitor_seen.pop(client_id, None)
                _kikostats_seen.pop(client_id, None)
                _advanced_monitor_seen.pop(client_id, None)
                _feixue_monitor_seen.pop(client_id, None)
                # Whatever jobs were tracked against this client stop being tracked
                # the moment we can no longer observe them, regardless of why the
                # relay ended (clean completion, connect timeout, ws error, ...).
                # Without this, a relay that fails before ever seeing a completion
                # message leaves its prompt_id "incomplete" forever, with nothing
                # left alive to ever clear it — permanently forcing every future
                # request into "remote known active" and silently re-waking the
                # remote for routes that should only proxy while something's
                # actually running.
                state.clear_client(client_id)
            _closing_tasks.discard(me)
            _released_tasks.discard(me)
            _draining_tasks.discard(me)
            if _remote_sockets.get(client_id) is ws_remote:
                _remote_sockets.pop(client_id, None)
            logger.info(f"[ComfyUI Proxy] Remote GPU progress stream closed for client {client_id}. [relay {rid}]")
