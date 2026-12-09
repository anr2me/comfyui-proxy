"""
Pulls the remote's model list (checkpoints, loras, vaes, etc.) exactly once
per remote_url, by fetching /object_info from the remote and extracting every
combo (dropdown) input. Cached in config so later local /object_info
responses can be patched to only show what the remote actually has,
excluding models that only exist locally and would fail on the remote GPU.

A list of files doesn't need a GPU, so waking one for it is avoided where
possible. Which remote gets asked:
  - the GPU, when it is already up (a live progress connection or a running
    job) — nothing extra to wake;
  - otherwise the separate CPU endpoint, when one is configured (it shares the
    models volume with the GPU one);
  - with neither, a GPU is woken only when it has to be: there is no model
    list for this remote at all yet (a workflow can't be set up without
    picking models), or the user clicked "Refresh Models" (manual=True), e.g.
    to pick up models just added on the server. Otherwise the fetch is
    postponed until the GPU next starts for a job: needs_refresh() tells
    server_hooks.py when that moment has come.
The list is cached under the GPU URL either way.

The list also has the files of the remote "input" folder (for example, the video
list of VHS Load Video). After each successful file upload, only these input file
lists are fetched again, node by node, so the new file shows in the dropdowns and the
model lists are not scanned again (see schedule_upload_refresh()).
"""

import asyncio
import fnmatch
import logging
import os
import time
from urllib.parse import quote

from . import config as cfgmod
from . import forwarder

logger = logging.getLogger("ComfyUIProxy")

_refresh_lock = asyncio.Lock()  # one fetch at a time (enable, URL change and a job starting can overlap)
_deferred_logged = False
_refreshing = 0  # refresh_models_cache() calls in progress, including ones still waiting for the lock
_background_tasks = set()  # keeps schedule_refresh() tasks from being garbage-collected mid-run


def _gpu_active() -> bool:
    """True if a GPU instance is already up — a live shadow progress relay
    (a websocket connected to it) or a tracked incomplete job — so asking it
    for something wakes nothing. Imported here, not at module level, so this
    module stays free of import cycles."""
    from . import relay, state
    return state.has_incomplete_job() or relay.has_active_relay()


def _cpu_endpoint_configured() -> bool:
    """A CPU URL that is set and genuinely different from the GPU one (the
    same URL under a second label is just the GPU endpoint again)."""
    cpu = forwarder.target_base(use_cpu=True)
    return bool(cpu) and cpu != forwarder.target_base()


def _cached_for(cfg, gpu_base) -> bool:
    """A model list is cached for exactly this remote (a list cached for a
    different URL belongs to another server, so it doesn't count)."""
    return bool(cfg.get("models_cache")) and cfg.get("models_cache_url") == gpu_base


def cached_models(cfg=None) -> dict:
    """The model list cached for the *current* remote URL, or {} if there is
    none. A list cached under another URL belongs to another server, which may
    have different models, so it is never used for this one — not for the
    dropdowns, not for the panel's status."""
    cfg = cfg if cfg is not None else cfgmod.load_config()
    gpu_base = forwarder.target_base()
    if gpu_base and _cached_for(cfg, gpu_base):
        return cfg.get("models_cache") or {}
    return {}


_NOT_MODEL_FOLDERS = {"custom_nodes"}  # folder_paths entries that don't hold model files
_MAX_INPUT_FILES = 50000  # stop listing the local input folder after this many files
_PLACEHOLDER_OPTIONS = {"", "none", "None"}  # "no model" entries that sit in some dropdowns


def _local_input_files() -> frozenset:
    """The files of this computer's own "input" folder, as paths relative to it
    (with "/" as the separator), and the names of its subfolders. Nodes such as
    LoadImage and VHS Load Video list these files, and VHS Load Images lists the
    subfolders. The remote may not have them."""
    try:
        import folder_paths
        root = folder_paths.get_input_directory()
    except Exception:
        return frozenset()
    files = set()
    for dirpath, dirnames, filenames in os.walk(root):
        rel = os.path.relpath(dirpath, root)
        if rel == ".":
            files.update(dirnames)
        for name in filenames:
            files.add(name if rel == "." else f"{rel}/{name}".replace(os.sep, "/"))
        if len(files) >= _MAX_INPUT_FILES:
            break
    return frozenset(files)


def _local_model_file_sets() -> list:
    """The file list of every model folder this ComfyUI knows about
    (checkpoints, loras, vae, controlnet, ...), taken from its own
    folder_paths, and the file list of its "input" folder. Empty if
    folder_paths isn't available."""
    try:
        import folder_paths
    except ImportError:
        return []
    file_sets = []
    for name in list(getattr(folder_paths, "folder_names_and_paths", {})):
        if name in _NOT_MODEL_FOLDERS:
            continue
        try:
            files = folder_paths.get_filename_list(name)
        except Exception:
            continue
        if files:
            file_sets.append(frozenset(files))
    input_files = _local_input_files()
    if input_files:
        file_sets.append(input_files)
    return file_sets


def _combo_options(pdef):
    """The options list of a dropdown input definition, or None if it isn't
    one. Handles both [[opt, ...], {...}] and ["COMBO", {"options": [...]}]."""
    if isinstance(pdef, list) and pdef:
        if isinstance(pdef[0], list):
            return pdef[0]
        if pdef[0] == "COMBO" and len(pdef) > 1 and isinstance(pdef[1], dict) \
                and isinstance(pdef[1].get("options"), list):
            return pdef[1]["options"]
    return None


def hide_local_models(data) -> int:
    """Empty every dropdown in an /object_info dict (in place) whose options
    are files from this computer's own model folders or its input folder
    (images, videos, ...). Used while the
    proxy is on but no model list is cached for the remote yet: those local
    files may not exist there, so offering none is safer than offering them.
    Other dropdowns (samplers, schedulers, ...) are not touched. A dropdown that
    joins the files of two folders (the CLIP loaders of ComfyUI-GGUF list the
    "clip" and the "clip_gguf" folders together) is emptied too: all its options
    must look like file names (they have a ".") and all be files of some folder.
    The dropdowns named in config.LOCAL_ONLY_FIELDS are emptied too.
    Returns how many dropdowns were emptied."""
    if not isinstance(data, dict):
        return 0
    file_sets = _local_model_file_sets()
    if not file_sets:
        return 0
    all_files = frozenset().union(*file_sets)
    local_only = tuple(getattr(cfgmod, "LOCAL_ONLY_FIELDS", ()))
    hidden = 0
    for node_name, node_info in data.items():
        inputs = node_info.get("input") if isinstance(node_info, dict) else None
        if not isinstance(inputs, dict):
            continue
        for group in ("required", "optional"):
            group_inputs = inputs.get(group)
            if not isinstance(group_inputs, dict):
                continue
            for pname, pdef in group_inputs.items():
                options = _combo_options(pdef)
                if not options:
                    continue
                real = {o for o in options if isinstance(o, str) and o not in _PLACEHOLDER_OPTIONS}
                if (real and (
                    any(real <= files for files in file_sets)
                    or (real <= all_files and all("." in o for o in real))
                )) or any(fnmatch.fnmatchcase(f"{node_name}.{pname}", pat) for pat in local_only):
                    if isinstance(pdef[0], list):
                        pdef[0] = []
                    else:
                        pdef[1]["options"] = []
                    hidden += 1
    return hidden


def needs_refresh() -> bool:
    """True when there is a remote URL but no model list cached for it yet."""
    gpu_base = forwarder.target_base()
    if not gpu_base:
        return False
    return not _cached_for(cfgmod.load_config(), gpu_base)


def is_refreshing() -> bool:
    """True while a model-list fetch is running or queued. The panel shows
    "Updating model list..." for as long as this is the case."""
    return _refreshing > 0


def schedule_refresh(force: bool = False, manual: bool = False):
    """Run refresh_models_cache() in the background — unless it would only
    hand back the list that is already cached, in which case nothing starts.
    The refresh counts as in progress from this very call, before the task
    has had a chance to run, so a status read right afterwards (the config
    POST's own response) already says "updating" rather than "not cached"."""
    global _refreshing
    gpu_base = forwarder.target_base()
    if not gpu_base:
        return None
    if not force and _cached_for(cfgmod.load_config(), gpu_base):
        return None

    async def _run():
        try:
            await refresh_models_cache(force=force, manual=manual)
        except Exception as e:
            logger.warning(f"[ComfyUI Proxy] Remote model list refresh failed: {e}")

    _refreshing += 1
    try:
        task = asyncio.create_task(_run())
    except BaseException:
        _refreshing -= 1
        raise
    _background_tasks.add(task)

    def _done(t):
        global _refreshing
        _refreshing -= 1
        _background_tasks.discard(t)

    task.add_done_callback(_done)
    return task


async def refresh_models_cache(force: bool = False, manual: bool = False, after_upload: bool = False):
    """Fetch the remote's model list and cache it (see _refresh_models_cache);
    counted by is_refreshing() while it runs or waits for its turn."""
    global _refreshing
    _refreshing += 1
    try:
        return await _refresh_models_cache(force=force, manual=manual, after_upload=after_upload)
    finally:
        _refreshing -= 1


_upload_refresh_due = None  # time (time.monotonic) when the waiting refresh starts; None if none waits
_upload_refresh_first = 0.0  # time of the first upload that the waiting refresh waits for


def _is_upload_field(pdef) -> bool:
    """True for a dropdown input that lists uploaded files. Such a node of
    ComfyUI itself sets an upload flag in the options of the input
    ("image_upload" in LoadImage, "audio_upload" in LoadAudio, ...). Nodes
    that set no flag (the VHS ones) are named in config.INPUT_FILE_FIELDS."""
    opts = pdef[1] if isinstance(pdef, list) and len(pdef) > 1 else None
    return isinstance(opts, dict) and any(
        isinstance(k, str) and k.endswith("_upload") and v is True for k, v in opts.items()
    )


def schedule_upload_refresh():
    """Fetch the remote lists of input files again, in the background, after a
    file upload finished on the remote, so the new file shows in the dropdowns
    (for example, the video list of VHS Load Video). The fetch waits until no
    upload has finished for config.UPLOAD_REFRESH_DELAY seconds, so a batch of
    uploads gets one fetch. It starts at the latest config.UPLOAD_REFRESH_MAX_WAIT
    seconds after the first upload of the batch."""
    global _upload_refresh_due, _upload_refresh_first
    if not forwarder.target_base():
        return None
    now = time.monotonic()
    delay = max(0.0, float(cfgmod.UPLOAD_REFRESH_DELAY))
    if _upload_refresh_due is not None:
        # A fetch is already waiting: it waits again for this upload.
        latest = _upload_refresh_first + max(delay, float(cfgmod.UPLOAD_REFRESH_MAX_WAIT))
        _upload_refresh_due = min(now + delay, latest)
        return None
    _upload_refresh_first = now
    _upload_refresh_due = now + delay

    async def _run():
        global _upload_refresh_due
        try:
            while True:
                wait = _upload_refresh_due - time.monotonic()
                if wait <= 0:
                    break
                await asyncio.sleep(wait)
        finally:
            _upload_refresh_due = None  # an upload from now on starts a new fetch
        try:
            await refresh_input_lists()
        except Exception as e:
            logger.warning(f"[ComfyUI Proxy] Remote input file list refresh after an upload failed: {e}")

    task = asyncio.create_task(_run())
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)
    return task


async def refresh_input_lists():
    """Fetch again only the cached dropdowns that list uploaded input files
    (see _refresh_input_lists); counted by is_refreshing() while it runs."""
    global _refreshing
    _refreshing += 1
    try:
        return await _refresh_input_lists()
    finally:
        _refreshing -= 1


async def _refresh_input_lists():
    """Ask the remote for the nodes that have an input file dropdown
    (GET /object_info/<node>, which does not scan the model folders) and put
    their new option lists in the cache. The other lists stay as they are.
    Without a cached list for this remote, or with a cache from an older
    version that does not say which dropdowns hold input files, all the lists
    are fetched once instead. A node that cannot be fetched keeps its old list."""
    gpu_base = forwarder.target_base()
    if not gpu_base:
        return None
    cfg = cfgmod.load_config()
    fields = cfg.get("models_input_fields")
    if not _cached_for(cfg, gpu_base) or not isinstance(fields, list):
        return await refresh_models_cache(force=True, after_upload=True)
    cached = cfg.get("models_cache") or {}
    fields = set(fields) | {k for k in cfgmod.INPUT_FILE_FIELDS if k in cached}

    nodes = {}
    for key in sorted(fields):
        node, _, param = str(key).partition(".")
        nodes.setdefault(node, []).append(param)
    if not nodes:
        return cached_models(cfg)  # the remote has no input file dropdowns

    async with _refresh_lock:
        cfg = cfgmod.load_config()
        if not _cached_for(cfg, gpu_base):
            return None
        # The endpoint that took the upload is awake: no wake check is needed.
        if _gpu_active():
            use_cpu = False
        elif _cpu_endpoint_configured():
            use_cpu = True  # the CPU container took the upload and shares the input folder
        else:
            use_cpu = False  # the GPU took the upload
        label = "CPU" if use_cpu else "GPU"
        base = forwarder.target_base(use_cpu)

        session = forwarder.get_tracking_session()
        timeout = forwarder.get_timeout()
        headers = {"Accept-Encoding": forwarder.get_safe_accept_encoding()}
        auth_key = cfgmod.get("remote_cpu_auth_key" if use_cpu else "auth_key")
        if auth_key:
            headers["Authorization"] = f"Bearer {auth_key}"

        updated = {}
        for node, params in nodes.items():
            try:
                async with session.get(f"{base}/object_info/{quote(node, safe='')}", headers=headers, timeout=timeout) as resp:
                    if resp.status >= 400:
                        logger.warning(f"[ComfyUI Proxy] Remote {label} returned HTTP {resp.status} while fetching the input file list of {node}")
                        continue
                    data = await resp.json(content_type=None)
            except Exception as e:
                logger.warning(f"[ComfyUI Proxy] Failed to fetch the input file list of {node} from the {label}: {e}")
                continue
            node_info = data.get(node) if isinstance(data, dict) else None
            inputs = node_info.get("input") if isinstance(node_info, dict) else None
            if not isinstance(inputs, dict):
                continue
            for param in params:
                for group in ("required", "optional"):
                    group_inputs = inputs.get(group)
                    pdef = group_inputs.get(param) if isinstance(group_inputs, dict) else None
                    if isinstance(pdef, list) and pdef and isinstance(pdef[0], list):
                        updated[f"{node}.{param}"] = pdef[0]

        cfg = cfgmod.load_config()
        if not updated or cfg.get("models_cache_url") != gpu_base:
            return cached_models(cfg)  # nothing new, or the URL changed while fetching
        models = {**(cfg.get("models_cache") or {}), **updated}
        cfgmod.update_config({"models_cache": models})
        logger.info(f"[ComfyUI Proxy] Refreshed {len(updated)} input file list(s) from the {label} ({base}) after an upload.")
        return models


async def _refresh_models_cache(force: bool = False, manual: bool = False, after_upload: bool = False):
    """Fetch the remote's model list and cache it. `force` refetches even if
    one is cached; `manual` says the user asked for it (the "Refresh Models"
    button), which makes it worth waking a GPU when there is no cheaper way
    to get the list. `after_upload` says a file was just uploaded: the
    remote that took it is awake, so it is treated like `manual`, but it is
    not woken."""
    global _deferred_logged
    gpu_base = forwarder.target_base()
    if not gpu_base:
        return None

    async with _refresh_lock:
        cfg = cfgmod.load_config()
        if not force and _cached_for(cfg, gpu_base):
            return cfg["models_cache"]  # already cached for this exact URL

        wake = False
        if _gpu_active():
            use_cpu = False  # already awake: ask it, nothing to wake
        elif _cpu_endpoint_configured():
            use_cpu = True  # a file listing doesn't need a GPU: ask the cheap CPU container
            wake = not after_upload  # after an upload, it is awake: it just took the file
        elif manual or after_upload or not _cached_for(cfg, gpu_base):
            # No CPU endpoint to ask. Either the user explicitly wants the list
            # now, or there is none at all yet — and a workflow can't be set up
            # without picking models — so here the GPU is worth waking.
            use_cpu = False
            wake = not after_upload  # after an upload, the GPU is awake: it just took the file
            if wake:
                logger.info(
                    "[ComfyUI Proxy] Waking the GPU to fetch the remote model list "
                    f"({'you asked for a refresh' if manual else 'no model list yet and no CPU endpoint configured'})."
                )
        else:
            if not _deferred_logged:
                _deferred_logged = True
                logger.info(
                    "[ComfyUI Proxy] Not refetching the remote model list yet: the GPU isn't running and no "
                    "separate CPU endpoint is configured. It will be refreshed the next time the GPU starts for a job."
                )
            return cached_models(cfg)
        _deferred_logged = False

        label = "CPU" if use_cpu else "GPU"
        base = forwarder.target_base(use_cpu)
        if wake:
            await forwarder.wake_remote_if_needed("fetching remote model list", use_cpu=use_cpu)

        session = forwarder.get_tracking_session()
        timeout = forwarder.get_timeout()
        headers = {"Accept-Encoding": forwarder.get_safe_accept_encoding()}
        auth_key = cfgmod.get("remote_cpu_auth_key" if use_cpu else "auth_key")
        if auth_key:
            headers["Authorization"] = f"Bearer {auth_key}"

        try:
            async with session.get(f"{base}/object_info", headers=headers, timeout=timeout) as resp:
                if resp.status >= 400:
                    logger.warning(f"[ComfyUI Proxy] Remote {label} returned HTTP {resp.status} while fetching model list")
                    return cached_models(cfg)
                data = await resp.json(content_type=None)
        except Exception as e:
            logger.warning(
                f"[ComfyUI Proxy] Failed to fetch remote model list from the {label}: {e}. "
                "If this is a decode/compression error, install the 'Brotli' and 'backports.zstd' packages."
            )
            return cached_models(cfg)

        models = {}
        input_fields = []  # the dropdowns that list uploaded input files (see _is_upload_field)
        for node_name, node_info in (data if isinstance(data, dict) else {}).items():
            if not isinstance(node_info, dict):
                continue
            inputs = node_info.get("input", {})
            for group in ("required", "optional"):
                for pname, pdef in inputs.get(group, {}).items():
                    # ComfyUI combo/dropdown inputs are encoded as [[opt1, opt2, ...], {...}]
                    if isinstance(pdef, list) and len(pdef) > 0 and isinstance(pdef[0], list):
                        models[f"{node_name}.{pname}"] = pdef[0]
                        if _is_upload_field(pdef) or f"{node_name}.{pname}" in cfgmod.INPUT_FILE_FIELDS:
                            input_fields.append(f"{node_name}.{pname}")

        if not models:
            # e.g. a gateway or cold-start page answered 200 with JSON that isn't
            # a real /object_info. Never let that replace a good list.
            logger.warning(
                f"[ComfyUI Proxy] The {label} returned no dropdown fields in /object_info; "
                "keeping the model list that was cached before (if any)."
            )
            return cached_models(cfg)

        cfgmod.update_config({"models_cache": models, "models_cache_url": gpu_base, "models_input_fields": input_fields})
        logger.info(f"[ComfyUI Proxy] Cached remote model list from the {label} ({base}) ({len(models)} dropdown fields).")
        return models
