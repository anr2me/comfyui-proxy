# ComfyUI Proxy

Lets you run ComfyUI locally while sending the actual image/video generation
to a cloud or serverless GPU elsewhere. Editing your workflow, browsing
nodes, and the rest of the UI all stay fully local and work even with the
proxy off or no internet connection — only the parts that need a GPU
(queuing a prompt, checking progress, fetching the result) get sent to the
remote machine.

A small draggable pill in the corner of the screen lets you turn this on or
off, and expands into a settings panel.

<i><b>Note:</b> This custom node was mainly tested on ComfyUI deployed at Modal.com using https://github.com/anr2me/modal-comfyui  
(ComfyGPU's URL for Remote GPU URL, and optionally ComfyCPU's URL for Remote CPU URL).</i>

## Install

Install `comfyui-proxy` via ComfyUI-Manager.

Or alternatively, clone this repository into `ComfyUI/custom_nodes/` directory and restart ComfyUI. 
```bash
cd ComfyUI/custom_nodes
git clone https://github.com/anr2me/comfyui-proxy.git
```
No extra setup needed — it only uses libraries ComfyUI already ships with.

If you ever see a decoding/compression-related error in the console, you
can optionally install `Brotli` + `backports.zstd` from `requirements.txt`:
```bash
cd comfyui-proxy
pip install -r requirements.txt
```

<i><b>Note:</b> It's recommended to install the same custom nodes on your local ComfyUI with the one available on your server side ComfyUI, so you can use those custom nodes on your workflow locally.  
Meanwhile, some file list (i.e. models, input, sampler/scheduler, etc.) will be pulled from remote/server side ComfyUI, thus you can't use your local files that don't exist on server side when the Remote GPU is enabled.</i>

## Settings

Tap the pill, then the label, to open the panel.

- **Remote GPU URL** — your cloud/serverless ComfyUI endpoint. Required to
  use the proxy at all.
- **Remote GPU Auth Key** *(optional)* — a bearer token, if your endpoint
  needs one.
- **Remote CPU URL** *(optional)* — a second, separate endpoint that shares
  the same storage as your GPU one but doesn't need a GPU itself. If you
  have one, uploading input images/videos and viewing/downloading output results can use this
  cheaper endpoint instead of waking the GPU just to serve a file, and the
  model list is fetched from it too. This
  only helps if it's a genuinely different, separately-running endpoint —
  pointing it at the same URL as your GPU one does nothing useful.
- **Remote CPU Auth Key** *(optional)* — bearer token for the CPU endpoint,
  if it needs one. The proxy saves both Auth Keys on your computer. See
  [Security](#security).
- **Timeout** — how long to wait for the remote to respond before giving
  up, in seconds. Serverless GPUs can take a while to cold-start when
  capacity is scarce, so this defaults fairly high (300s). Raise it if you
  see timeout errors right after queuing a prompt. While the proxy is on,
  the **Run** button waits this long too — ComfyUI itself
  normally gives up after 60 seconds, which a cold start can easily outlast.
  A file upload uses this value in a different way. See
  [What happens automatically](#what-happens-automatically).
- **Unresponsive-GPU polling cooldown** — if the remote stops responding
  entirely, pauses automatic background checks for this many seconds before
  trying again, so a broken connection doesn't keep your serverless
  instance looking "busy" forever. If it still doesn't answer the next
  time, the proxy stops checking until you queue a new prompt or use
  **Clear Stuck State**. If your provider takes longer than the default
  (70s) to actually shut down an idle instance, raise this. It's also how
  long a thumbnail or file the remote couldn't provide (no credits left, a
  container that won't start, a deleted file) is left alone before the proxy
  asks for it again — doubling each time it fails again, up to 10 minutes —
  so scrolling through broken thumbnails doesn't keep hitting the remote.
  **Clear Stuck State** makes it try again at once.
- **Post-completion delay** — after a job finishes, keeps the live progress
  connection open a few extra seconds so the progress bar and the final log
  lines (like "Prompt executed in …") finish arriving before disconnecting.
- **Saved job history size** — how many finished jobs to remember on your
  computer (500 by default). They're kept in `jobs_history.db` inside this
  folder, separately for each Remote GPU URL, so the Media Assets panel
  still lists your older jobs after ComfyUI or the remote restarts, without
  waking the remote. Deleting or clearing jobs in the panel removes them
  from it too.
- **Auto-download jobs output** *(on by default)* — saves the output files of a
  job to your local `output` folder when the job finishes. It does not download
  the output of old jobs. If a file with the same name already exists, the proxy
  keeps it. Big files download in the background and resume if interrupted. The
  connection to the GPU stays open until the downloads finish. If you have a
  **Remote CPU URL**, the CPU endpoint sends the files.
- **Auto-download viewed input/output** *(on by default)* — saves the
  images and videos you view in the Media Assets panel to your local
  `output` / `input` folder. Once a file is saved, it's shown from your own
  computer, so switching browser tabs or reopening the panel no longer
  wakes the remote just to redraw thumbnails. Big files finish downloading
  in the background and pick up where they left off if interrupted (you may
  briefly see `.tmp` / `.map` files next to them), and the connection to the
  GPU/CPU instance stays open until they're done. ComfyUI is also asked to add the new
  files to your local Assets list. If a local file with the same name
  already exists, it's used as-is.
  If a file is only partly on your computer, the proxy plays the parts that
  you have from your computer. The remote starts only when you play or seek
  to a part that you do not have yet. The proxy also tells the file size and
  type from your computer. A preview or thumbnail of an incomplete file
  still comes from the remote.
- **Keep GPU warm for video/image viewing** *(off by default)* — only
  relevant if you don't have a Remote CPU URL, and usually unnecessary if
  **Auto-download viewed input/output** is on. Normally, once a job
  finishes, the connection to the GPU closes after a few seconds and the
  GPU can shut down — which can cut off a video you're still watching.
  Turning this on keeps that connection open for as long as you keep
  viewing images/videos, so playback doesn't get cut off. This has a real
  cost, since it keeps paying for the GPU while you're watching.
  - **View-activity idle timeout** *(appears once the option above is
    ticked)* — how long to keep the connection open after the last time
    you viewed something, before giving up.

## What happens automatically

- Editing your workflow, browsing nodes, and most of the UI never touch the
  remote GPU — only the few actions that actually need one do.
- The remote is only woken up when you queue a prompt, check the queue, or
  (if configured) when something actually needs to upload/view a file and
  no separate CPU endpoint is available.
- A big video can take a long time to upload. For an upload, the **Timeout**
  is the longest time that the proxy waits for data from the remote. The
  upload itself can take longer than the **Timeout**. The proxy stops an upload
  that takes more than 30 minutes (1800 seconds). To change this limit, edit
  `UPLOAD_HARD_CEILING` in `proxy/config.py`.
- When an upload finishes, the console log shows the name of the file that the
  remote saved. For example:
  `Upload completed on remote CPU: video.mp4 (type: input, 120.5 MB in 83s).`
  Use this name to find your file. The remote can change the name. For
  example, it saves a second `video.mp4` as `video (1).mp4`. If an upload fails, the
  log shows an error and the file did not arrive.
- The remote can answer a long upload with a redirect (HTTP 303), because
  one request has a time limit there. For example, Modal uses 150 seconds.
  The browser follows the redirect and waits for the end of the upload. The
  proxy sends this follow-up request to the same endpoint as the upload.
  The log shows a line when the redirect happens. The lines about the CPU
  endpoint show the request method, so you can see the POST request and
  the follow-up GET request. The log also shows a line when the remote
  answers an upload with another HTTP 3xx or 4xx status. The upload-completed line
  and the refresh of the input file lists come when the follow-up request
  finishes. The size and the time in the upload-completed line are those of
  the whole upload, from the first request.
- If you press **Run** while the GPU is still starting up, each click shows
  up in the **Job Queue** straight away, marked as waiting for a machine, so
  you know it registered (and how many you've queued). You can cancel these
  entries, or use **Clear queue**, before the GPU is ready — that never
  wakes it. They're replaced by the real jobs once the GPU is up, and
  removed again if starting it fails; as a safety net they also vanish by
  themselves after your **Timeout** plus 60 seconds (change
  `QUEUE_PLACEHOLDER_MARGIN` in `proxy/config.py` to adjust that margin).
- Just opening panels like job history or logs never wakes the GPU on its
  own — if nothing's running, you'll see what's saved on your computer (like
  your job history) instead of the proxy reaching out and spinning something
  up just to look.
- Once a job finishes, the proxy keeps things open just long enough for the
  progress bar and final log lines to arrive, then disconnects — unless a
  file is still being auto-downloaded (it waits for that to
  finish) or you've turned on **Keep GPU warm**.
- Some nodes queue the next job by themselves on the remote. VHS Meta Batch
  Manager does this for each batch. The proxy does not send these jobs, but it
  finds them. It tracks each job that runs or waits on the remote for your
  session, and it keeps the progress connection open until all of them are
  done. The console log shows a line like `Remote GPU has job <id> for client
  <id> that did not come through the proxy ... tracking it now.` Jobs of other
  sessions do not keep the connection open.
- If the remote refuses a job (for example, a node has a value that is not in
  its list), the error dialog shows as usual. The proxy then closes the live
  progress connection at once, unless you have other jobs running. The GPU
  can then shut down.
- If the live progress connection has no job on it for 60 seconds, the proxy
  closes it. This stops an idle connection from keeping the GPU awake. To
  change the time, edit `IDLE_STREAM_TIMEOUT` in `proxy/config.py`. Set it to
  `0` to turn this off.
- Model/checkpoint dropdowns show what your remote machine has, not your
  local files. The list is fetched when you save a URL or turn the proxy on;
  the panel says **Updating model list...** meanwhile, then **Remote model
  list cached (N fields)**. If it says **not yet cached**, the fetch failed
  (see the console log) and the model dropdowns stay empty until it works,
  so you can't pick a model the server might not have. This includes the
  dropdowns that join the files of two folders, such as the CLIP loaders of
  ComfyUI-GGUF. Each list belongs to
  its URL: another server's list is never reused, and a failed refresh
  keeps the last good list for the same URL. With a **Remote
  CPU URL** the list is fetched from that cheaper endpoint; without one the
  GPU is used if it's already up, and woken only when you have no list yet.
  Added models on the server? Use **Refresh Models** — it fetches right away,
  waking the GPU (or the CPU endpoint) if needed. If the dropdowns still look
  stale, reload the ComfyUI browser tab.
  The dropdowns of input files (for example, the video list of VHS Load
  Video) work the same way. They show the files in the `input` folder of the
  remote. They do not show files that exist only on your computer. If the
  proxy has no list yet, these dropdowns stay empty. VHS Load Video shows
  only the files directly in the `input` folder that have the extension
  `webm`, `mp4`, `mkv`, `gif` or `mov`. It does not show files in
  subfolders. VHS Load Images (Upload) shows the subfolders of `input`
  (it ignores `clipspace`), not files.
  When an upload finishes, the proxy fetches again only the lists of input
  files. It does not fetch the model lists again, so many models do not
  make this slow. The proxy waits until no upload has finished for 2
  seconds, so a batch of uploads gets one fetch. It waits at most 30
  seconds after the first upload of the batch. The proxy finds these lists from the upload
  flag that the nodes of ComfyUI set on the dropdown (for example,
  `image_upload` in Load Image), and from `INPUT_FILE_FIELDS` in
  `proxy/config.py`. That list has the VHS Load Video, VHS Load Video
  FFmpeg, VHS Load Audio (Upload) and VHS Load Images (Upload) dropdowns.
  Add the dropdowns of other custom nodes to it. If the CPU endpoint took
  the upload, the proxy asks the CPU endpoint. The proxy does not wake the
  endpoint first, because the upload just woke it. If the proxy saved its
  lists with an older version, the first upload fetches all lists once. To
  load the new list, press `R` in ComfyUI or reload the browser tab. To
  change the wait times, edit `UPLOAD_REFRESH_DELAY` and
  `UPLOAD_REFRESH_MAX_WAIT` in `proxy/config.py`.
- The MiniMax H3 RefMods nodes work the same way. Their `mod_` dropdowns
  show the mods in the `models/refmods` folder of the remote. If the proxy
  has no list yet, these dropdowns stay empty. `LOCAL_ONLY_FIELDS` in
  `proxy/config.py` sets this. These nodes also have a **Refresh RefMods**
  button and a **RefMod library** dialog. Both ask the route
  `/refmods/library`. The proxy sends this route to the remote, so they show
  the mods of the remote, not those of your computer. It uses the CPU
  endpoint if you have one, or the GPU while it runs. In other cases, the
  proxy answers HTTP 503 and the node keeps its list. The proxy does not
  wake the GPU for this route. To send the list route of another custom
  node to the remote, add it to `REMOTE_LIST_ROUTES` in
  `proxy/server_hooks.py`. The remote needs the same custom node.
- The **Imported** tab of the Media Assets panel lists the files on the
  remote (those you uploaded or imported), not the ones on your computer.
  The proxy keeps this list and the asset lists on your computer (in
  `remote_files.db`, separately for each URL). It shows the saved list and does
  not wake the remote. It asks the remote again only if one of these conditions
  is true:
  - There is no saved list for the request.
  - The saved list is more than 1 day old.
  - For asset lists: a job ended, a file upload finished, or you changed an
    asset. An output scan also causes this.
  - You clicked **Refresh Models**, or you changed a remote URL.

  To ask the remote, the proxy uses your **Remote CPU URL**. If you do not have
  one, it uses the GPU, but only while the GPU runs. If the proxy cannot ask the
  remote, you see the saved list. If there is no saved list, you see an empty
  list. When the proxy asks the remote, the console log shows the request. If
  you add files to the remote by a different method, click **Refresh Models**.
  With `--enable-assets` on your local ComfyUI the panel uses the asset lists
  instead, with previews and edits too, and the proxy gets all of it from
  the remote (the lists also from the saved copy).  </br>_Safest:_ when you have a **Remote CPU URL**, turn the assets
  system on only for that CPU container and leave it off on the GPU one;
  after your last job finishes, the proxy then asks the CPU container to
  rescan its output folder once, so new results show up (not after every
  job, since that scan walks the whole folder). If both containers run it on
  one shared user folder, ComfyUI's lock on the database may not hold across
  them (watch for "database is locked" message).
- If your computer has no GPU, the proxy shows a placeholder GPU (an NVIDIA L4
  with 24 GB by default). The GPU meters of these monitors then still appear:
  Crystools (the original, or its MonitorOnly fork), comfyui-resource-monitor,
  ComfyUI-KikoStats, ComfyUI Advanced Monitor, Feixue Universal Monitor and
  ComfyUI Vitals.
  While a job runs, they show the readings of the remote GPU. To do this,
  install the same monitor on the remote. The proxy does not change the other
  values that KikoStats and Feixue show, such as the temperature. Advanced
  Monitor shows "—" and Vitals shows "N/A" instead of a temperature for the
  placeholder GPU. While a
  job runs, these actions affect the remote machine, not your computer: the
  unload and purge actions of Advanced Monitor (click the VRAM or RAM meter)
  and the **Deep Free Now** button of Feixue.
  To change the placeholder, edit `GPU_NAME`, `GPU_COUNT` and `GPU_VRAM_GB`
  near the top of `proxy/config.py`.
- Before sending a prompt, the proxy checks that the remote really is a running
  ComfyUI. If the address answers but isn't (HTTP 404 from a stopped app or a
  usage limit or credits used up at your provider; 401/403 for a wrong Auth
  Key), the **Run** button says so instead of failing with an unexplained
  error, and nothing is sent to the remote.

## Security

How the proxy handles your Auth Keys and your remote hosts.

- **Saved Auth Keys.** The proxy saves both Auth Keys as plain text in
  `proxy_config.json`, in this folder. Keep this file private. Do not add it
  to Git. If you change the host of a URL, the proxy removes the saved key for
  that URL. This stops a key from going to a different server. Enter the key
  again if the new endpoint needs one.
- **Hidden hosts and keys in logs.** The proxy hides the host of your remote
  URLs and your Auth Keys in its own log lines and in the errors it shows in
  the UI. It shows placeholders such as `<RemoteGPU_Host>` and
  `<RemoteGPU_AuthKey>` instead. You can paste these lines in a bug report.
  While the proxy is on, it does the same for the log lines and `print`
  output of ComfyUI and other extensions. When you turn the proxy off, these
  lines show as the extension wrote them. Read them before you share them.
  The proxy does not cover an extension that writes to its own file.
- **Clean text from the remote.** The remote can write its own host in error
  messages and log lines. The proxy replaces the host and the Auth Keys in
  this text with the same placeholders. It also removes the host from
  redirects and cookie settings, so your browser never gets the host. It does
  not change files or the normal answers to your requests.
- **Private data stays on your computer.** The proxy does not send these
  items to the remote: your browser's cookies, your login (the `Authorization`
  header), the address of your page (`Origin`, `Referer`) and forwarding
  headers (such as `X-Forwarded-For`). The remote gets only the Auth Key that
  you set.

## If something seems stuck

Open the panel and use:
- **Clear Stuck State** — tells the proxy to forget about any job or
  connection it thinks is still active, without needing to restart ComfyUI.
  Use this if queuing a new prompt seems to hang or do nothing, or if the
  proxy gave up checking an unresponsive GPU and you want it to try again.
- **Reset to Defaults** — resets every setting above back to its default
  (and turns the proxy off). Asks for confirmation first, since it clears
  your saved URLs and keys too.

The ComfyUI console log explains what the proxy is doing as it happens —
when it's waking the remote, which endpoint a request went to, and why, so
if something looks off that's the first place to check. For example:  
- If you saw HTTP status 5XX in the logs, it means something wrong happened on server side (ie. Comfy server might be crashed or not ready yet).  
- If the remote GPU is preempted or scaled down mid-job, an error dialog (like a failed job's) tells you the queued jobs were lost, the queue count goes back to 0, and the console logs an error: **Remote GPU got interrupted while having N queued job(s)**. Just press **Run** again.  
