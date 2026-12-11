"""Coordinate the two independent transfer lanes and the SSH control stream."""

import asyncio
import contextlib
import json
import shlex
import subprocess
import time
from pathlib import Path

from browser import AutoPanel
from transfer_core import Progress, TransferError, checked_job
from win_notify import changed_in
from windows import Desktop, finalize, job_paths, receipt_identity, staging_ready, verified


def ssh_command(config, *args):
    host = config["ssh_host"]
    if not host or host.startswith("-") or any(ch.isspace() for ch in host):
        raise TransferError("INVALID_SSH_HOST", "Use an OpenSSH host alias.")
    command = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
            "-o", "ConnectTimeout=12", "-o", "ServerAliveInterval=30",
            "-o", "ServerAliveCountMax=3"]
    if config.get("ssh_identity"):
        command.extend(["-o", "IdentitiesOnly=yes", "-i", str(Path(config["ssh_identity"]).expanduser())])
        remote = ["research-transfer-v1", *args]
    else:
        remote = [config.get("cloud_python", "python3"), "-B", config["cloud_script"],
                  "--instance", config["instance"], "--cloud-state", config["cloud_state"]]
        if config.get("cloud_scratch"):
            remote.extend(["--cloud-scratch", config["cloud_scratch"]])
        remote.extend(["cloud", *args])
    return [*command, host, shlex.join(remote)]


def command_error(stderr):
    for line in (stderr or "").splitlines():
        try:
            data = json.loads(line)
            if isinstance(data, dict) and "error" in data and "detail" in data:
                return TransferError(data["error"], data["detail"])
        except (ValueError, TypeError):
            continue
    if "permission denied" in (stderr or "").lower():
        return TransferError("SSH_AUTH_REQUIRED", "OpenSSH needs working noninteractive authentication.")
    if "can't open file" in (stderr or "").lower():
        return TransferError("CLOUD_SCRIPT_MISSING", "The queue script is missing at cloud_script.")
    return TransferError("SSH_UNAVAILABLE", "The AutoDL SSH control connection is unavailable.")


def run_cloud(config, *args, records=None):
    try:
        result = subprocess.run(ssh_command(config, *args), input=json.dumps(records) if records is not None else "",
                                encoding="utf-8", capture_output=True, check=False)
    except OSError:
        raise TransferError("SSH_UNAVAILABLE", "The OpenSSH executable is unavailable.") from None
    if result.returncode:
        raise command_error(result.stderr)
    return json.loads(result.stdout) if result.stdout else None


class TransferSlots:
    """Prioritize readbacks and add a second source only while bytes are moving."""

    def __init__(self):
        self.active = {}
        self.waiting = []
        self.changed = asyncio.Event()
        self.serial = 0

    def wake(self):
        self.changed.set()
        self.changed = asyncio.Event()

    def progress(self, source, count, rate):
        if source not in self.active:
            return
        previous, _ = self.active[source]
        moving = rate > 0 if rate is not None else count is not None and count > previous
        self.active[source] = (previous if count is None else count, time.monotonic() if moving else None)
        self.wake()

    @contextlib.asynccontextmanager
    async def acquire(self, source, readback):
        self.serial += 1
        request = (0 if readback else 1, self.serial, source)
        self.waiting.append(request)
        entered = False
        try:
            while True:
                eligible = [row for row in self.waiting if row[2] not in self.active]
                recent = any(stamp is not None and time.monotonic() - stamp < 10
                             for _, stamp in self.active.values())
                if eligible and min(eligible) == request and len(self.active) < (2 if recent else 1):
                    self.waiting.remove(request)
                    self.active[source] = (0, None)
                    entered = True
                    self.wake()
                    break
                await self.changed.wait()
            yield
        finally:
            if entered:
                del self.active[source]
            else:
                self.waiting.remove(request)
            self.wake()


class Worker:
    def __init__(self, config, state, queue, *, client_lock=None, peers=(), slots=None):
        self.config, self.state, self.queue = config, state, queue
        self.upload_wake = asyncio.Event()
        self.download_wake = asyncio.Event()
        self.receipt_wake = asyncio.Event()
        self.link_ready = asyncio.Event()
        self.panel_lock = asyncio.Lock()
        self.client_lock = client_lock if client_lock is not None else asyncio.Lock()
        self.peers = peers
        self.slots = slots or TransferSlots()
        self.panel = None

    def transfer_progress(self, job):
        return Progress(self.queue, job, callback=lambda count, rate: self.slots.progress(
            self.config['instance'], count, rate))

    def wake(self):
        self.upload_wake.set()
        self.download_wake.set()

    def register_job(self, job):
        if (job.get('mode') == 'drive') != (self.config.get('archive_mode') == 'drive'):
            raise TransferError('ARCHIVE_MODE', 'The queue job belongs to a different archive mode.')
        # No await between checking the peer queues and registering the path.
        if any(queue.has_archive(job['archive_key']) for queue in self.peers):
            raise TransferError('ARCHIVE_CONFLICT', 'A different instance owns this archive path.')
        self.queue.add(job, 'queued')

    def timing(self, job, name, finished=False, transferred=True):
        key = "timing:" + job["id"]
        values = self.queue.state(key) or {}
        stage = values.setdefault(name, {"started_at": time.time()})
        if finished:
            stage["finished_at"] = time.time()
            elapsed = stage["finished_at"] - stage["started_at"]
            stage["mean_bytes_per_second"] = job["size"] / elapsed if transferred and elapsed > 0 else None
        self.queue.put_state(key, values)

    async def check_source(self, job):
        await asyncio.to_thread(run_cloud, self.config, "check-source", job["id"])

    async def send_receipts(self, process):
        sent = set()
        while True:
            self.receipt_wake.clear()
            for row in self.queue.rows():
                if row["stage"] != "committed" or row["id"] in sent or row["error"]:
                    continue
                job = json.loads(row["job"])
                try:
                    if job.get("mode") == "drive":
                        if self.queue.state("verified:" + job["id"]) != {key: job[key] for key in ("size", "sha256")}:
                            raise TransferError("READBACK_REQUIRED", "Netdisk copy has not been verified.")
                    else:
                        path, identity = receipt_identity(self.config, job)
                    if job.get("mode") != "drive" and identity != self.queue.state("verified:" + job["id"]):
                        if not await asyncio.to_thread(verified, path, job):
                            raise TransferError("LOCAL_ARCHIVE_CONFLICT", "The archive changed after it was verified.")
                        self.queue.put_state("verified:" + job["id"], identity)
                except TransferError as error:
                    self.queue.block(job["id"], error)
                    continue
                except OSError:
                    self.queue.block(job["id"], TransferError("VOLUME_UNAVAILABLE", "The archive volume is unavailable."))
                    continue
                receipt = {"type": "receipt", **{key: job[key] for key in ("id", "sha256", "size")}}
                process.stdin.write((json.dumps(receipt) + "\n").encode("utf-8"))
                await process.stdin.drain()
                sent.add(job["id"])
            await self.receipt_wake.wait()

    async def receive(self, process):
        raw = await asyncio.wait_for(process.stdout.readline(), timeout=35)
        if not raw:
            raise command_error((await process.stderr.read()).decode("utf-8", "replace"))
        if json.loads(raw) != {"type": "hello", "protocol": 1, "instance": self.config["instance"]}:
            raise TransferError("CLOUD_PROTOCOL", "The SSH endpoint did not identify the configured queue.")
        self.link_ready.set()
        self.queue.put_state("ssh", {"state": "connected", "updated": time.time()})
        self.queue.retry(codes=["SSH_UNAVAILABLE", "SSH_AUTH_REQUIRED"])
        self.wake()
        self.receipt_wake.set()
        sender = asyncio.create_task(self.send_receipts(process))
        try:
            while raw := await process.stdout.readline():
                message = json.loads(raw)
                if message.get("type") == "job":
                    job = checked_job(message["job"], self.config["instance"])
                    try:
                        self.register_job(job)
                    except TransferError as error:
                        if error.code not in {"ARCHIVE_CONFLICT", "ARCHIVE_MODE"}:
                            raise
                        self.queue.put_state("conflict", {"id": job["id"], "error": error.code})
                    self.wake()
                elif message.get("type") == "ack":
                    row = self.queue.one(message["id"])
                    if row["stage"] == "committed":
                        self.queue.update(message["id"], stage="done", cleanup=message["cleanup"])
                else:
                    raise TransferError("CLOUD_PROTOCOL", "Unexpected message from the queue bridge.")
            raise command_error((await process.stderr.read()).decode("utf-8", "replace"))
        finally:
            sender.cancel()
            with contextlib.suppress(asyncio.CancelledError, OSError):
                await sender

    async def ssh_link(self):
        delay = 1
        while True:
            process = None
            try:
                process = await asyncio.create_subprocess_exec(
                    *ssh_command(self.config, "bridge"), stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    creationflags=subprocess.CREATE_NO_WINDOW,
                )
                await self.receive(process)
            except (OSError, TimeoutError, TransferError, ValueError, KeyError) as error:
                if self.link_ready.is_set():
                    delay = 1
                code = error.code if isinstance(error, TransferError) else "SSH_UNAVAILABLE"
                self.queue.put_state("ssh", {"state": "disconnected", "error": code, "updated": time.time()})
            finally:
                self.link_ready.clear()
                if process is not None:
                    process.stdin.close()
                    if process.returncode is None:
                        with contextlib.suppress(ProcessLookupError):
                            process.terminate()
                    await process.wait()
            await asyncio.sleep(delay)
            delay = min(60, delay * 2)

    async def get_panel(self):
        if self.panel and self.panel.page.is_closed():
            await self.panel.__aexit__()
            self.panel = None
        if not self.panel:
            self.panel = await AutoPanel(self.config, self.state).__aenter__()
        return self.panel

    async def upload(self, desktop, job, stage):
        if not self.link_ready.is_set():
            raise TransferError("SSH_UNAVAILABLE", "Waiting for the AutoDL control connection.")
        if desktop is not None and not await desktop.ready():
            raise TransferError("DESKTOP_UNAVAILABLE", "Waiting for the Windows interactive desktop.")
        job_id = job["id"]
        self.timing(job, "upload")
        async def ensure_destination(missing_index, verified_folder):
            if desktop is None:
                raise TransferError("PANEL_FOLDER_MISSING", "Pre-create the configured netdisk batch directory.")
            async with self.client_lock:
                await desktop.ensure_destination(self.config["drive_root"], job["relative"],
                                                 missing_index, verified_folder)

        async with self.panel_lock:
            for attempt in range(2):
                panel = await self.get_panel()
                from playwright.async_api import Error as BrowserError

                try:
                    uncertain = self.queue.one(job_id)["stage"] == "upload_intent"
                    transferred = await panel.upload(job, uncertain, self.transfer_progress(job),
                                                     lambda: self.queue.transition(job_id, "upload_intent"),
                                                     lambda: self.check_source(job), ensure_destination)
                    self.queue.put_state("drive_folder:" + job_id, panel.current_drive_folder())
                    break
                except BrowserError:
                    self.panel = None
                    with contextlib.suppress(BrowserError):
                        await panel.__aexit__()
                    if attempt:
                        raise TransferError("PANEL_VIEW_UNAVAILABLE",
                                            "AutoPanel did not respond after reopening its saved session.") from None
        self.timing(job, "upload", finished=True, transferred=transferred)
        self.queue.transition(job_id, "drive_ready")
        self.download_wake.set()

    async def verify_drive(self, desktop, job, stage):
        job_id = job["id"]
        if not self.link_ready.is_set():
            raise TransferError("SSH_UNAVAILABLE", "Waiting for the source verification connection.")
        source = await asyncio.to_thread(run_cloud, self.config, "readback-dir", job_id)
        verification = None
        if source["present"] or source["verified"]:
            try:
                verification = await asyncio.to_thread(run_cloud, self.config, "verify-readback", job_id)
            except TransferError as exc:
                if exc.code != "READBACK_INCOMPLETE" or stage != "readback_intent":
                    raise
        if verification is None:
            async with self.panel_lock:
                panel = await self.get_panel()
                await panel.readback(job, source["directory"], self.queue.state("drive_folder:" + job_id),
                                     stage == "readback_intent",
                                     lambda: self.queue.transition(job_id, "readback_intent"),
                                     self.transfer_progress(job))
            verification = await asyncio.to_thread(run_cloud, self.config, "verify-readback", job_id)
        if verification != {key: job[key] for key in ("size", "sha256")}:
            raise TransferError("READBACK_HASH_MISMATCH", "Source readback evidence differs from the submitted package.")
        self.queue.put_state("verified:" + job_id, verification)
        self.queue.update(job_id, stage="committed", archived=time.time(), bytes=job["size"],
                          rate=None, detail=None, error=None)
        self.receipt_wake.set()

    async def download(self, desktop, job, stage):
        job_id = job["id"]
        final, staged = job_paths(self.config, job)
        self.timing(job, "download")
        ready = stage == "download_intent" and staging_ready(staged, job["size"])
        if not final.exists() and stage != "downloaded" and not ready:
            if desktop is not None and not await desktop.ready():
                raise TransferError("DESKTOP_UNAVAILABLE", "Waiting for the Windows interactive desktop.")
            async with self.client_lock:
                anchors = []
                for row in reversed(self.queue.rows()):
                    if row["stage"] != "done" or row["id"] == job_id:
                        continue
                    previous = json.loads(row["job"])
                    if previous["relative"] == job["relative"]:
                        anchors.append(previous["name"])
                    if len(anchors) == 5:
                        break
                await desktop.download(
                    job, self.config["drive_root"], staged, stage == "download_intent",
                    Progress(self.queue, job), lambda: self.queue.transition(job_id, "download_intent"),
                    self.config.get("inactivity_seconds", 1800),
                    self.queue.state("drive_folder:" + job_id), anchors,
                )
            self.queue.transition(job_id, "downloaded")
            self.timing(job, "download", finished=True)
        elif stage != "downloaded":
            self.timing(job, "download", finished=True, transferred=ready)
        progress = Progress(self.queue, job)
        identity = await asyncio.to_thread(finalize, final, staged, job, lambda n: progress(n, detail="SHA-256"))
        self.queue.put_state("verified:" + job_id, identity)
        self.queue.update(job_id, stage="committed", archived=time.time(), bytes=job["size"],
                          rate=None, detail=None, error=None)
        self.receipt_wake.set()

    async def lane(self, desktop, wake, stages, operation, fallback):
        wake.set()
        while True:
            await wake.wait()
            wake.clear()
            for row in self.queue.rows():
                if row["stage"] not in stages or row["error"]:
                    continue
                try:
                    if self.config.get("archive_mode") == "drive":
                        async with self.slots.acquire(self.config["instance"], operation == self.verify_drive):
                            await operation(desktop, json.loads(row["job"]), row["stage"])
                    else:
                        await operation(desktop, json.loads(row["job"]), row["stage"])
                except TransferError as error:
                    if error.code == "READBACK_HASH_MISMATCH":
                        self.queue.transition(row["id"], "drive_ready")
                    self.queue.block(row["id"], error)
                    if error.code == "SSH_UNAVAILABLE" and self.link_ready.is_set():
                        # The independent source check can fail while the bridge is still running.
                        self.receipt_wake.set()
                except OSError:
                    error = TransferError("VOLUME_UNAVAILABLE", "The local staging or archive path became unavailable.")
                    self.queue.block(row["id"], error)
                except Exception as error:
                    self.queue.block(row["id"], TransferError(fallback, "UI operation failed (" +
                                                              type(error).__name__ + ")."))

    async def authenticate(self, desktop, request):
        try:
            if desktop is not None and not await desktop.ready():
                raise TransferError("DESKTOP_UNAVAILABLE", "Unlock Windows and run auth again.")
            if request["target"] in {"all", "panel", "console"}:
                async with self.panel_lock:
                    panel = await self.get_panel()
                    if request["target"] == "console":
                        await panel.discover_panel(interactive=True)
                        panel.console_checked = True
                    else:
                        await panel.sign_in(request["renew"], request.get("password_file") or
                                            self.config.get("panel_password_file"))
                self.queue.retry(codes=["PANEL_AUTH_REQUIRED", "PANEL_ACCOUNT_MISSING", "QUARK_AUTH_REQUIRED"])
            if request["target"] in {"all", "client"}:
                if desktop is None:
                    raise TransferError("INVALID_AUTH_TARGET", "Netdisk mode uses only the AutoPanel browser.")
                async with self.client_lock:
                    await desktop.open_client()
                    clock = asyncio.get_running_loop().time
                    deadline = clock() + 300
                    while True:
                        desktop.changed.clear()
                        try:
                            await desktop.require_login()
                            break
                        except TransferError as error:
                            if error.code != "CLIENT_AUTH_REQUIRED":
                                raise
                        try:
                            await asyncio.wait_for(desktop.changed.wait(), max(0, deadline - clock()))
                        except TimeoutError:
                            raise TransferError("CLIENT_AUTH_REQUIRED", "Sign in to the Quark Windows client.") from None
                self.queue.retry(codes=["CLIENT_AUTH_REQUIRED", "CLIENT_WINDOW_MISSING"])
            self.queue.put_state("auth_result", {"state": "authenticated", "updated": time.time()})
        except TransferError as error:
            self.queue.put_state("auth_result", {"error": error.code, "detail": str(error), "updated": time.time()})
            raise
        except Exception:
            error = TransferError("AUTH_UI_UNAVAILABLE", "Could not complete authorization in the current UI.")
            self.queue.put_state("auth_result", {"error": error.code, "detail": str(error), "updated": time.time()})
            raise error from None
        finally:
            self.wake()

    async def signals(self, desktop):
        await desktop.call("watch", state=True, path=str(self.state))
        signal = "control"
        while True:
            if signal == "stopped":
                raise TransferError("CLIENT_HELPER_STOPPED", "The UI Automation process stopped.")
            if signal in {"session", "volume"}:
                self.queue.retry(codes=["VOLUME_UNAVAILABLE", "ARCHIVE_UNAVAILABLE", "DESKTOP_UNAVAILABLE",
                                        "CLIENT_WINDOW_MISSING"])
                self.receipt_wake.set()
            if signal == "client-window":
                self.queue.retry(codes=["CLIENT_WINDOW_MISSING"])
            if signal == "control":
                request = self.queue.take_state("auth_request")
                if request:
                    with contextlib.suppress(TransferError):
                        await self.authenticate(desktop, request)
                self.receipt_wake.set()
            self.wake()
            signal = await desktop.signals.get()

    async def drive_signals(self):
        with changed_in(self.state) as change:
            while True:
                request = self.queue.take_state("auth_request")
                if request:
                    with contextlib.suppress(TransferError):
                        await self.authenticate(None, request)
                control = self.queue.state("panel_request")
                previous = self.queue.state("panel_result")
                if control and (not previous or previous["id"] != control["id"]):
                    try:
                        if control["action"] == "check":
                            async with self.panel_lock:
                                panel = await self.get_panel()
                                await panel.destination({"relative": control["batch"], "name": ""})
                                result = {"drive_folder": panel.current_drive_folder()}
                        else:
                            panel = self.panel
                            if panel is None:
                                async with self.panel_lock:
                                    panel = await self.get_panel()
                            result = await panel.power("cpu" if control["action"] == "cpu" else "off")
                    except TransferError as error:
                        result = {"error": error.code, "detail": str(error)}
                    except Exception as error:
                        result = {"error": "PANEL_UI_UNAVAILABLE", "detail": type(error).__name__}
                    self.queue.put_state("panel_result", {"id": control["id"], **result})
                self.receipt_wake.set()
                self.wake()
                while not await asyncio.to_thread(change, 20):
                    pass

    async def run(self):
        self.queue.retry(codes=["VOLUME_UNAVAILABLE", "DESKTOP_UNAVAILABLE", "CLIENT_WINDOW_MISSING"])
        try:
            if self.config.get("archive_mode") == "drive":
                async with asyncio.TaskGroup() as group:
                    group.create_task(self.ssh_link())
                    group.create_task(self.drive_signals())
                    group.create_task(self.lane(None, self.upload_wake, {"queued", "upload_intent"},
                                                self.upload, "PANEL_UI_UNAVAILABLE"))
                    group.create_task(self.lane(None, self.download_wake, {"drive_ready", "readback_intent"},
                                                self.verify_drive, "PANEL_READBACK_UNAVAILABLE"))
                return
            async with Desktop(self.config) as desktop, asyncio.TaskGroup() as group:
                group.create_task(self.ssh_link())
                group.create_task(self.signals(desktop))
                group.create_task(self.lane(desktop, self.upload_wake, {"queued", "upload_intent"},
                                            self.upload, "PANEL_UI_UNAVAILABLE"))
                group.create_task(self.lane(desktop, self.download_wake, {"drive_ready", "download_intent", "downloaded"},
                                            self.download, "CLIENT_UI_UNAVAILABLE"))
        finally:
            if self.panel:
                await self.panel.__aexit__()


async def run_coordinator(instances):
    client_lock = asyncio.Lock()
    slots = TransferSlots()

    async def run_instance(config, state, queue):
        peers = tuple(other for _, _, other in instances if other is not queue)
        while True:
            worker = Worker(config, state, queue, client_lock=client_lock, peers=peers, slots=slots)
            try:
                await worker.run()
                return
            except Exception as error:
                queue.put_state('worker', {'state': 'restarting', 'error': type(error).__name__})
                await asyncio.sleep(5)

    async with asyncio.TaskGroup() as group:
        for config, state, queue in instances:
            group.create_task(run_instance(config, state, queue))
