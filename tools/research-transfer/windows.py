"""Windows input desktop, Quark UI Automation and archive finalization."""

import asyncio
import contextlib
import ctypes
import os
import re
import shutil
import subprocess
from pathlib import Path
from urllib.parse import unquote, urlsplit

from browser import transfer_progress
from transfer_core import TransferError, archive_path, components, fingerprint, hash_file

DEFAULTS = {
    "window": r"^(?:(?:.+\s[-–—]\s)?夸克网盘|Quark Cloud Drive(?:\s[-–—]\s.+)?)$",
    "processes": ["quark_cloud_drive", "QuarkCloudDrive", "QuarkCloudDrivePC"],
    "legacy": True,
    "launch_uri": "qkclouddrive://",
    "files": {"regex": "^(全部文件|我的文件|文件|首页)$"},
    "legacy_all_files": {"name": "全部", "type": ["Text"]},
    "recent": {"name": "最近", "type": ["Text"]},
    "new_folder": {"regex": "^(新建文件夹|创建文件夹)$", "type": ["Button", "MenuItem"]},
    "folder_dialog": {"regex": "^(新建文件夹|创建文件夹)$", "type": ["Window", "Pane", "Group"]},
    "folder_name": {"type": ["Edit"]},
    "create_folder": {"regex": "^(确定|确认|创建)$", "type": ["Button"]},
    "transfer": {"regex": "^(传输|传输列表)$"},
    "active": {"regex": "^(下载中|下载)$"},
    "finished": {"regex": "^(已完成|下载完成)$"},
    "empty": {"regex": "(暂无任务|暂无下载|暂无传输|无下载任务|没有下载任务|暂无记录)"},
    "login": {"regex": "(扫码登录|立即登录|请登录)"},
    "download": {"name": "下载", "type": ["Button", "MenuItem"]},
    "save_dialog": {"regex": "^(下载|下载文件|保存到|选择下载路径|下载设置)$", "type": ["Window", "Pane", "Group"]},
    "save_path": {"type": ["Edit"]},
    "save": {"regex": "^(立即下载|确定|确认|下载)$", "type": ["Button"]},
    "folder_picker_path": {"id": "1152", "type": ["Edit"]},
    "folder_picker_confirm": {"id": "1", "name": "选择文件夹", "type": ["Button"]},
    "task_type": ["ListItem", "DataItem", "Group"],
    "resume": {"regex": "^(继续|继续下载|重试)$", "type": ["Button", "MenuItem"]},
}
PAUSED = re.compile("已暂停|等待继续|下载失败|出错")


class Desktop:
    def __init__(self, config):
        self.settings = DEFAULTS | config.get("client_ui", {})
        self.changed = asyncio.Event()
        self.signals = asyncio.Queue()
        self.answers = asyncio.Queue()
        self.lock = asyncio.Lock()

    async def __aenter__(self):
        self.process = await asyncio.create_subprocess_exec(
            "powershell.exe", "-Mta", "-NoLogo", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass",
            "-File", str(Path(__file__).with_name("desktop.ps1")),
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        self.reader = asyncio.create_task(self.read())
        return self

    async def __aexit__(self, *_):
        self.process.stdin.close()
        if self.process.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                self.process.terminate()
        await self.process.wait()
        await self.reader

    async def read(self):
        import json
        try:
            while line := await self.process.stdout.readline():
                data = json.loads(line.decode("utf-8-sig"))
                if "event" not in data:
                    self.answers.put_nowait(data)
                    continue
                self.changed.set()
                if data["event"] in {"session", "volume", "control", "client-window"}:
                    self.signals.put_nowait(data["event"])
        finally:
            self.answers.put_nowait({"error": "CLIENT_HELPER_STOPPED"})
            self.changed.set()
            self.signals.put_nowait("stopped")

    async def call(self, op, selector=None, parents=(), **params):
        import json
        request = dict(op=op, selector=selector, parents=parents, window=self.settings["window"],
                       processes=self.settings["processes"], legacy=self.settings.get("legacy", False))
        if params.pop("folder_picker", False):
            ids = [str(self.settings[key].get("id", "")) for key in ("folder_picker_path", "folder_picker_confirm")]
            if all(value.isascii() and value.isdecimal() for value in ids):
                request["folder_picker"] = [int(value) for value in ids]
        request.update(params)
        async with self.lock:
            if self.reader.done():
                raise TransferError("CLIENT_HELPER_STOPPED", "Windows UI Automation helper stopped.")
            try:
                self.process.stdin.write((json.dumps(request) + "\n").encode("utf-8"))
                await self.process.stdin.drain()
                answer = await asyncio.wait_for(self.answers.get(), timeout=30)
            except (TimeoutError, OSError, ConnectionError):
                if self.process.returncode is None:
                    with contextlib.suppress(ProcessLookupError):
                        self.process.terminate()
                raise TransferError("CLIENT_HELPER_STOPPED", "Windows UI Automation helper became unavailable.") from None
            if "error" in answer:
                code = answer["error"]
                raise TransferError(code, "Quark desktop UI: " + code.lower().replace("_", " ") + ".")
            return answer.get("result")

    async def controls(self, selector, parents=()):
        result = await self.call("find", selector, parents)
        return result if isinstance(result, list) else [result] if result else []

    async def ready(self):
        return await self.call("desktop")

    async def open_client(self, waiting=12):
        try:
            return await self.call("window")
        except TransferError as error:
            if error.code != "CLIENT_WINDOW_MISSING":
                raise
        if self.settings.get("launch_command"):
            subprocess.Popen(self.settings["launch_command"], creationflags=subprocess.CREATE_NO_WINDOW)
        else:
            executable = registered_client()
            if executable:
                subprocess.Popen([executable, "--force-renderer-accessibility=complete"],
                                 creationflags=subprocess.CREATE_NO_WINDOW)
            else:
                os.startfile(self.settings["launch_uri"])
        deadline = asyncio.get_running_loop().time() + waiting
        while True:
            self.changed.clear()
            try:
                return await self.call("window")
            except TransferError as error:
                if error.code != "CLIENT_WINDOW_MISSING":
                    raise
            try:
                await asyncio.wait_for(self.changed.wait(), max(0, deadline - asyncio.get_running_loop().time()))
            except TimeoutError:
                raise TransferError("CLIENT_WINDOW_MISSING", "Open the Quark drive client in this Windows session.") from None

    async def require_login(self):
        if await self.controls(self.settings["login"]):
            raise TransferError("CLIENT_AUTH_REQUIRED", "Sign in to the Quark Windows client.")

    async def invoke(self, label, parents=()):
        selector = self.settings[label] if isinstance(label, str) else label
        return await self.wait_action("invoke", selector, parents, label=label)

    async def wait_action(self, op, selector, parents=(), label=None, **params):
        deadline = asyncio.get_running_loop().time() + 22
        while True:
            self.changed.clear()
            try:
                return await self.call(op, selector, parents, **params)
            except TransferError as error:
                if error.code == "CLIENT_CONTROL_AMBIGUOUS":
                    name = label if isinstance(label, str) else selector.get("name", "archive item")
                    raise TransferError(error.code, "Several Quark controls match " + name + ".") from None
                if error.code not in {"CLIENT_CONTROL_MISSING", "CLIENT_CONTAINER_UNAVAILABLE", "CLIENT_CONTROL_OBSCURED"}:
                    raise
                missing = error
            try:
                await asyncio.wait_for(self.changed.wait(), max(0, deadline - asyncio.get_running_loop().time()))
            except TimeoutError:
                try:
                    return await self.call(op, selector, parents, **params)
                except TransferError:
                    name = label if isinstance(label, str) else "archive item"
                    raise TransferError(missing.code, "Quark control unavailable: " + name) from None

    def task_query(self, job):
        if self.settings.get("legacy"):
            return {"name": job["name"], "compact": True, "type": ["Text", "Cell"], "progress": True}
        escaped = re.escape(job["name"])
        return {"regex": r"(?:^|[\r\n])" + escaped + r"(?:$|[\r\n])", "type": self.settings["task_type"]}

    async def task(self, job):
        query = self.task_query(job)
        matches = await self.controls(query)
        if self.settings.get("legacy"):
            cells = [item for item in matches if item["type"] == "Cell"]
            if cells:
                matches = cells
        if len(matches) > 1:
            raise TransferError("CLIENT_TASK_AMBIGUOUS", "Several Quark download tasks match the archive.")
        return matches[0] if matches else None

    async def active_view(self):
        if self.settings.get("legacy"):
            active_tab = {"name": "正在下载", "type": ["Text"]}
            if not await self.controls(active_tab):
                await self.invoke("transfer")
            try:
                await self.invoke(active_tab)
            except TransferError as error:
                if error.code != "CLIENT_CONTROL_MISSING":
                    raise
                await self.invoke({"name": "下载", "type": ["Text"]})
                await self.invoke(active_tab)
        else:
            await self.invoke("transfer")
            await self.invoke("active")

    async def finished_view(self):
        if self.settings.get("legacy"):
            await self.invoke({"name": "已完成", "type": ["Text"]})
        else:
            await self.invoke("finished")

    async def open_file_menu(self, job, drive_folder, anchors, drive_root):
        file_cell = self.file_cell(job)
        at_destination = await self.in_drive_folder(drive_folder)
        if drive_folder and not at_destination:
            try:
                await self.invoke("files")
                await self.ensure_legacy_destination(components(drive_root) + components(job["relative"]),
                                                     verified_folder=drive_folder)
            except TransferError as error:
                if error.code not in {"CLIENT_CONTROL_MISSING", "CLIENT_CONTROL_AMBIGUOUS",
                                      "CLIENT_FOLDER_UNAVAILABLE", "CLIENT_UI_ERROR"}:
                    raise
            else:
                at_destination = await self.in_drive_folder(drive_folder)
                if not at_destination:
                    raise TransferError("DRIVE_PATH_CONFLICT", "Quark directory identity differs from AutoPanel.")
        if at_destination:
            if not await self.controls(file_cell):
                await self.call("refresh")
            try:
                await self.wait_action("right", file_cell, label="archive file in its drive folder")
                return
            except TransferError as error:
                if error.code not in {"CLIENT_CONTROL_MISSING", "CLIENT_CONTROL_AMBIGUOUS"}:
                    raise
            names = components(drive_root) + components(job["relative"])
            if names:
                try:
                    await self.act_on_legacy_scoped_item("right", job["name"], names[-1],
                                                         "archive file in its drive folder")
                except TransferError as error:
                    if error.code not in {"CLIENT_CONTROL_MISSING", "CLIENT_CONTROL_AMBIGUOUS",
                                          "CLIENT_FOLDER_UNAVAILABLE", "CLIENT_UI_ERROR"}:
                        raise
                else:
                    return

        try:
            await self.open_recent_file_menu(job, file_cell, drive_folder, anchors)
        except TransferError as error:
            if error.code not in {"CLIENT_CONTROL_MISSING", "CLIENT_CONTROL_AMBIGUOUS", "CLIENT_UI_ERROR"}:
                raise
            await self.search_name(job["name"])
            await self.wait_action("right", file_cell, label="archive search result")

    async def search_name(self, name):
        await self.call("search")
        await self.call("type", value=name)
        await self.call("enter")

    async def open_recent_file_menu(self, job, file_cell, drive_folder, anchors):
        await self.invoke({"name": "首页", "type": ["Text"]})
        await self.invoke("recent")
        if await self.controls(file_cell):
            await self.wait_action("right", file_cell, label="recent archive")
            return
        grouped = {"regex": r"(?:^|、)" + re.escape(job["name"]) + r"(?:、|\s+等\s+\d+\s+个文件$)",
                   "type": ["Cell"]}
        for anchor in (grouped, *(self.file_cell({"name": name}) for name in anchors)):
            if len(await self.controls(anchor)) != 1:
                continue
            await self.wait_action("right", anchor, label="archive folder anchor")
            location = {"name": "打开文件位置", "type": ["MenuItem"]}
            if not await self.controls(location):
                await self.call("escape")
                continue
            await self.invoke(location)
            if await self.wait_drive_folder(drive_folder):
                await self.wait_action("right", file_cell, label="archive file in its drive folder")
                return
            await self.invoke({"name": "首页", "type": ["Text"]})
            await self.invoke("recent")
        await self.wait_action("right", file_cell, label="recent archive")

    async def in_drive_folder(self, drive_folder):
        if not drive_folder or drive_folder == "/":
            return False
        expected = [segment.split("-", 1)[0] for segment in drive_folder.strip("/").split("/")]
        for document in await self.controls({"type": ["Document"]}):
            location = urlsplit(document["status"])
            name = unquote(location.fragment).split("?", 1)[0]
            if location.scheme == "uccd" and location.hostname == "cloud.quark" and name.startswith("/list/all/"):
                current = [segment.split("-", 1)[0] for segment in name[len("/list/all/"):].split("/")]
                if current == expected:
                    return True
        return False

    async def wait_drive_folder(self, drive_folder):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 5
        while True:
            self.changed.clear()
            if await self.in_drive_folder(drive_folder):
                return True
            remaining = deadline - loop.time()
            if remaining <= 0:
                return False
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.changed.wait(), remaining)

    async def begin_download(self, job, drive_root, directory, remember, drive_folder=None, anchors=()):
        if self.settings.get("legacy"):
            preview = {"name": "在线云解压"}
            if await self.controls(preview):
                await self.call("escape")
                if await self.controls(preview):
                    raise TransferError("CLIENT_MODAL_OPEN", "Close the file preview before submitting another download.")
            await self.open_file_menu(job, drive_folder, anchors, drive_root)
            menu = {"name": "下载", "type": ["MenuItem"]}
            await self.wait_control(menu)
            remember()
            await self.call("invoke", menu)
            await self.choose_folder(directory)
            return
        await self.invoke("files")
        for folder in (*components(drive_root), *components(job["relative"])):
            await self.invoke({"name": folder})
        await self.invoke({"name": job["name"]})
        remember()
        await self.invoke("download")
        dialog = (self.settings["save_dialog"],)
        await self.call("fill", self.settings["save_path"], dialog, value=str(directory))
        await self.invoke("save", dialog)
        await self.active_view()

    async def choose_folder(self, directory):
        await self.wait_action("fill", self.settings["folder_picker_path"], value=str(directory),
                               legacy=False, folder_picker=True)
        await self.wait_action("invoke", self.settings["folder_picker_confirm"], legacy=False, folder_picker=True)

    def file_cell(self, job):
        return {"name": job["name"], "type": ["Cell", "ListItem"], "compact": True, "fileBadge": True}

    async def wait_control(self, selector):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 12
        while True:
            self.changed.clear()
            if len(await self.controls(selector)) == 1:
                return
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise TransferError("CLIENT_CONTROL_MISSING", "The selected file's download menu did not open.")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.changed.wait(), remaining)

    async def ensure_destination(self, drive_root, relative, missing_index, verified_folder):
        await self.open_client()
        await self.require_login()
        await self.invoke("files")
        names = components(drive_root) + components(relative)
        if self.settings.get("legacy"):
            await self.ensure_legacy_destination(names, missing_index=missing_index,
                                                 verified_folder=verified_folder)
            return
        for index, name in enumerate(names):
            selector = {"name": name}
            matches = await self.controls(selector)
            if not matches and index >= missing_index:
                await self.invoke("new_folder")
                dialog = (self.settings["folder_dialog"],)
                await self.call("fill", self.settings["folder_name"], dialog, value=name)
                await self.invoke("create_folder", dialog)
            await self.invoke(selector)

    async def wait_legacy_directory(self, expected, expected_ids=()):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 8
        document = {"type": ["Document"]}
        selected_all = False
        while True:
            self.changed.clear()
            for row in await self.controls(document):
                url = urlsplit(row["status"])
                path = unquote(url.fragment.partition("?")[0]).rstrip("/")
                if url.scheme != "uccd" or url.hostname != "cloud.quark":
                    continue
                prefix = "/list/all"
                if path == prefix and not expected:
                    return
                if (not expected and not selected_all and
                        (path in {"/list/recent", "/list/search"} or path.startswith(prefix + "/"))):
                    try:
                        await self.call("invoke", self.settings["legacy_all_files"], (document,))
                    except TransferError as error:
                        if error.code != "CLIENT_CONTROL_MISSING":
                            raise
                    else:
                        selected_all = True
                        self.changed.set()
                if path.startswith(prefix + "/"):
                    segments = path[len(prefix) + 1:].split("/")
                    if all("-" in segment for segment in segments) and tuple(
                            segment.split("-", 1)[1].replace("*101", "-") for segment in segments) == expected:
                        actual_ids = tuple(segment.split("-", 1)[0] for segment in segments)
                        if expected_ids and actual_ids != expected_ids:
                            raise TransferError("DRIVE_PATH_CONFLICT", "Quark directory identity differs from AutoPanel.")
                        return
            remaining = deadline - loop.time()
            if remaining <= 0:
                location = expected[-1] if expected else "root"
                raise TransferError("CLIENT_FOLDER_UNAVAILABLE", "Quark did not open the expected archive directory: " + location)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.changed.wait(), remaining)

    async def legacy_folder_visible(self, cell, document, *, expected):
        if await self.controls(cell):
            return True
        await self.call("scroll-files", document)
        if await self.controls(cell):
            return True
        if expected:
            for _ in range(12):
                await self.call("scroll-files-back", document)
                if await self.controls(cell):
                    return True
        return False

    async def search_verified_ancestor(self, names, verified_ids, index):
        for depth in range(max(index + 1, len(verified_ids)), index, -1):
            name = names[depth - 1]
            await self.search_name(name)
            try:
                location = names[depth - 2] if depth > 1 else None
                await self.open_legacy_search_folder(name, location)
                await self.wait_legacy_directory(names[:depth], expected_ids=verified_ids[:depth])
            except TransferError as error:
                if depth == index + 1 or error.code not in {"CLIENT_CONTROL_AMBIGUOUS", "CLIENT_CONTROL_MISSING",
                                                            "CLIENT_CONTROL_OBSCURED", "CLIENT_FOLDER_UNAVAILABLE"}:
                    raise
            else:
                return depth

    async def open_legacy_search_folder(self, name, location):
        cell = self.file_cell({"name": name})
        label = "archive directory " + name
        try:
            await self.wait_action("open", cell, label=label)
        except TransferError as error:
            if not location or error.code != "CLIENT_CONTROL_AMBIGUOUS":
                raise
            scoped = cell | {"location": location}
            await self.legacy_folder_visible(scoped, {"type": ["Document"]}, expected=True)
            await self.wait_action("open", scoped, label=label)

    async def act_on_legacy_scoped_item(self, action, name, parent, label):
        await self.search_name(name)
        scope = {"name": f"「 {parent} 」", "type": ["MenuItem"]}
        try:
            await self.invoke(scope)
        except TransferError as error:
            if error.code != "CLIENT_UI_ERROR":
                raise
            await self.wait_action("click", scope, label="verified Quark search scope")
        cell = self.file_cell({"name": name})
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 15
        while True:
            self.changed.clear()
            if len(await self.controls(cell)) == 1:
                break
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise TransferError("CLIENT_FOLDER_UNAVAILABLE", "Quark scope did not uniquely show " + name)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.changed.wait(), remaining)
        await self.wait_action(action, cell, label=label)

    async def ensure_legacy_destination(self, names, *, missing_index=None, verified_folder=None):
        verified_ids = tuple(part.split("-", 1)[0] for part in (verified_folder or "").split("/") if part)
        if verified_folder and len(verified_ids) != (len(names) if missing_index is None else missing_index):
            raise TransferError("DRIVE_PATH_CONFLICT", "AutoPanel did not verify the expected archive directory depth.")
        await self.wait_legacy_directory(())
        document = {"type": ["Document"]}
        index = 0
        while index < len(names):
            name = names[index]
            cell = self.file_cell({"name": name})
            expected = missing_index is None or index < missing_index
            if expected and verified_ids:
                visible = bool(await self.controls(cell))
            else:
                visible = await self.legacy_folder_visible(cell, document, expected=expected)
            if not visible and not expected:
                await self.invoke("new_folder")
                await self.wait_action("name-new-folder", {"type": ["Edit"]}, value=name)
                if index == len(names) - 1:
                    # AutoPanel verifies the final directory before upload.
                    return
            try:
                if expected and not visible and not index:
                    await self.search_name(name)
                    await self.open_legacy_search_folder(name, None)
                elif expected and not visible:
                    await self.act_on_legacy_scoped_item("open", name, names[index - 1], "archive directory " + name)
                else:
                    await self.wait_action("open", cell, label="archive directory " + name)
                if index < len(verified_ids):
                    await self.wait_legacy_directory(names[:index + 1], expected_ids=verified_ids[:index + 1])
                else:
                    await self.wait_legacy_directory(names[:index + 1])
            except TransferError as error:
                if not expected or error.code not in {"CLIENT_CONTROL_MISSING", "CLIENT_CONTROL_OBSCURED",
                                                       "CLIENT_CONTROL_AMBIGUOUS", "CLIENT_FOLDER_UNAVAILABLE"}:
                    raise
                fallback = index
                if index == 0 and not visible:
                    if len(verified_ids) < 2:
                        raise
                    fallback = 1
                index = await self.search_verified_ancestor(names, verified_ids, fallback)
                continue
            index += 1

    async def recover_download(self, job, staged):
        if staging_ready(staged, job["size"]):
            return "finished"
        if self.settings.get("legacy") and await self.call("find", self.settings["folder_picker_path"],
                                                           legacy=False, folder_picker=True):
            shown = await self.controls({"name": job["name"], "type": ["Text"]})
            if len(shown) != 1:
                raise TransferError("CLIENT_DOWNLOAD_UNKNOWN", "The open folder picker could not be matched to the pending file.")
            await self.choose_folder(staged.parent)
            return "submitted"
        await self.active_view()
        try:
            active = await self.task(job)
        except TransferError as error:
            if error.code == "CLIENT_TASK_AMBIGUOUS" and any(staged.parent.iterdir()):
                return "active"
            raise
        if active:
            if PAUSED.search(active["name"] + " " + active["status"]):
                if self.settings.get("legacy"):
                    await self.call("right", self.task_query(job))
                    await self.invoke(self.settings["resume"])
                else:
                    await self.invoke("resume", (self.task_query(job),))
            return "active"
        empty = bool(await self.controls(self.settings["empty"]))
        if self.settings.get("legacy"):
            empty = empty or bool(await self.controls({"name": "正在下载 0", "type": ["TabItem"]}))
        await self.finished_view()
        complete = await self.task(job)
        if complete:
            if staged.is_file():
                return "finished"
            raise TransferError("CLIENT_DOWNLOAD_UNKNOWN", "Quark shows a completed task without its expected staging file.")
        if empty and not any(staged.parent.iterdir()) and await self.controls(self.settings["empty"]):
            return "absent"
        raise TransferError("CLIENT_DOWNLOAD_UNKNOWN", "The previous Quark task could not be reconciled.")

    async def download(self, job, drive_root, staged, uncertain, progress, remember, inactivity,
                       drive_folder=None, anchors=()):
        await self.open_client()
        await self.require_login()
        await self.call("watch", path=str(staged.parent))
        try:
            monitor_tasks = True
            recovery = await self.recover_download(job, staged) if uncertain else "absent"
            if recovery == "finished":
                return
            if recovery == "absent":
                if shutil.disk_usage(staged.parent).free < job["size"]:
                    raise TransferError("DISK_FULL", "The archive volume does not have room for this download.")
                await self.begin_download(job, drive_root, staged.parent, remember, drive_folder, anchors)
                recovery = "submitted"
            if recovery == "submitted":
                if staging_ready(staged, job["size"]):
                    return
                if self.settings.get("legacy"):
                    try:
                        await self.active_view()
                    except TransferError as error:
                        if error.code not in {"CLIENT_CONTROL_MISSING", "CLIENT_CONTROL_AMBIGUOUS"}:
                            raise
                        monitor_tasks = False
            clock = asyncio.get_running_loop().time
            deadline = clock() + inactivity
            last = None
            observed_size = 0
            while True:
                self.changed.clear()
                if staging_ready(staged, job["size"]):
                    return
                try:
                    row = await self.task(job) if monitor_tasks else None
                except TransferError as error:
                    if error.code not in {"CLIENT_TASK_AMBIGUOUS", "CLIENT_UI_ERROR"}:
                        raise
                    monitor_tasks = False
                    row = None
                label = row["name"] + " " + row["status"] if row else ""
                if row and PAUSED.search(label):
                    raise TransferError("CLIENT_DOWNLOAD_PAUSED", "Quark paused or failed the download.")
                if label and label != last:
                    count, rate = transfer_progress(label, job["size"])
                    progress(count, rate, "Quark client download")
                    last, deadline = label, clock() + inactivity
                partial = [candidate for candidate in staged.parent.iterdir() if candidate.is_file()]
                if len(partial) == 1:
                    with contextlib.suppress(FileNotFoundError):
                        size = partial[0].stat().st_size
                        if observed_size < size < job["size"]:
                            observed_size, deadline = size, clock() + inactivity
                            if not label:
                                progress(size, detail="Quark staging file")
                try:
                    await asyncio.wait_for(self.changed.wait(), max(0, deadline - clock()))
                except TimeoutError:
                    raise TransferError("CLIENT_DOWNLOAD_STALLED", "No new progress was reported by the Quark client.") from None
        finally:
            with contextlib.suppress(TransferError):
                await self.call("watch", path="")


def volume_id(path):
    if os.name != "nt":
        return str(path.stat().st_dev)
    buffer = ctypes.create_unicode_buffer(128)
    if not ctypes.windll.kernel32.GetVolumeNameForVolumeMountPointW(str(path.anchor), buffer, len(buffer)):
        raise TransferError("VOLUME_UNAVAILABLE", "The configured archive volume is not mounted.")
    return buffer.value


def registered_client():
    import winreg

    command_key = r"qkclouddrive\shell\open\command"
    try:
        with winreg.OpenKey(winreg.HKEY_CLASSES_ROOT, command_key) as key:
            command = winreg.QueryValueEx(key, "")[0]
    except OSError:
        return None
    match = re.match(r'^\s*(?:"([^"]+\.exe)"|(\S+\.exe))', command, re.I)
    if match:
        path = Path(os.path.expandvars(match[1] or match[2]))
        if path.stem.lower() in {"quark_cloud_drive", "quarkclouddrive", "quarkclouddrivepc"} and path.is_file():
            return str(path)
    return None


def storage(config):
    final = Path(config["archive_root"])
    stage = Path(config["staging_root"])
    if not final.is_absolute() or not stage.is_absolute() or not final.is_dir():
        raise TransferError("VOLUME_UNAVAILABLE", "The configured archive directory is unavailable.")
    final, stage = final.resolve(), stage.resolve()
    if not stage.parent.is_dir():
        raise TransferError("VOLUME_UNAVAILABLE", "The staging parent directory is unavailable.")
    if stage == final or stage.is_relative_to(final) or final.is_relative_to(stage):
        raise TransferError("INVALID_STAGING", "Use a dedicated staging directory outside the archive tree.")
    if volume_id(final) != config["volume_id"] or volume_id(stage.parent) != config["volume_id"]:
        raise TransferError("VOLUME_UNAVAILABLE", "The expected archive volume is not mounted.")
    if final.stat().st_dev != stage.parent.stat().st_dev:
        raise TransferError("INVALID_STAGING", "Staging and archive directories must be on the same volume.")
    stage.mkdir(exist_ok=True)
    return final, stage


def job_paths(config, job):
    root, staging = storage(config)
    directory = archive_path(staging, job["id"])
    if directory.is_symlink():
        raise TransferError("INVALID_STAGING", "The task staging path is a symlink.")
    directory.mkdir(exist_ok=True)
    return archive_path(root, *components(job["relative"]), job["name"]), directory / job["name"]


def receipt_identity(config, job):
    root, _ = storage(config)
    final = archive_path(root, *components(job["relative"]), job["name"])
    if final.is_symlink() or not final.is_file() or final.stat().st_size != job["size"]:
        raise TransferError("ARCHIVE_UNAVAILABLE", "The verified local archive is currently unavailable.")
    return final, fingerprint(final.lstat())


def staging_ready(path, size):
    if not path.is_file() or path.is_symlink() or path.stat().st_size != size:
        return False
    if os.name != "nt":
        return True
    from ctypes import wintypes

    open_file = ctypes.windll.kernel32.CreateFileW
    open_file.argtypes = (wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p,
                          wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE)
    open_file.restype = wintypes.HANDLE
    # Open with reader sharing only. A preallocated file with an active writer will fail here.
    handle = open_file(str(path), 0x80000000, 1, None, 3, 0, None)
    if handle == ctypes.c_void_p(-1).value:
        return False
    ctypes.windll.kernel32.CloseHandle(ctypes.c_void_p(handle))
    return True


def verified(path, job, report=None):
    if path.is_symlink() or not path.is_file() or path.stat().st_size != job["size"]:
        return False
    digest, _ = hash_file(path, report)
    return digest == job["sha256"]


def finalize(final, staged, job, report):
    if final.exists() or final.is_symlink():
        if not verified(final, job, report):
            raise TransferError("LOCAL_ARCHIVE_CONFLICT", "The existing archive has different content.")
    else:
        if not verified(staged, job, report):
            raise TransferError("LOCAL_HASH_MISMATCH", "The staging file did not match the source SHA-256.")
        final.parent.mkdir(parents=True, exist_ok=True)
        try:
            if os.name == "nt":
                # The Windows rename fails if a destination was created concurrently.
                os.rename(staged, final)
            else:
                os.link(staged, final)
        except FileExistsError:
            if not verified(final, job, report):
                raise TransferError("LOCAL_ARCHIVE_CONFLICT", "Another process created a different archive.") from None
    if staged.is_file() and verified(staged, job):
        staged.unlink()
    try:
        staged.parent.rmdir()
    except OSError:
        pass
    return fingerprint(final.lstat())
