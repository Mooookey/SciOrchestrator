"""AutoPanel and Quark web authorization, through the visible browser UI."""

import asyncio
import re
from pathlib import Path
from urllib.parse import parse_qs, parse_qsl, urlencode, urlsplit, urlunsplit

from transfer_core import TransferError, components

QUARK_WEB = "https://pan.quark.cn/list#/list/all"
AUTODL_CONSOLE = "https://www.autodl.com/console/instance/list"
QUARK_HOSTS = {"pan.quark.cn", "drive-pc.quark.cn"}
AUTHORIZED_REQUEST = re.compile(r"^/(?:[0-9]+/)?(?:cloud)?drive/file/(?:sort|list)(?:/|$)")
FAILED = re.compile(r"失败|出错|已取消|failed|cancelled|error", re.I)
COMPLETE = re.compile(r"已完成|上传成功|传输完成|success|completed", re.I)
ACTIVE = re.compile(r"传输中|上传中|等待|排队|计算|准备|%|(?:[KMG]i?B?)/s", re.I)
BYTES = re.compile(r"(?P<n>[\d.]+)\s*(?P<u>[KMGT]i?B|B)(?![\w/])", re.I)
RATE = re.compile(r"(?P<n>[\d.]+)\s*(?P<u>[KMGT]i?B|B)/s", re.I)
PERCENT = re.compile(r"(\d+(?:\.\d+)?)\s*%")

DEFAULTS = {
    "public_disk": "公网网盘", "provider": "夸克网盘", "authorize": "添加授权",
    "renew": "去授权|重新授权|更新授权|修改授权|添加授权",
    "authorize_submit": "添加|确定|确认|保存|授权", "upload": "上传", "upload_submit": "确定",
    "rows": ".netdisk-module .file-manager .disk-content .el-table__body tr",
    "source_rows": ".upload-file .el-table__body tr",
    "upload_drawer": ".upload-file",
    "download": "下载", "download_submit": "确定|开始下载", "download_close": ".el-drawer__close-btn, .el-dialog__headerbtn",
    "download_drawer": ".download-file, .el-drawer:has-text('下载'), .el-dialog:has-text('下载')",
    "download_path": "input[placeholder*='路径'], input[placeholder*='目录']",
    "upload_close": ".el-drawer__close-btn, .el-dialog__headerbtn",
    "folder_row": ".is-dir",
    "task_list": ".task-list-box", "transfers": "传输任务",
    "task_rows": ".task-list .transTask .el-table__body tr",
    "auth_form": ".init-form", "cookie": ".el-form-item:has-text('Cookie') input, .el-form-item:has-text('Cookie') textarea",
    "auth_required": "请登录|请输入独立|解锁|Cookie.{0,12}(过期|失效)|未授权|授权已到期",
    "empty_listing": "暂无数据|暂无文件|没有文件|该文件夹为空|No Data",
    "loading": ".el-loading-mask, .ant-spin-spinning, [aria-busy=true]",
}


def size_value(match):
    power = "BKMGT".index(match["u"][0].upper())
    return int(float(match["n"]) * 1024 ** power)


def transfer_progress(label, size):
    percent = PERCENT.search(label)
    speed = RATE.search(label)
    totals = list(BYTES.finditer(label))
    count = int(float(percent[1]) * size / 100) if percent else None
    if count is None and len(totals) >= 2 and "/" in label[totals[0].end():totals[1].start()]:
        count = size_value(totals[0])
    return count, size_value(speed) if speed else None


def panel_origin(url):
    endpoint = urlsplit(url)
    if (
        not endpoint.hostname or endpoint.username or endpoint.password
        or endpoint.fragment
        or (endpoint.scheme != "https" and not
            (endpoint.scheme == "http" and endpoint.hostname in {"localhost", "127.0.0.1", "::1"}))
    ):
        raise TransferError("INVALID_PANEL_URL", "Use the trusted AutoPanel HTTPS URL or an SSH loopback URL.")
    return endpoint.scheme, endpoint.hostname, endpoint.port


def validate_panel_entry(url):
    origin = panel_origin(url)
    query = parse_qs(urlsplit(url).query, keep_blank_values=True)
    if query.keys() - {"path", "disk", "type", "source"}:
        raise TransferError("INVALID_PANEL_URL", "Use an AutoPanel URL without login tokens or credentials.")
    return origin


def console_panel_link(url):
    scheme, host, port = panel_origin(url)
    if scheme != "https" or not (host.endswith(".seetacloud.com") or host.endswith(".autodl.com")):
        raise TransferError("PANEL_ORIGIN_CHANGED", "The console opened an unexpected AutoPanel host.")
    return scheme, host, port


def quark_folder_route(url, parent, name):
    route = parse_qs(urlsplit(url).query).get("path", [""])[0]
    previous, _, segment = route.rpartition("/")
    folder_id, separator, folder_name = segment.partition("-")
    return previous == parent.rstrip("/") and bool(separator and folder_id) and folder_name == name


class MissingDriveFolder(TransferError):
    def __init__(self, index, name, parent):
        super().__init__("PANEL_FOLDER_MISSING", "The archive directory is missing in Quark: " + name)
        self.index = index
        self.parent = parent


class AutoPanel:
    def __init__(self, config, state):
        self.config, self.state = config, state
        self.url = config.get("autopanel_url")
        self.origin = validate_panel_entry(self.url) if self.url else None
        self.console_checked = False
        self.labels = DEFAULTS | config.get("panel_ui", {})
        self.account = config.get("panel_account", self.labels["provider"])
        self.events = asyncio.Event()
        self.pw = self.context = self.page = None

    async def __aenter__(self):
        try:
            from playwright.async_api import async_playwright
        except ImportError as error:
            raise TransferError("BROWSER_MISSING", "Install the Playwright Python dependency.") from error
        self.pw = await async_playwright().start()
        try:
            self.context = await self.pw.chromium.launch_persistent_context(
                self.state / "browser", channel=self.config.get("browser_channel", "msedge"),
                headless=False, no_viewport=True, accept_downloads=False,
            )
            self.context.set_default_timeout(10_000)
            self.page = self.context.pages[0] if self.context.pages else await self.context.new_page()
            await self.watch_page(self.page)
            return self
        except Exception:
            await self.__aexit__()
            raise TransferError("BROWSER_START_FAILED", "Could not open the dedicated browser profile.") from None

    async def watch_page(self, page):
        await page.expose_binding("transferPageChanged", lambda _: self.events.set())
        await page.add_init_script("""document.addEventListener('DOMContentLoaded', () => {
                let pending = false;
                new MutationObserver(() => {
                    if (pending) return;
                    pending = true;
                    queueMicrotask(() => { pending = false; void window.transferPageChanged(); });
                }).observe(document.body, {subtree: true, childList: true, characterData: true,
                                          attributes: true, attributeFilter: ['aria-busy', 'aria-valuenow', 'class']});
            });""")
        page.on("response", lambda _: self.events.set())
        page.on("close", lambda _: self.events.set())
        page.on("crash", lambda _: self.events.set())

    async def __aexit__(self, *_):
        try:
            if self.context:
                await self.context.close()
        finally:
            if self.pw:
                await self.pw.stop()

    def assert_origin(self):
        if panel_origin(self.page.url) != self.origin:
            raise TransferError("PANEL_ORIGIN_CHANGED", "AutoPanel redirected outside the configured origin.")

    def current_drive_folder(self):
        self.assert_origin()
        return parse_qs(urlsplit(self.page.url).query).get("path", ["/"])[0]

    def text(self, key, scope=None):
        scope = self.page if scope is None else scope
        return scope.get_by_text(re.compile("^(?:" + self.labels[key] + ")$")).filter(visible=True)

    def css(self, key, scope=None):
        scope = self.page if scope is None else scope
        return scope.locator(self.labels[key]).filter(visible=True)

    async def unique(self, locator, label):
        if await locator.count() == 0:
            try:
                await locator.first.wait_for(timeout=8000)
            except Exception:
                pass
        if await locator.count() != 1:
            raise TransferError("PANEL_UI_UNSUPPORTED", "AutoPanel control could not be identified: " + label)
        return locator

    async def click(self, control, scope=None):
        target = await self.unique(self.text(control, scope), control)
        self.assert_origin()
        await target.click()

    async def show_auth_page(self, page, title):
        await page.bring_to_front()
        await page.evaluate("(title) => { document.title = title; }", "回传认证 · " + title)

    async def discover_panel(self, interactive=False, keep_page=False):
        console = await self.context.new_page()
        retained = None
        instance = self.config.get("console_instance")
        labels = self.config.get("console_ui", {})
        try:
            await console.goto(AUTODL_CONSOLE, wait_until="domcontentloaded")
            link = console.get_by_text("AutoPanel", exact=True).filter(visible=True)
            rows = console.locator(labels.get("instance_rows",
                "tr, [role=row], .ant-table-row, .el-table__row, .instance-item, .instance-card"))
            if instance:
                title = console.get_by_text(instance, exact=True).filter(visible=True)
                selected = rows.filter(has=title).filter(has=link).filter(visible=True)
                candidate = selected.get_by_text("AutoPanel", exact=True).filter(visible=True)
            else:
                # A configured direct origin can identify the instance even when its console name changes.
                hostname = self.origin[1]
                anchored = console.locator('a[href*="' + hostname + '"]').filter(has=link).filter(visible=True)
                candidate = anchored if await anchored.count() == 1 else link
            if interactive:
                await self.show_auth_page(console, "AutoDL")
                print("Complete sign-in in the dedicated AutoDL console window if prompted.", flush=True)
            try:
                await candidate.first.wait_for(timeout=300_000 if interactive else 10_000)
            except Exception:
                raise TransferError("AUTODL_INSTANCE_UNAVAILABLE", "Sign in to AutoDL and verify the configured instance name.") from None
            if keep_page:
                actual = urlsplit(console.url)
                expected = urlsplit(AUTODL_CONSOLE)
                if (actual.scheme, actual.netloc, actual.path) != (expected.scheme, expected.netloc, expected.path):
                    raise TransferError("AUTODL_INSTANCE_UNAVAILABLE", "Open the signed-in AutoDL instance list first.")
            count = await candidate.count()
            verify_candidates = keep_page and not instance and self.origin and count > 1
            controls = [candidate.nth(index) for index in range(count)] if verify_candidates else [
                await self.unique(candidate, "AutoDL instance AutoPanel link")]
            for control in controls:
                target = await self.open_console_link(console, control)
                try:
                    url = target.url
                    origin = console_panel_link(url)
                    if self.origin and self.origin != origin:
                        if not verify_candidates:
                            raise TransferError("PANEL_ORIGIN_CHANGED", "The console selected a different instance from the configured URL.")
                    else:
                        if not self.url:
                            self.url, self.origin = url, origin
                        if keep_page:
                            retained = target
                            return target
                        return
                finally:
                    if target is not console and target is not retained:
                        await target.close()
                if target is console:
                    await console.goto(AUTODL_CONSOLE, wait_until="domcontentloaded")
            raise TransferError("PANEL_ORIGIN_CHANGED", "No AutoPanel link opened the configured instance origin.")
        finally:
            if console is not retained:
                await console.close()

    async def power(self, action):
        if action not in {"off", "cpu"} or not self.config.get("console_instance"):
            raise TransferError("AUTODL_POWER_BINDING", "Bind the exact AutoDL instance name and power action.")
        ui = self.config.get("console_ui", {})
        console = await self.context.new_page()
        try:
            await console.goto(AUTODL_CONSOLE, wait_until="domcontentloaded")
            self.check_console_origin(console)
            name = console.get_by_text(self.config["console_instance"], exact=True).filter(visible=True)
            rows = console.locator(ui.get("instance_rows", "tr, [role=row], .ant-table-row, .instance-card"))
            row = await self.unique(rows.filter(has=name).filter(visible=True), "AutoDL instance row")

            def label(scope, key, default):
                return scope.get_by_text(re.compile("^(?:" + ui.get(key, default) + ")$")).filter(visible=True)

            stopped = label(row, "powered_off", "已关机")
            running = label(row, "powered_on", "运行中|已开机")
            desired, previous = (stopped, running) if action == "off" else (running, stopped)
            await desired.or_(previous).first.wait_for(timeout=120_000)
            if await desired.count() != 1:
                await self.unique(previous, "current AutoDL instance state")
                if action == "off":
                    button = await self.unique(label(row, "power_off", "关机"), "shutdown control")
                else:
                    options = label(row, "power_no_gpu", "无卡模式开机|无卡开机|无卡模式")
                    if await options.count() == 0:
                        await (await self.unique(label(row, "power_on", "开机"), "startup control")).click()
                        options = label(console, "power_no_gpu", "无卡模式开机|无卡开机|无卡模式")
                    button = await self.unique(options, "no-GPU startup control")
                self.check_console_origin(console)
                await button.click()
                dialog = console.locator(ui.get("power_dialog", "[role=dialog], .ant-modal, .el-dialog")).filter(visible=True)
                confirmed = label(dialog, "power_confirm", "确定|确认|确认关机|确认开机")
                if await dialog.count() and await confirmed.count():
                    self.check_console_origin(console)
                    await (await self.unique(confirmed, "power confirmation")).click()
            await desired.first.wait_for(timeout=120_000)
            await self.unique(desired, "confirmed AutoDL instance state")
            self.check_console_origin(console)
            return {"power": "off" if action == "off" else "running"}
        finally:
            await console.close()

    @staticmethod
    def check_console_origin(console):
        actual = urlsplit(console.url)
        origin = urlsplit(AUTODL_CONSOLE)
        if (actual.scheme, actual.netloc, actual.path) != (origin.scheme, origin.netloc, origin.path):
            raise TransferError("AUTODL_CONSOLE_AUTH", "Open the signed-in AutoDL instance list.")

    @staticmethod
    async def open_console_link(console, control):
        popup = asyncio.get_running_loop().create_future()

        def opened(target):
            if not popup.done():
                popup.set_result(target)

        console.on("popup", opened)
        try:
            await control.click()
            try:
                target = await asyncio.wait_for(popup, timeout=5)
            except TimeoutError:
                target = console
            await target.wait_for_url(lambda value: value.startswith("https://") and not value.startswith(AUTODL_CONSOLE),
                                      wait_until="domcontentloaded", timeout=20_000)
            return target
        except Exception:
            if popup.done() and not popup.cancelled():
                await popup.result().close()
            raise TransferError("PANEL_LINK_UNAVAILABLE", "The AutoDL control did not open a usable AutoPanel page.") from None
        finally:
            console.remove_listener("popup", opened)

    async def unlock_from_console(self, password_file, interactive=False):
        if self.origin is None or self.origin[0] != "https":
            raise TransferError("PANEL_ORIGIN_REQUIRED", "Bind the instance's trusted HTTPS AutoPanel origin first.")
        previous = self.page
        self.page = await self.discover_panel(interactive=interactive, keep_page=True)
        try:
            self.assert_origin()
            password = self.page.locator('input[type=password]').filter(visible=True)
            account = self.page.locator(".disk-list").get_by_text(self.account, exact=True).filter(visible=True)
            public_disk = self.text("public_disk")
            ready = account.or_(self.text("authorize"))
            await password.or_(ready).or_(public_disk).first.wait_for(timeout=20_000)
            opened_disk = bool(await public_disk.count() and not await password.count() and not await ready.count())
            if opened_disk:
                await self.click("public_disk")
                await password.or_(ready).first.wait_for(timeout=20_000)
            if await password.count():
                field = await self.unique(password, "AutoPanel unlock password")
                self.assert_origin()
                try:
                    secret = Path(password_file).read_text(encoding="utf-8-sig").rstrip("\r\n")
                except (OSError, UnicodeError):
                    raise TransferError("PANEL_PASSWORD_UNAVAILABLE", "Could not read the local AutoPanel password file.") from None
                if not secret or "\n" in secret or "\r" in secret:
                    raise TransferError("PANEL_PASSWORD_UNAVAILABLE", "The AutoPanel password file must contain one line.")
                origin = urlunsplit(urlsplit(self.page.url)._replace(path="", query="", fragment=""))
                try:
                    await field.evaluate("""(input, {origin, secret}) => {
                        if (location.origin !== new URL(origin).origin || input.type !== 'password' ||
                            (input.form && new URL(input.form.action, location.href).origin !== location.origin)) {
                            throw new Error('Unexpected AutoPanel password field');
                        }
                        const setValue = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value').set;
                        setValue.call(input, secret);
                        input.dispatchEvent(new Event('input', {bubbles: true}));
                        input.dispatchEvent(new Event('change', {bubbles: true}));
                    }""", {"origin": origin, "secret": secret})
                except Exception:
                    raise TransferError("PANEL_AUTH_REQUIRED", "Could not fill the verified AutoPanel password field.") from None
                finally:
                    del secret
                self.assert_origin()
                submit = self.page.get_by_role("button", name=re.compile(r"^(确认|确定|提交|验证|登录|解锁)$")).filter(visible=True)
                if await submit.count() == 1:
                    await submit.click()
                else:
                    await field.press("Enter")
                await password.first.wait_for(state="hidden", timeout=20_000)
                if not opened_disk:
                    await ready.or_(public_disk).first.wait_for(timeout=20_000)
                    if await public_disk.count() and not await ready.count():
                        await self.click("public_disk")
            await ready.first.wait_for(timeout=20_000)
            self.assert_origin()
            await self.watch_page(self.page)
            self.url = self.page.url
            self.console_checked = True
        except Exception as error:
            await self.page.close()
            self.page = previous
            if isinstance(error, TransferError):
                raise
            raise TransferError("PANEL_AUTH_REQUIRED", "The fresh AutoPanel window did not finish unlocking.") from None
        await previous.close()

    async def open_panel(self):
        if not self.console_checked:
            try:
                await self.discover_panel()
            except TransferError:
                if not self.url:
                    raise
            self.console_checked = True
        await self.page.goto(self.url, wait_until="domcontentloaded")
        self.assert_origin()
        if await self.text("public_disk").count():
            await self.click("public_disk")

    async def sign_in(self, renew=False, password_file=None):
        if password_file:
            await self.unlock_from_console(password_file, interactive=True)
            if not renew:
                await self.open_account(reopen=False)
                return
        elif not self.console_checked:
            try:
                await self.discover_panel(interactive=not self.url)
            except TransferError:
                if not self.url:
                    raise
            self.console_checked = True
        if not password_file:
            await self.open_panel()
        account = self.page.locator(".disk-list").get_by_text(self.account, exact=True).filter(visible=True)
        expired = self.page.get_by_text(re.compile(self.labels["auth_required"])).filter(visible=True)
        if await account.count() == 1 and not renew and not await expired.count():
            return
        if (renew or await expired.count()) and await account.count() == 1:
            try:
                await self.click("renew", self.page.locator(".auth-expire"))
            except TransferError:
                await self.click("authorize")
        else:
            try:
                await self.unique(self.text("authorize"), "authorize")
            except TransferError:
                await self.show_auth_page(self.page, "AutoPanel")
                print("Unlock AutoPanel in the dedicated browser window.", flush=True)
                try:
                    await self.text("authorize").or_(account).or_(self.css("auth_form")).first.wait_for(timeout=300_000)
                except Exception:
                    raise TransferError("PANEL_AUTH_REQUIRED", "AutoPanel was not unlocked.") from None
                if await account.count() == 1 and not renew:
                    return
            if not await self.css("auth_form").count():
                await self.click("authorize")
        form = await self.unique(self.css("auth_form"), "authorize form")
        await self.click("provider", form)
        field = await self.unique(self.css("cookie", form), "Quark cookie")
        quark = await self.context.new_page()
        cookie = asyncio.get_running_loop().create_future()

        async def read_cookie(response):
            parsed = urlsplit(response.url)
            if (cookie.done() or parsed.scheme != "https" or parsed.hostname not in QUARK_HOSTS
                    or not AUTHORIZED_REQUEST.search(parsed.path) or not response.ok
                    or response.request.method != "GET"):
                return
            try:
                body = await response.json()
                if body.get("code") != 0 or body.get("status", 200) != 200 or body.get("data") is None:
                    return
                header = await response.request.header_value("cookie")
                if header and not cookie.done():
                    cookie.set_result(header)
            except Exception:
                return

        quark.on("response", read_cookie)
        try:
            print("Complete authentication in the dedicated Quark web window if prompted.", flush=True)
            await quark.goto(QUARK_WEB, wait_until="domcontentloaded")
            await self.show_auth_page(quark, "夸克网盘")
            try:
                header = await asyncio.wait_for(cookie, timeout=300)
            except TimeoutError:
                raise TransferError("QUARK_AUTH_REQUIRED", "No authenticated Quark file-list request was seen.") from None
            self.assert_origin()
            # Keep the credential out of exception and Playwright action traces.
            try:
                await field.evaluate("(e, v) => { const setter = Object.getOwnPropertyDescriptor("
                                     "Object.getPrototypeOf(e), 'value').set; setter.call(e, v);"
                                     "e.dispatchEvent(new Event('input', {bubbles:true}));"
                                     "e.dispatchEvent(new Event('change', {bubbles:true})); }", header)
            except Exception:
                raise TransferError("PANEL_AUTH_REQUIRED", "Could not fill the AutoPanel authorization form.") from None
            finally:
                del header
            await self.click("authorize_submit", form)
            await account.first.wait_for(timeout=20_000)
        finally:
            quark.remove_listener("response", read_cookie)
            if not cookie.done():
                cookie.cancel()
            await quark.close()

    async def account_root(self):
        try:
            await self.open_account()
        except TransferError as error:
            password_file = self.config.get("panel_password_file")
            if not password_file or error.code not in {"PANEL_AUTH_REQUIRED", "PANEL_ACCOUNT_MISSING"}:
                raise
            await self.unlock_from_console(password_file)
            await self.open_account(reopen=False)

    async def open_account(self, reopen=True):
        if reopen:
            await self.open_panel()
        account = self.page.locator(".disk-list").get_by_text(self.account, exact=True).filter(visible=True)
        password = self.page.locator('input[type=password]').filter(visible=True)
        auth_error = self.page.get_by_text(re.compile(self.labels["auth_required"])).filter(visible=True)
        for attempt in range(2):
            try:
                await account.or_(password).or_(auth_error).first.wait_for(timeout=18_000)
            except Exception:
                pass
            if await password.count() or await auth_error.count():
                raise TransferError("PANEL_AUTH_REQUIRED", "Run auth to unlock or authorize AutoPanel.")
            if await account.count():
                break
            if attempt == 0:
                await self.open_panel()
        else:
            raise TransferError("PANEL_ACCOUNT_MISSING", "Configured Quark drive entry did not load after reopening AutoPanel.")
        self.assert_origin()
        await (await self.unique(account, "configured Quark account")).click()
        await self.unique(self.text("upload"), "upload")

    async def wait_idle(self):
        try:
            await self.css("loading").first.wait_for(state="hidden")
            await self.css("rows").or_(self.text("empty_listing")).or_(
                self.page.locator(".el-table__empty-text").filter(visible=True)).first.wait_for()
        except Exception:
            raise TransferError("PANEL_LIST_UNAVAILABLE", "Could not verify that the AutoPanel file list loaded.") from None

    async def file_entry(self, name):
        await self.wait_idle()
        rows = self.css("rows").filter(has=self.page.get_by_text(name, exact=True))
        count = await rows.count()
        if count > 1:
            raise TransferError("PANEL_FILE_AMBIGUOUS", "Multiple AutoPanel rows match the archive name.")
        return rows if count else None

    async def destination(self, job):
        await self.account_root()
        names = (*components(self.config["drive_root"]), *components(job["relative"]))
        for index, name in enumerate(names):
            parent = parse_qs(urlsplit(self.page.url).query).get("path", ["/"])[0]
            row = await self.file_entry(name)
            if row is None:
                raise MissingDriveFolder(index, name, parent)
            if not await row.and_(self.page.locator(self.labels["folder_row"])).count():
                raise TransferError("DRIVE_PATH_CONFLICT", "A file occupies one of the requested archive directories.")
            await row.click()
            try:
                if not quark_folder_route(self.page.url, parent, name):
                    await self.page.wait_for_url(lambda url: quark_folder_route(url, parent, name),
                                                 wait_until="commit")
            except Exception:
                if not quark_folder_route(self.page.url, parent, name):
                    raise TransferError("PANEL_FOLDER_UNAVAILABLE", "AutoPanel did not open the expected drive folder.") from None
        return await self.file_entry(job["name"]) if job["name"] else None

    async def task_label(self, job, download=False):
        records = await self.css("task_rows").evaluate_all(
            """rows => rows.map(row => [
                row.innerText,
                row.querySelector(".success") ? "complete" :
                row.querySelector(".cancel, .error") ? "failed" :
                row.querySelector(".doing, .pre") ? "active" : null
            ])""")
        labels = []
        name = re.compile(r"(?:^|[/\s])" + re.escape(job["name"]) + r"(?:$|\s)")
        for value, status in records:
            is_download = bool(re.search(r"下载|download", value, re.I))
            if name.search(value) and is_download == download:
                if status is None:
                    status = ("failed" if FAILED.search(value) else "complete" if COMPLETE.search(value)
                              else "active" if ACTIVE.search(value) else None)
                labels.append((value, status))
        labels = list(dict.fromkeys(labels))
        if len(labels) > 1:
            exact = [label for label in labels if job["source"] in label[0]]
            if len(exact) == 1:
                return exact[0]
            raise TransferError("PANEL_TASK_AMBIGUOUS", "Multiple AutoPanel upload tasks match the file name.")
        return labels[0] if labels else None

    async def readback(self, job, directory, folder, uncertain, remember, progress):
        row = await self.destination(job)
        if row is None or self.current_drive_folder() != folder or await row.and_(
                self.page.locator(self.labels["folder_row"])).count():
            raise TransferError("PANEL_READBACK_OBJECT", "The verified upload destination no longer identifies this file.")
        if uncertain:
            await self.show_transfers()
            label = await self.task_label(job, download=True)
            if not label:
                raise TransferError("PANEL_READBACK_UNKNOWN", "The prior download cannot be reconciled.")
            if label[1] == "failed":
                uncertain = False
                row = await self.destination(job)
        if not uncertain:
            url = urlsplit(self.page.url)
            query = dict(parse_qsl(url.query))
            query["localpath"] = directory
            await self.page.goto(urlunsplit(url._replace(query=urlencode(query))), wait_until="domcontentloaded")
            self.assert_origin()
            row = await self.file_entry(job["name"])
            if row is None or self.current_drive_folder() != folder:
                raise TransferError("PANEL_READBACK_OBJECT", "Archive folder changed while preparing readback.")
            await row.hover()
            await self.click("download", row)
            drawer = await self.unique(self.css("download_drawer"), "download dialog")
            inputs = self.css("download_path", drawer)
            if await inputs.count() == 1 and await inputs.is_editable():
                await inputs.fill(directory)
            displayed = await inputs.input_value() if await inputs.count() == 1 else None
            if displayed != directory and await drawer.get_by_text(directory, exact=True).count() != 1:
                raise TransferError("PANEL_READBACK_PATH", "AutoPanel did not confirm the source readback directory.")
            remember()
            await self.click("download_submit", drawer)
            close = self.css("download_close", drawer)
            if await close.count() == 1:
                await close.click()
            await self.show_transfers()
        inactivity = self.config.get("inactivity_seconds", 1800)
        clock = asyncio.get_running_loop().time
        deadline = clock() + inactivity
        previous = None
        while True:
            self.events.clear()
            label = await self.task_label(job, download=True)
            if label and label[1] == "complete":
                return
            if label and label[1] == "failed":
                raise TransferError("PANEL_READBACK_FAILED", "AutoPanel reported a download failure.")
            if label and label != previous:
                count, rate = transfer_progress(label[0], job["size"])
                progress(count, rate, "AutoPanel readback")
                previous, deadline = label, clock() + inactivity
            try:
                await asyncio.wait_for(self.events.wait(), max(0, deadline - clock()))
            except TimeoutError:
                raise TransferError("PANEL_READBACK_STALLED", "AutoPanel did not report readback progress.") from None

    async def show_transfers(self):
        header = await self.unique(self.css("task_list"), "transfer list")
        control = await self.unique(self.text("transfers", header), "transfer task button")
        if not await self.css("task_rows").count():
            await control.click()

    async def start_upload(self, job, remember):
        url = urlsplit(self.page.url)
        query = dict(parse_qsl(url.query))
        query["localpath"] = job["source"].rsplit("/", 1)[0] or "/"
        await self.page.goto(urlunsplit(url._replace(query=urlencode(query))), wait_until="domcontentloaded")
        self.assert_origin()
        await self.click("upload")
        matches = self.css("source_rows").filter(has=self.page.get_by_text(job["name"], exact=True))
        row = await self.unique(matches, "sealed cloud file")
        if await row.and_(self.page.locator(self.labels["folder_row"])).count():
            raise TransferError("INVALID_FILE", "AutoPanel selected a directory instead of a package.")
        await self.click("upload", row)
        button = await self.unique(self.text("upload_submit", row), "start upload")
        self.assert_origin()
        remember()
        def acceptance(response):
            endpoint = urlsplit(response.url)
            return (endpoint.path.endswith("/netdisk/upload")
                    and (endpoint.scheme, endpoint.hostname, endpoint.port) == self.origin
                    and response.request.method == "POST")

        async with self.page.expect_response(acceptance, timeout=15_000) as submitted:
            await button.click()
        result = await submitted.value
        if not result.ok or (await result.json()).get("code") != "success":
            raise TransferError("PANEL_UPLOAD_REJECTED", "AutoPanel did not accept the upload.")
        drawer = self.css("upload_drawer")
        if await drawer.count():
            close = self.css("upload_close", drawer)
            if await close.count() == 1:
                await close.click()
            else:
                await self.page.keyboard.press("Escape")
            await drawer.first.wait_for(state="hidden")

    async def upload(self, job, uncertain, progress, remember, check_source, ensure_destination):
        try:
            existing = await self.destination(job)
        except MissingDriveFolder as error:
            if uncertain:
                raise
            await ensure_destination(error.index, error.parent)
            existing = await self.destination(job)
        if existing is not None:
            if await existing.and_(self.page.locator(self.labels["folder_row"])).count():
                raise TransferError("DRIVE_PATH_CONFLICT", "A folder occupies the archive file path.")
            return uncertain
        if uncertain:
            await self.show_transfers()
            label = await self.task_label(job)
            if label is None or label[1] is None:
                raise TransferError("PANEL_UPLOAD_UNKNOWN", "Previous upload status could not be proved.")
            if label[1] == "failed":
                if await self.destination(job) is not None:
                    return True
                uncertain = False
        if not uncertain:
            await check_source()
            await self.start_upload(job, remember)
            await self.show_transfers()
        inactivity = self.config.get("inactivity_seconds", 1800)
        deadline = asyncio.get_running_loop().time() + inactivity
        previous = None
        while True:
            self.events.clear()
            label = await self.task_label(job)
            if label:
                if label[1] == "failed":
                    raise TransferError("PANEL_UPLOAD_FAILED", "AutoPanel reported that the upload failed.")
                if label[1] == "complete":
                    await check_source()
                    if await self.destination(job) is None:
                        raise TransferError("DRIVE_FILE_MISSING", "Completed upload is missing from its destination.")
                    return True
                if label != previous:
                    count, rate = transfer_progress(label[0], job["size"])
                    progress(count, rate, "AutoPanel upload")
                    deadline = asyncio.get_running_loop().time() + inactivity
                    previous = label
            if self.page.is_closed():
                raise TransferError("PANEL_CLOSED", "AutoPanel browser window closed.")
            try:
                await asyncio.wait_for(self.events.wait(), max(0, deadline - asyncio.get_running_loop().time()))
            except TimeoutError:
                raise TransferError("PANEL_UPLOAD_STALLED", "No new upload progress was reported by AutoPanel.") from None
