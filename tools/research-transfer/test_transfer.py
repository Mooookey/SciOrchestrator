"""Regression tests for the handoff and the no-overwrite archive boundary."""

import asyncio
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call, patch

from browser import AutoPanel, quark_folder_route, validate_panel_entry, transfer_progress
from cloud import acknowledge, source_present, submit
from ssh_entry import permitted
from transfer_core import Queue, TransferError, checked_job, components, fingerprint, make_job
from windows import Desktop, finalize, staging_ready
from worker import TransferSlots, Worker, ssh_command


class SharedTransferSlots(unittest.IsolatedAsyncioTestCase):
    async def test_progress_expands_slots_and_readback_goes_first(self):
        slots = TransferSlots()
        entered = asyncio.Queue()
        release = asyncio.Event()

        async def wait_for_slot(source, readback):
            async with slots.acquire(source, readback):
                entered.put_nowait(source)
                await release.wait()

        async with asyncio.TaskGroup() as tasks:
            async with slots.acquire('first', False):
                tasks.create_task(wait_for_slot('second', False))
                tasks.create_task(wait_for_slot('third', True))
                tasks.create_task(wait_for_slot('first', True))
                await asyncio.sleep(0)
                self.assertTrue(entered.empty())
                slots.progress('first', 1024, 1024)
                self.assertEqual(await asyncio.wait_for(entered.get(), 1), 'third')
                slots.progress('first', 1024, 0)
                self.assertTrue(entered.empty())
                release.set()
                await asyncio.sleep(0)
                self.assertTrue(entered.empty())
            self.assertEqual(await asyncio.wait_for(entered.get(), 1), 'first')
            self.assertEqual(await asyncio.wait_for(entered.get(), 1), 'second')


class Paths(unittest.TestCase):
    def test_windows_path_rules(self):
        self.assertEqual(components("批次/本地"), ("批次", "本地"))
        for invalid in ("../x", "/etc", "G:\\other", "a//b", "NUL.txt", "a:stream", "root."):
            with self.subTest(invalid=invalid), self.assertRaises(TransferError):
                components(invalid)

    def test_panel_endpoint_scope(self):
        self.assertEqual(validate_panel_entry("https://example.com:8443/netdisk/file?path=/&disk=quark1"),
                         ("https", "example.com", 8443))
        for url in ("https://secret@example.com", "http://example.com", "https://example.com/?token=x"):
            with self.assertRaises(TransferError):
                validate_panel_entry(url)

    def test_progress(self):
        self.assertEqual(transfer_progress("50% 10MiB/s", 100000), (50000, 10485760))
        self.assertEqual(transfer_progress("1 MB / 4 MB", 5000000)[0], 1048576)

    def test_quark_nested_folder_route_keeps_full_name(self):
        url = "https://example.org/netdisk/file?path=/abc-HER-GF/def-20261122-110000"
        self.assertTrue(quark_folder_route(url, "/abc-HER-GF", "20261122-110000"))
        self.assertFalse(quark_folder_route(url, "/wrong-folder", "20261122-110000"))

    def test_ssh_metadata_only(self):
        cmd = ssh_command(dict(instance="test", ssh_host="alias", cloud_script="/a b/transfer.py",
                               cloud_state="~/.local/state/relay"), "submit", "--stdin")
        self.assertEqual(cmd[-2], "alias")
        self.assertIn("'/a b/transfer.py'", cmd[-1])
        self.assertIn("StrictHostKeyChecking=yes", cmd)

    def test_restricted_key_forced_command(self):
        self.assertEqual(permitted("research-transfer-v1 submit --stdin"), ["submit", "--stdin"])
        self.assertEqual(permitted("research-transfer-v1 status " + "a" * 64), ["status", "a" * 64])
        for denied in ("ls", "research-transfer-v1 status; whoami",
                       "research-transfer-v1 bridge --config /tmp/a", "research-transfer-v1 submit --source /etc/passwd"):
            self.assertIsNone(permitted(denied))


class NetdiskOnly(unittest.IsolatedAsyncioTestCase):
    async def test_panel_auth_without_windows_client(self):
        queue = SimpleNamespace(retry=Mock(), put_state=Mock())
        worker = Worker({'instance': 'node', 'archive_mode': 'drive', 'panel_password_file': 'panel.txt'},
                        Path('unused'), queue)
        panel = SimpleNamespace(sign_in=AsyncMock())
        worker.get_panel = AsyncMock(return_value=panel)

        await worker.authenticate(None, {'target': 'panel', 'renew': False})

        panel.sign_in.assert_awaited_once_with(False, 'panel.txt')
        self.assertEqual(queue.put_state.call_args.args[1]['state'], 'authenticated')

    async def test_upload_readback_and_receipt_without_windows_client(self):
        with tempfile.TemporaryDirectory() as temp:
            state = Path(temp)
            queue = Queue(state / 'queue.sqlite3')
            source = state / 'batch-EXP01-v-a01.tar'
            source.write_bytes(b'representative package')
            with patch('transfer_core.hash_file',
                       return_value=(hashlib.sha256(source.read_bytes()).hexdigest(), fingerprint(source.stat()))):
                job = make_job('node', source, '20261205-180000')
            job['mode'] = 'drive'
            worker = Worker({'instance': 'node', 'archive_mode': 'drive'}, state, queue)
            worker.register_job(job)
            worker.link_ready.set()
            panel = SimpleNamespace(upload=AsyncMock(return_value=True),
                                    readback=AsyncMock(), current_drive_folder=lambda: '/batch-id')
            worker.get_panel = AsyncMock(return_value=panel)
            result = {key: job[key] for key in ('size', 'sha256')}
            with patch('worker.run_cloud', side_effect=[
                    {'directory': '/source/outbox/.readback/job', 'present': False, 'verified': False}, result]):
                await worker.upload(None, job, 'queued')
                self.assertEqual(queue.one(job['id'])['stage'], 'drive_ready')
                worker.receipt_wake.clear()
                await worker.verify_drive(None, job, 'drive_ready')
            panel.readback.assert_awaited_once()
            self.assertEqual(queue.one(job['id'])['stage'], 'committed')
            self.assertEqual(queue.state('verified:' + job['id']), result)
            self.assertTrue(worker.receipt_wake.is_set())


class PanelAuth(unittest.IsolatedAsyncioTestCase):
    async def test_password_recovery_rejects_other_panel_before_accessing_form(self):
        panel = AutoPanel({"autopanel_url": "https://primary.seetacloud.com/netdisk/file"}, Path("unused"))
        original = panel.page = SimpleNamespace(close=AsyncMock())
        peer = SimpleNamespace(url="https://peer.seetacloud.com/", close=AsyncMock())
        panel.discover_panel = AsyncMock(return_value=peer)

        with self.assertRaises(TransferError) as failure:
            await panel.unlock_from_console(Path("unused"))
        self.assertEqual(failure.exception.code, "PANEL_ORIGIN_CHANGED")
        self.assertIs(panel.page, original)
        peer.close.assert_awaited_once()
        original.close.assert_not_awaited()

    async def test_configured_panel_recovers_once_using_the_live_console_page(self):
        panel = AutoPanel({"panel_password_file": "password.txt"}, Path("unused"))
        panel.open_account = AsyncMock(side_effect=[TransferError("PANEL_AUTH_REQUIRED", "locked"), None])
        panel.unlock_from_console = AsyncMock()

        await panel.account_root()

        panel.unlock_from_console.assert_awaited_once_with("password.txt")
        self.assertEqual(panel.open_account.await_args_list, [call(), call(reopen=False)])


@unittest.skipUnless(os.name == "posix" and sys.platform == "linux", "cloud queue runs on Linux")
class CloudQueue(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.scratch = self.root / "scratch"
        self.scratch.mkdir()
        self.source = self.scratch / "package.tar"
        self.source.write_bytes(b"sealed archive")
        self.queue = Queue(self.root / "state" / "queue.sqlite3")

    def test_receipt_controls_cleanup(self):
        job_id, = submit(self.queue, "test", [{"source": str(self.source), "relative": ".experiment",
                                                "disposable": True}], self.scratch)
        job = json.loads(self.queue.one(job_id)["job"])
        checked_job(job, "test")
        source_present(self.queue, job_id)
        with self.assertRaisesRegex(TransferError, "Receipt does not match"):
            acknowledge(self.queue, self.scratch, {"id": job_id, "sha256": "bad", "size": job["size"]})
        self.assertTrue(self.source.exists())
        receipt = {key: job[key] for key in ("id", "sha256", "size")}
        self.assertEqual(acknowledge(self.queue, self.scratch, receipt)["cleanup"], "removed")
        self.assertFalse(self.source.exists())
        self.assertEqual(acknowledge(self.queue, self.scratch, receipt)["cleanup"], "removed")
        self.assertEqual(submit(self.queue, "test", [{"source": str(self.source), "relative": ".experiment",
                                                     "disposable": True}], self.scratch), [job_id])

    def test_replaced_source_and_path_conflict(self):
        job_id, = submit(self.queue, "test", [{"source": str(self.source), "disposable": True}], self.scratch)
        job = json.loads(self.queue.one(job_id)["job"])
        self.source.unlink()
        self.source.write_bytes(b"different archive")
        with self.assertRaisesRegex(TransferError, "has changed"):
            source_present(self.queue, job_id)
        with self.assertRaisesRegex(TransferError, "different file"):
            submit(self.queue, "test", [{"source": str(self.source)}], self.scratch)
        receipt = {key: job[key] for key in ("id", "sha256", "size")}
        self.assertEqual(acknowledge(self.queue, self.scratch, receipt)["cleanup"], "source_changed")
        self.assertEqual(self.source.read_bytes(), b"different archive")

    def test_retained_source(self):
        job = make_job("test", str(self.source), "", scratch=self.scratch)
        self.queue.add(job, "queued")
        receipt = {key: job[key] for key in ("id", "sha256", "size")}
        self.assertEqual(acknowledge(self.queue, self.scratch, receipt)["cleanup"], "retained")
        self.assertTrue(self.source.exists())

    def test_disposable_source_cannot_be_leased_for_two_archives(self):
        submit(self.queue, "test", [{"source": str(self.source), "relative": "first", "disposable": True}],
               self.scratch)
        with self.assertRaisesRegex(TransferError, "reserved"):
            submit(self.queue, "test", [{"source": str(self.source), "relative": "second"}], self.scratch)

    def test_live_bridge_commit_reconnect_and_acknowledgment(self):
        asyncio.run(self.exercise_bridge())

    async def exercise_bridge(self):
        script = Path(__file__).with_name("transfer.py")
        command = [sys.executable, "-B", str(script), "--instance", "test",
                   "--cloud-state", str(self.queue.path.parent), "cloud", "bridge"]

        async def spawn():
            return await asyncio.create_subprocess_exec(
                *command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

        async def message(process):
            return json.loads(await asyncio.wait_for(process.stdout.readline(), timeout=4))

        first = await spawn()
        try:
            self.assertEqual((await message(first))["type"], "hello")
            job_id, = await asyncio.to_thread(submit, self.queue, "test", [{"source": str(self.source)}], None)
            job = (await message(first))["job"]
            self.assertEqual(job["id"], job_id)
        finally:
            first.stdin.close()
            await asyncio.wait_for(first.wait(), 4)
        second = await spawn()
        try:
            self.assertEqual((await message(second))["type"], "hello")
            self.assertEqual((await message(second))["job"]["id"], job_id)
            receipt = {"type": "receipt", **{key: job[key] for key in ("id", "sha256", "size")}}
            second.stdin.write((json.dumps(receipt) + "\n").encode())
            await second.stdin.drain()
            self.assertEqual(await message(second), {"type": "ack", "id": job_id, "cleanup": "retained"})
        finally:
            second.stdin.close()
            await asyncio.wait_for(second.wait(), 4)
        self.assertEqual(self.queue.one(job_id)["stage"], "received")


class Archive(unittest.IsolatedAsyncioTestCase):
    async def test_windows_directory_route_decodes_hyphens(self):
        desktop = Desktop({})
        desktop.controls = AsyncMock(return_value=[{
            "status": "uccd://cloud.quark/clouddrive/renderer/index.html#/list/all/id-HER*101GF/child-A0*101a01"
        }])
        await desktop.wait_legacy_directory(("HER-GF", "A0-a01"))

    async def test_windows_directory_route_rejects_same_name_under_another_identity(self):
        desktop = Desktop({})
        desktop.controls = AsyncMock(return_value=[{
            "status": "uccd://cloud.quark/clouddrive/renderer/index.html#/list/all/unrelated-HER*101GF"
        }])

        with self.assertRaises(TransferError) as caught:
            await desktop.wait_legacy_directory(("HER-GF",), expected_ids=("verified",))

        self.assertEqual(caught.exception.code, "DRIVE_PATH_CONFLICT")

    async def test_windows_archive_root_opens_all_files_from_retained_views(self):
        for route in ("/list/recent", "/list/search?q=package", "/list/all/id-HER*101GF"):
            with self.subTest(route=route):
                desktop = Desktop({})
                base = "uccd://cloud.quark/clouddrive/renderer/index.html#"
                desktop.controls = AsyncMock(side_effect=[
                    [{"status": base + route}], [{"status": base + "/list/all"}],
                ])
                desktop.call = AsyncMock()

                await desktop.wait_legacy_directory(())

                desktop.call.assert_awaited_once_with(
                    "invoke", desktop.settings["legacy_all_files"], ({"type": ["Document"]},)
                )

    async def test_windows_uploaded_archive_opens_verified_destination_without_creating(self):
        desktop = Desktop({})
        job = {"name": "package.tar", "relative": "batch/variant"}
        desktop.in_drive_folder = AsyncMock(side_effect=[False, True])
        desktop.invoke = AsyncMock()
        desktop.ensure_legacy_destination = AsyncMock()
        desktop.controls = AsyncMock(return_value=[{"name": job["name"]}])
        desktop.wait_action = AsyncMock()

        await desktop.open_file_menu(job, "/known-folder", (), "HER-GF")

        desktop.invoke.assert_awaited_once_with("files")
        desktop.ensure_legacy_destination.assert_awaited_once_with(("HER-GF", "batch", "variant"),
                                                                  verified_folder="/known-folder")
        desktop.wait_action.assert_awaited_once_with("right", desktop.file_cell(job),
                                                    label="archive file in its drive folder")

    async def test_windows_archive_uses_exact_search_when_recent_navigation_is_unavailable(self):
        desktop = Desktop({})
        job = {"name": "package.tar", "relative": "batch/variant"}
        desktop.in_drive_folder = AsyncMock(return_value=False)
        desktop.ensure_legacy_destination = AsyncMock(side_effect=TransferError(
            "CLIENT_FOLDER_UNAVAILABLE", "Archive folder did not open"))
        desktop.invoke = AsyncMock(side_effect=[None, TransferError("CLIENT_CONTROL_MISSING", "Home unavailable")])
        desktop.call = AsyncMock()
        desktop.wait_action = AsyncMock()

        await desktop.open_file_menu(job, "/known-folder", (), "HER-GF")

        self.assertEqual(desktop.call.await_args_list,
                         [call("search"), call("type", value="package.tar"), call("enter")])
        desktop.wait_action.assert_awaited_once_with("right", desktop.file_cell(job), label="archive search result")

    async def test_windows_missing_archive_file_searches_in_verified_destination(self):
        desktop = Desktop({})
        job = {"name": "package.tar", "relative": "batch/variant"}
        desktop.in_drive_folder = AsyncMock(return_value=True)
        desktop.controls = AsyncMock(return_value=[])
        desktop.call = AsyncMock()
        desktop.wait_action = AsyncMock(side_effect=TransferError("CLIENT_CONTROL_MISSING", "Archive not visible"))
        desktop.act_on_legacy_scoped_item = AsyncMock()

        await desktop.open_file_menu(job, "/known/destination", (), "HER-GF")

        desktop.act_on_legacy_scoped_item.assert_awaited_once_with(
            "right", "package.tar", "variant", "archive file in its drive folder"
        )

    async def test_windows_existing_nested_archive_directory_checks_alternate_viewport(self):
        desktop = Desktop({})
        desktop.wait_legacy_directory = AsyncMock()
        desktop.controls = AsyncMock(side_effect=[[{"name": "batch"}], [], [], [{"name": "variant"}]])
        desktop.call = AsyncMock()
        desktop.wait_action = AsyncMock()

        await desktop.ensure_legacy_destination(("batch", "variant"))

        document = {"type": ["Document"]}
        self.assertEqual(desktop.call.await_args_list,
                         [call("scroll-files", document), call("scroll-files-back", document)])
        self.assertEqual(desktop.wait_legacy_directory.await_args_list,
                         [call(()), call(("batch",)), call(("batch", "variant"))])

    async def test_windows_browsing_failure_does_not_create_verified_parent(self):
        desktop = Desktop({})
        desktop.wait_legacy_directory = AsyncMock()
        desktop.legacy_folder_visible = AsyncMock(return_value=False)
        desktop.search_name = AsyncMock()
        desktop.wait_action = AsyncMock(side_effect=TransferError("CLIENT_CONTROL_MISSING", "Parent missing"))
        desktop.invoke = AsyncMock()

        with self.assertRaises(TransferError):
            await desktop.ensure_legacy_destination(("batch", "variant"), missing_index=1)

        desktop.invoke.assert_not_awaited()
        desktop.search_name.assert_awaited_once_with("batch")
        self.assertEqual(desktop.wait_action.await_args.kwargs["label"], "archive directory batch")

    async def test_windows_directory_search_verifies_known_parent_before_creation(self):
        desktop = Desktop({})
        desktop.wait_legacy_directory = AsyncMock()
        desktop.controls = AsyncMock(return_value=[])
        desktop.legacy_folder_visible = AsyncMock(return_value=False)
        desktop.search_name = AsyncMock()
        desktop.wait_action = AsyncMock()
        desktop.invoke = AsyncMock()

        await desktop.ensure_legacy_destination(("batch", "run"), missing_index=1, verified_folder="/id-batch")

        desktop.search_name.assert_awaited_once_with("batch")
        self.assertEqual(desktop.wait_legacy_directory.await_args_list,
                         [call(()), call(("batch",), expected_ids=("id",))])
        desktop.invoke.assert_awaited_once_with("new_folder")

    async def test_windows_directory_search_skips_ambiguous_names_using_verified_ancestor(self):
        desktop = Desktop({})
        desktop.search_name = AsyncMock()
        desktop.open_legacy_search_folder = AsyncMock(side_effect=[
            TransferError("CLIENT_CONTROL_AMBIGUOUS", "Several rows"),
            TransferError("CLIENT_CONTROL_AMBIGUOUS", "Several rows"), None,
        ])
        desktop.wait_legacy_directory = AsyncMock()
        names = ("HER-GF", "batch", "EXP19", "scenes", "cut_roasted_beef")
        ids = ("project", "batch", "family", "scenes", "scene")

        reached = await desktop.search_verified_ancestor(names, ids, 1)

        self.assertEqual(reached, 3)
        self.assertEqual(desktop.search_name.await_args_list, [call("cut_roasted_beef"), call("scenes"), call("EXP19")])
        desktop.wait_legacy_directory.assert_awaited_once_with(names[:3], expected_ids=ids[:3])

    async def test_windows_directory_search_resolves_matching_row_location(self):
        desktop = Desktop({})
        desktop.legacy_folder_visible = AsyncMock(return_value=True)
        desktop.wait_action = AsyncMock(side_effect=[TransferError("CLIENT_CONTROL_AMBIGUOUS", "Several rows"), None])
        cell = desktop.file_cell({"name": "scenes"})

        await desktop.open_legacy_search_folder("scenes", "EXP19_multiview_training")

        self.assertEqual(desktop.wait_action.await_args_list, [
            call("open", cell, label="archive directory scenes"),
            call("open", cell | {"location": "EXP19_multiview_training"}, label="archive directory scenes"),
        ])

    async def test_windows_unseen_child_searches_only_within_the_verified_parent(self):
        desktop = Desktop({})
        desktop.wait_legacy_directory = AsyncMock()
        desktop.legacy_folder_visible = AsyncMock(return_value=True)
        desktop.controls = AsyncMock(side_effect=[[{"name": "batch"}], []])
        desktop.wait_action = AsyncMock()
        desktop.act_on_legacy_scoped_item = AsyncMock()

        await desktop.ensure_legacy_destination(("batch", "scenes"), verified_folder="/batchid-batch/sceneid-scenes")

        self.assertEqual(desktop.wait_legacy_directory.await_args_list, [
            call(()), call(("batch",), expected_ids=("batchid",)),
            call(("batch", "scenes"), expected_ids=("batchid", "sceneid")),
        ])
        desktop.act_on_legacy_scoped_item.assert_awaited_once_with("open", "scenes", "batch", "archive directory scenes")

    async def test_windows_click_without_verified_url_falls_back_to_verified_ancestor(self):
        desktop = Desktop({})
        names = ("HER-GF", "batch", "EXP16")
        ids = ("root", "batchid", "familyid")
        desktop.controls = AsyncMock(return_value=[{}])
        desktop.wait_action = AsyncMock()
        desktop.wait_legacy_directory = AsyncMock(side_effect=[None, None, TransferError(
            "CLIENT_FOLDER_UNAVAILABLE", "The clicked directory never opened")])
        desktop.search_verified_ancestor = AsyncMock(return_value=len(names))

        await desktop.ensure_legacy_destination(names, verified_folder="/root-HER-GF/batchid-batch/familyid-EXP16")

        desktop.search_verified_ancestor.assert_awaited_once_with(names, ids, 1)
        self.assertEqual(desktop.wait_legacy_directory.await_args_list[-1],
                         call(names[:2], expected_ids=ids[:2]))

    async def test_windows_parent_scope_waits_for_a_unique_search_result(self):
        desktop = Desktop({})
        desktop.search_name = AsyncMock()
        desktop.invoke = AsyncMock()
        desktop.wait_action = AsyncMock()
        results = iter([[{"name": "scenes"}, {"name": "scenes"}], [{"name": "scenes"}]])

        async def read_results(_):
            desktop.changed.set()
            return next(results)

        desktop.controls = read_results
        await desktop.act_on_legacy_scoped_item("open", "scenes", "EXP19_multiview_training", "archive directory scenes")

        desktop.search_name.assert_awaited_once_with("scenes")
        desktop.invoke.assert_awaited_once_with({"name": "「 EXP19_multiview_training 」", "type": ["MenuItem"]})
        desktop.wait_action.assert_awaited_once_with("open", desktop.file_cell({"name": "scenes"}),
                                                    label="archive directory scenes")

    async def test_windows_parent_scope_falls_back_to_clicking_the_same_menu_item(self):
        desktop = Desktop({})
        desktop.search_name = AsyncMock()
        desktop.invoke = AsyncMock(side_effect=TransferError("CLIENT_UI_ERROR", "Cannot invoke menu"))
        desktop.controls = AsyncMock(return_value=[{"name": "cut_roasted_beef"}])
        desktop.wait_action = AsyncMock()
        scope = {"name": "「 scenes 」", "type": ["MenuItem"]}

        await desktop.act_on_legacy_scoped_item("open", "cut_roasted_beef", "scenes", "archive folder")

        self.assertEqual(desktop.wait_action.await_args_list, [
            call("click", scope, label="verified Quark search scope"),
            call("open", desktop.file_cell({"name": "cut_roasted_beef"}), label="archive folder"),
        ])

    async def test_windows_creates_the_folder_confirmed_missing_by_autopanel(self):
        desktop = Desktop({})
        desktop.wait_legacy_directory = AsyncMock()
        desktop.legacy_folder_visible = AsyncMock(side_effect=[True, False])
        desktop.wait_action = AsyncMock()
        desktop.invoke = AsyncMock()

        await desktop.ensure_legacy_destination(("batch", "variant"), missing_index=1)

        desktop.invoke.assert_awaited_once_with("new_folder")
        self.assertIn(call("name-new-folder", {"type": ["Edit"]}, value="variant"),
                      desktop.wait_action.await_args_list)
        self.assertEqual(desktop.wait_legacy_directory.await_args_list,
                         [call(()), call(("batch",))])

    async def test_windows_download_waits_for_staging_when_task_view_fails(self):
        from unittest.mock import patch

        desktop = Desktop({})
        desktop.open_client = AsyncMock()
        desktop.require_login = AsyncMock()
        desktop.call = AsyncMock()
        desktop.recover_download = AsyncMock(return_value="active")

        async def describe_task(job):
            desktop.changed.set()
            raise TransferError("CLIENT_UI_ERROR", "Transfer view unavailable")

        desktop.task = AsyncMock(side_effect=describe_task)
        with patch("windows.staging_ready", side_effect=[False, True]):
            await desktop.download(self.job, "HER-GF", self.staged, True, None, None, 1)

        desktop.task.assert_awaited_once_with(self.job)
        desktop.call.assert_awaited_with("watch", path="")

    async def test_windows_download_tab_reuses_the_open_transfer_view(self):
        active_tab = {"name": "正在下载", "type": ["Text"]}
        for visible in ([], [{"name": "正在下载"}]):
            with self.subTest(transfer_view_open=bool(visible)):
                desktop = Desktop({})
                desktop.controls = AsyncMock(return_value=visible)
                desktop.invoke = AsyncMock()

                await desktop.active_view()

                desktop.controls.assert_awaited_once_with(active_tab)
                expected = [call(active_tab)] if visible else [call("transfer"), call(active_tab)]
                self.assertEqual(desktop.invoke.await_args_list, expected)

    def setUp(self):
        import hashlib

        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.final = self.root / "archive" / "package.tar"
        self.final.parent.mkdir()
        self.staged = self.root / "stage" / "package.tar"
        self.staged.parent.mkdir()
        self.data = b"complete"
        self.staged.write_bytes(self.data)
        self.job = dict(id="a" * 64, name=self.final.name, relative="", archive_key=self.final.name,
                        size=len(self.data), sha256=hashlib.sha256(self.data).hexdigest(), submitted_at=0)

    async def test_finalize_is_idempotent_and_no_overwrite(self):
        finalize(self.final, self.staged, self.job, None)
        self.assertEqual(self.final.read_bytes(), self.data)
        self.assertFalse(self.staged.exists())
        finalize(self.final, self.staged, self.job, None)
        self.final.write_bytes(b"existing")
        with self.assertRaisesRegex(TransferError, "different content"):
            finalize(self.final, self.staged, self.job, None)
        self.assertEqual(self.final.read_bytes(), b"existing")

    async def test_reject_staged_hash_mismatch(self):
        self.staged.write_bytes(b"corrupt!")
        with self.assertRaisesRegex(TransferError, "did not match"):
            finalize(self.final, self.staged, self.job, None)
        self.assertFalse(self.final.exists())

    @unittest.skipUnless(os.name == "nt", "Windows sharing semantics")
    async def test_preallocated_file_is_not_ready_while_writer_is_open(self):
        with self.staged.open("ab"):
            self.assertFalse(staging_ready(self.staged, len(self.data)))
        self.assertTrue(staging_ready(self.staged, len(self.data)))

    async def test_existing_archive_after_crash_commits_without_resubmission(self):
        from unittest.mock import patch
        queue = Queue(self.root / "state" / "queue.sqlite3")
        queue.add(self.job, "download_intent")
        self.final.write_bytes(self.data)
        desktop = AsyncMock()
        worker = Worker({}, self.root, queue)
        with patch("worker.job_paths", return_value=(self.final, self.staged)):
            await worker.download(desktop, self.job, "download_intent")
        desktop.download.assert_not_called()
        self.assertTrue(worker.receipt_wake.is_set())
        self.assertEqual(queue.one(self.job["id"])["stage"], "committed")

    async def test_two_workers_reject_cross_source_archive_collision(self):
        one = Queue(self.root / 'one.sqlite3')
        two = Queue(self.root / 'two.sqlite3')
        shared = asyncio.Lock()
        first = Worker({}, self.root, one, client_lock=shared, peers=(two,))
        second = Worker({}, self.root, two, client_lock=shared, peers=(one,))
        first.register_job(self.job)
        first.register_job(self.job)
        with self.assertRaisesRegex(TransferError, 'different instance'):
            second.register_job(dict(self.job, id='b' * 64))
        second.register_job(dict(self.job, id='c' * 64, archive_key='other.tar'))
        self.assertIs(first.client_lock, second.client_lock)
        self.assertEqual(len(one.rows()), 1)
        self.assertEqual(len(two.rows()), 1)


if __name__ == "__main__":
    unittest.main()
