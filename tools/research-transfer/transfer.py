"""CLI for AutoDL, Quark Drive and Windows archive transfers."""

import argparse
import asyncio
import contextlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path, PurePosixPath

from transfer_core import IDENTIFIER, Queue, TransferError, components


def parser():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--config", type=Path)
    cli.add_argument("--instance", default="autodl_research")
    cli.add_argument("--cloud-state", default="~/.local/state/research-transfer")
    cli.add_argument("--cloud-scratch", type=Path)
    cli.add_argument("--cloud-source-root", type=Path, help=argparse.SUPPRESS)
    commands = cli.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init", help="write Windows instance configuration")
    init.add_argument("--autopanel-url")
    init.add_argument("--console-instance")
    init.add_argument("--ssh-host", default="autodl_research")
    init.add_argument("--cloud-script", required=True)
    init.add_argument("--cloud-python", default="python3")
    init.add_argument("--drive-root", required=True)
    init.add_argument("--archive-mode", choices=["dual", "drive"], default="dual")
    init.add_argument("--archive-root", type=Path, default=Path(r"G:\HER-GF"))
    init.add_argument("--staging-root", type=Path, default=Path(r"G:\.research-transfer-staging"))
    init.add_argument("--panel-account", default="夸克网盘")
    init.add_argument("--panel-password-file", type=Path, help="local single-line AutoPanel password file")
    init.add_argument("--quark-client", type=Path, help="path to the independent Quark Drive executable")
    auth = commands.add_parser("auth", help="authorize this instance through the interactive desktop")
    auth.add_argument("--target", choices=["all", "panel", "client", "console"], default="all")
    auth.add_argument("--renew", action="store_true")
    auth.add_argument("--password-file", type=Path, help="reopen AutoPanel from the instance page and unlock it")
    doctor = commands.add_parser("doctor", help="check configuration, disk, SSH and desktop prerequisites")
    doctor.add_argument("--ui", action="store_true", help="also open the configured AutoPanel and Quark windows")
    doctor.add_argument("--panel", action="store_true", help="verify the AutoPanel drive connection without opening Quark")
    submission_args(commands.add_parser("submit", help="submit cloud files from Windows"))
    for name, help_text in (("worker", "run the transfer coordinator"),
                            ("install-worker", "register the current user's logon task")):
        commands.add_parser(name, help=help_text).add_argument("--peer-config", type=Path, action="append", default=[])
    commands.add_parser("deploy-cloud", help="install the cloud queue modules using the configured SSH alias")
    status = commands.add_parser("status")
    status.add_argument("id", nargs="?", type=job_id)
    status.add_argument("--cloud", action="store_true", dest="remote_status")
    commands.add_parser("retry").add_argument("id", nargs="?", type=job_id)
    cloud = commands.add_parser("cloud", help="AutoDL-side commands")
    actions = cloud.add_subparsers(dest="command", required=True)
    cloud.set_defaults(cloud=True)
    submission_args(actions.add_parser("submit"), stdin=True)
    actions.add_parser("status").add_argument("id", nargs="?", type=job_id)
    actions.add_parser("check-source").add_argument("id", type=job_id)
    actions.add_parser("readback-dir").add_argument("id", type=job_id)
    actions.add_parser("verify-readback").add_argument("id", type=job_id)
    actions.add_parser("bridge")
    actions.add_parser("capabilities")
    return cli


def job_id(value):
    if not IDENTIFIER.fullmatch(value):
        raise argparse.ArgumentTypeError("expected a 64-character transfer ID")
    return value


def submission_args(command, stdin=False):
    source = command.add_mutually_exclusive_group(required=True)
    source.add_argument("--source", help="absolute Linux path of a sealed file")
    source.add_argument("--manifest", type=Path, help="JSON array of submission records")
    if stdin:
        source.add_argument("--stdin", action="store_true", help=argparse.SUPPRESS)
    command.add_argument("--relative", default="", help="archive directory relative to both archive roots")
    command.add_argument("--disposable", action="store_true", help="reclaim a registered cloud temporary package on receipt")


def print_json(value):
    print(json.dumps(value, ensure_ascii=True, indent=2))


def config_path(args):
    if args.config:
        return args.config.expanduser().resolve()
    app_data = os.environ.get("LOCALAPPDATA")
    if not app_data:
        raise TransferError("WINDOWS_REQUIRED", "The Windows commands require LOCALAPPDATA.")
    return Path(app_data) / "ResearchTransfer" / "config.json"


@contextlib.contextmanager
def worker_lock(state):
    import msvcrt
    with (state / "worker.lock").open("ab") as stream:
        stream.seek(0)
        try:
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            raise TransferError("WORKER_RUNNING", "A worker or interactive auth already owns this configuration.") from None
        try:
            yield
        finally:
            stream.seek(0)
            msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)


def initialize(path, args):
    from browser import validate_panel_entry
    from windows import volume_id

    if not args.autopanel_url and not args.console_instance:
        raise TransferError("MISSING_PANEL_ENTRY", "Configure an AutoDL console instance or a direct AutoPanel URL.")
    if args.autopanel_url:
        validate_panel_entry(args.autopanel_url)
    if not PurePosixPath(args.cloud_script).is_absolute():
        raise TransferError("INVALID_PATH", "cloud_script must be an absolute Linux path.")
    components(args.drive_root)
    config = {
        "instance": args.instance, "ssh_host": args.ssh_host, "cloud_script": args.cloud_script,
        "cloud_python": args.cloud_python,
        "cloud_state": args.cloud_state, "drive_root": args.drive_root,
        "archive_mode": args.archive_mode, "panel_account": args.panel_account,
    }
    if args.archive_mode == "dual":
        archive = args.archive_root.resolve(strict=True)
        if not archive.is_dir():
            raise TransferError("INVALID_ARCHIVE_ROOT", "The archive root must be an existing directory.")
        config.update(archive_root=str(archive), volume_id=volume_id(archive),
                      staging_root=str(args.staging_root.resolve()))
    elif not args.console_instance or args.cloud_scratch is None:
        raise TransferError("DRIVE_BINDING", "Netdisk mode requires --console-instance and --cloud-scratch.")
    if args.cloud_scratch:
        config["cloud_scratch"] = args.cloud_scratch.as_posix()
    if args.autopanel_url:
        config["autopanel_url"] = args.autopanel_url
    if args.console_instance:
        config["console_instance"] = args.console_instance
    if args.panel_password_file:
        if not args.autopanel_url or not args.autopanel_url.startswith("https://"):
            raise TransferError("PANEL_ORIGIN_REQUIRED", "Bind the instance's trusted HTTPS AutoPanel origin first.")
        config["panel_password_file"] = str(args.panel_password_file.expanduser().resolve())
    if args.quark_client:
        executable = args.quark_client.resolve(strict=True)
        if not executable.is_file() or executable.suffix.lower() != ".exe":
            raise TransferError("INVALID_CLIENT", "Expected an installed Quark Drive executable.")
        config["client_ui"] = {"launch_command": [str(executable), "--force-renderer-accessibility=complete"]}
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as stream:
        json.dump(config, stream, indent=2, ensure_ascii=False)
    print_json({"config": str(path)})


async def check_panel(config, state):
    from browser import AutoPanel

    try:
        async with AutoPanel(config, state) as panel:
            await panel.account_root()
            return 'ready'
    except TransferError as error:
        return error.code
    except Exception:
        return 'PANEL_UI_UNAVAILABLE'


async def check_ui(config, state):
    from windows import Desktop

    results = {}
    async with Desktop(config) as desktop:
        results["interactive_desktop"] = await desktop.ready()
        try:
            results["client_window"] = (await desktop.open_client())["type"]
            await desktop.require_login()
            results["client_files_control"] = len(await desktop.controls(desktop.settings["files"]))
            results["client_transfer_control"] = len(await desktop.controls(desktop.settings["transfer"]))
        except TransferError as error:
            results["client"] = error.code
    results['panel'] = await check_panel(config, state)
    return results


def doctor(config, state, ui, panel=False):
    import importlib.util
    import shutil
    from windows import storage
    from worker import run_cloud

    checks = {"playwright": importlib.util.find_spec("playwright") is not None,
              "ssh_executable": shutil.which("ssh") is not None}
    drive = config.get("archive_mode") == "drive"
    if not drive:
        try:
            final, _ = storage(config)
            checks["archive_volume"] = "ready"
            checks["free_bytes"] = shutil.disk_usage(final).free
        except (TransferError, OSError) as error:
            checks["archive_volume"] = error.code if isinstance(error, TransferError) else "VOLUME_UNAVAILABLE"
    try:
        run_cloud(config, "status")
        checks["cloud_queue"] = "ready"
    except TransferError as error:
        checks["cloud_queue"] = error.code
    if ui or panel:
        with worker_lock(state):
            if ui and not drive:
                checks.update(asyncio.run(check_ui(config, state)))
            else:
                checks['panel'] = asyncio.run(check_panel(config, state))
    print_json(checks)


def install_worker(path, peers=()):
    script = Path(__file__).resolve()
    argv = ["-B", str(script), "--config", str(path), "worker"]
    for peer in peers:
        argv.extend(["--peer-config", str(peer)])
    arguments = subprocess.list2cmdline(argv)
    pythonw = Path(sys.executable).with_name("pythonw.exe")
    safe_exe = str(pythonw if pythonw.is_file() else sys.executable).replace("'", "''")
    safe_args = arguments.replace("'", "''")
    schedule = ("$ErrorActionPreference='Stop'; "
                "$identity=[Security.Principal.WindowsIdentity]::GetCurrent().Name; "
                f"$action=New-ScheduledTaskAction -Execute '{safe_exe}' -Argument '{safe_args}'; "
                "$trigger=New-ScheduledTaskTrigger -AtLogOn -User $identity; "
                "$principal=New-ScheduledTaskPrincipal -UserId $identity -LogonType Interactive; "
                "$settings=New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -RestartCount 3 "
                "-RestartInterval (New-TimeSpan -Minutes 1) -ExecutionTimeLimit ([TimeSpan]::Zero) "
                "-AllowStartIfOnBatteries -DontStopIfGoingOnBatteries; "
                "if ((Get-ScheduledTask -TaskName 'ResearchTransfer' -ErrorAction SilentlyContinue).State -eq 'Running') "
                "{ Stop-ScheduledTask -TaskName 'ResearchTransfer' }; "
                "Register-ScheduledTask -TaskName 'ResearchTransfer' -Action $action -Trigger $trigger "
                "-Principal $principal -Settings $settings -Force | Out-Null; "
                "Start-ScheduledTask -TaskName 'ResearchTransfer'")
    try:
        subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", schedule], check=True)
    except subprocess.CalledProcessError:
        raise TransferError("TASK_INSTALL_FAILED", "Could not register the interactive Windows task.") from None
    print_json({"task": "ResearchTransfer", "state": "started"})


def deploy_cloud(config):
    import base64
    import shlex
    from worker import command_error, ssh_command

    if config.get("ssh_identity"):
        raise TransferError("SSH_COMMAND_DENIED", "Deploy through the existing administrative SSH connection.")
    script_path = PurePosixPath(config["cloud_script"])
    if script_path.name != "transfer.py" or str(script_path.parent) in {"/", "/root", "/home"}:
        raise TransferError("INVALID_PATH", "Use transfer.py in a dedicated cloud installation directory.")
    directory = shlex.quote(str(script_path.parent))
    script = ("import base64,json,os,pathlib,sys\n"
              "root=pathlib.Path(sys.argv[1]); root.mkdir(parents=True,exist_ok=True,mode=0o700)\n"
              "for name, data in json.load(sys.stdin).items():\n"
              "    target=root/name; temp=root/(name+'.'+str(os.getpid())+'.new')\n"
              "    try:\n"
              "        with temp.open('xb') as stream: stream.write(base64.b64decode(data))\n"
              "        os.replace(temp,target)\n"
              "    finally: temp.unlink(missing_ok=True)\n")
    python = shlex.quote(config.get("cloud_python", "python3"))
    cmd = ssh_command(config, "status")[:-1] + [f"{python} -c {shlex.quote(script)} {directory}"]
    modules = {name: base64.b64encode(Path(__file__).with_name(name).read_bytes()).decode()
               for name in ("transfer.py", "transfer_core.py", "cloud.py", "ssh_entry.py")}
    result = subprocess.run(cmd, input=json.dumps(modules), encoding="utf-8", capture_output=True)
    if result.returncode:
        raise command_error(result.stderr)
    print_json({"cloud_script": str(script_path)})


def coordinator_peer(path, config, peer):
    peer = peer.expanduser().resolve()
    other = json.loads(peer.read_text(encoding="utf-8-sig"))
    if (path.parent == peer.parent or config["instance"] == other["instance"]
            or config["ssh_host"] == other["ssh_host"]):
        raise TransferError("DUPLICATE_INSTANCE", "Use independent instance and runtime configurations.")
    mode = config.get("archive_mode", "dual")
    if (mode != other.get("archive_mode", "dual") or config["drive_root"] != other["drive_root"] or
            mode == "dual" and (Path(config["archive_root"]).resolve() != Path(other["archive_root"]).resolve()
                               or config.get("client_ui", {}) != other.get("client_ui", {}))):
        raise TransferError("ARCHIVE_CONFIG_MISMATCH", "The coordinator requires shared archive roots and Quark client settings.")
    return peer, other


def coordinator_sources(path, config, peers):
    if len(peers) > 9:
        raise TransferError("TOO_MANY_SOURCES", "Use at most ten transfer sources.")
    sources = [(path, config)]
    for peer in peers:
        source, other = coordinator_peer(path, config, peer)
        if any(source.parent == existing.parent or other["instance"] == settings["instance"] or
               other["ssh_host"] == settings["ssh_host"] for existing, settings in sources):
            raise TransferError("DUPLICATE_INSTANCE", "Use independent instance and runtime configurations.")
        sources.append((source, other))
    return sources


def windows_dispatch(args, path):
    from worker import Worker, run_cloud, run_coordinator
    from windows import Desktop

    if args.command == "init":
        initialize(path, args)
        return
    config = json.loads(path.read_text(encoding="utf-8-sig"))
    state = path.parent / "runtime"
    state.mkdir(parents=True, exist_ok=True)
    queue = Queue(state / "queue.sqlite3")
    if args.command == "submit":
        records = (json.loads(args.manifest.read_text(encoding="utf-8-sig")) if args.manifest else
                   [{"source": args.source, "relative": args.relative, "disposable": args.disposable}])
        print_json(run_cloud(config, "submit", "--stdin", records=records))
    elif args.command == "status":
        remote = args.remote_status or (args.id and not queue.rows(args.id))
        jobs = (run_cloud(config, "status", *([args.id] if args.id else []))
                if remote else queue.status(args.id))
        print_json({"jobs": jobs, "ssh": queue.state("ssh"), "auth": queue.state("auth_result"),
                    "conflict": queue.state("conflict")})
    elif args.command == "retry":
        if args.id:
            row = queue.one(args.id)
            if row["stage"] == "downloaded" and row["error"] == "LOCAL_HASH_MISMATCH":
                from windows import job_paths

                _, staged = job_paths(config, json.loads(row["job"]))
                if staged.is_file() and not staged.is_symlink():
                    staged.unlink()
                queue.transition(args.id, "drive_ready")
                (state / "worker.wake").touch()
                print_json({"retried": 1})
                return
        print_json({"retried": queue.retry(args.id)})
        (state / "worker.wake").touch()
    elif args.command == "worker":
        with contextlib.ExitStack() as stack:
            instances = []
            for source, settings in coordinator_sources(path, config, args.peer_config):
                runtime = source.parent / "runtime"
                runtime.mkdir(parents=True, exist_ok=True)
                stack.enter_context(worker_lock(runtime))
                instances.append((settings, runtime, Queue(runtime / "queue.sqlite3")))
            asyncio.run(run_coordinator(instances))
    elif args.command == "auth":
        drive = config.get("archive_mode") == "drive"
        if drive and args.target == "client":
            raise TransferError("INVALID_AUTH_TARGET", "Netdisk mode uses only the AutoPanel browser.")
        request = {"target": "panel" if drive and args.target == "all" else args.target, "renew": args.renew}
        if args.password_file:
            if args.target not in {"all", "panel"}:
                raise TransferError("INVALID_AUTH_TARGET", "Use --password-file with the AutoPanel authentication target.")
            request["password_file"] = str(args.password_file.expanduser().resolve())
        try:
            with worker_lock(state):
                async def authenticate():
                    worker = Worker(config, state, queue)
                    try:
                        if drive:
                            await worker.authenticate(None, request)
                        else:
                            async with Desktop(config) as desktop:
                                await worker.authenticate(desktop, request)
                    finally:
                        if worker.panel:
                            await worker.panel.__aexit__()
                asyncio.run(authenticate())
                print_json(queue.state("auth_result"))
        except TransferError as error:
            if error.code != "WORKER_RUNNING":
                raise
            queue.put_state("auth_request", request)
            (state / "worker.wake").touch()
            print_json({"auth": "requested", "target": args.target})
    elif args.command == "doctor":
        doctor(config, state, args.ui, args.panel)
    elif args.command == "install-worker":
        sources = coordinator_sources(path, config, args.peer_config)
        install_worker(path, [source for source, _ in sources[1:]])
    elif args.command == "deploy-cloud":
        deploy_cloud(config)


def main():
    args = parser().parse_args()
    try:
        if getattr(args, "cloud", False):
            from cloud import dispatch

            dispatch(args, args.instance, args.cloud_state, args.cloud_scratch, args.cloud_source_root)
        else:
            if os.name != "nt":
                raise TransferError("WINDOWS_REQUIRED", "Use a cloud subcommand on AutoDL.")
            windows_dispatch(args, config_path(args))
        return 0
    except TransferError as error:
        print(json.dumps({"error": error.code, "detail": str(error)}), file=sys.stderr)
    except (ValueError, KeyError, TypeError) as error:
        print(json.dumps({"error": "INVALID_CONFIGURATION", "detail": type(error).__name__}), file=sys.stderr)
    except OSError as error:
        print(json.dumps({"error": "SYSTEM_ERROR", "detail": error.strerror or type(error).__name__}), file=sys.stderr)
    except KeyboardInterrupt:
        return 130
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
