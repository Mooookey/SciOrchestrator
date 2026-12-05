"""AutoDL-side queue. Run as the same account that owns the archive inputs."""

import ctypes
import json
import os
import selectors
import shutil
import struct
import sys
from contextlib import contextmanager
from pathlib import Path

from transfer_core import Queue, TransferError, clean_source, components, fingerprint, hash_file, make_job


def write_message(stream, data):
    stream.write(json.dumps(data, ensure_ascii=True, separators=(",", ":")) + "\n")
    stream.flush()


def submit(queue, instance, records, scratch, source_root=None):
    jobs = []
    for record in records:
        source = record["source"]
        if source_root is not None:
            requested = Path(source)
            if not requested.is_absolute() or source_root not in requested.resolve().parents:
                raise TransferError("SSH_SOURCE_OUTSIDE_ROOT", "The transfer key only accepts files on the configured data disk.")
        try:
            job = make_job(instance, source, record.get("relative", ""),
                           record.get("disposable", False), scratch)
        except FileNotFoundError:
            for row in queue.rows():
                previous = json.loads(row["job"])
                if (row["cleanup"] in {"removed", "already_absent"}
                    and previous["source"] == record["source"]
                    and previous["relative"] == "/".join(components(record.get("relative", "")))):
                    jobs.append(previous["id"])
                    break
            else:
                raise
            continue
        if record.get("mode") == "drive":
            job["mode"] = "drive"
        queue.add(job, "queued", exclusive_source=True)
        jobs.append(job["id"])
    return jobs


def source_present(queue, job_id):
    job = json.loads(queue.one(job_id)["job"])
    try:
        matches = fingerprint(Path(job["source"]).lstat()) == job["identity"]
    except FileNotFoundError:
        matches = False
    if not matches:
        raise TransferError("SOURCE_CHANGED", "The submitted cloud file is missing or has changed.")


def acknowledge(queue, scratch, receipt):
    row = queue.one(receipt["id"])
    job = json.loads(row["job"])
    if job["sha256"] != receipt["sha256"] or job["size"] != receipt["size"]:
        raise TransferError("RECEIPT_MISMATCH", "Receipt does not match the submitted file.")
    if job.get("mode") == "drive" and not queue.state("readback:" + job["id"]):
        raise TransferError("READBACK_REQUIRED", "The source has not verified the netdisk copy.")
    if row["stage"] == "queued":
        queue.transition(job["id"], "received")
    cleanup = row["cleanup"]
    if job.get("mode") == "drive":
        cleanup = "retained_for_release"
        queue.update(job["id"], cleanup=cleanup)
    elif cleanup in {None, "cleanup_blocked"}:
        try:
            cleanup = clean_source(job, scratch)
        except TransferError:
            cleanup = "cleanup_blocked"
        queue.update(job["id"], cleanup=cleanup)
    return {"type": "ack", "id": job["id"], "cleanup": cleanup}


def readback(queue, scratch, job_id, verify):
    job = json.loads(queue.one(job_id)["job"])
    if job.get("mode") != "drive" or scratch is None:
        raise TransferError("INVALID_JOB", "Readback requires a netdisk-only job and an outbox.")
    root = scratch.resolve(strict=True)
    if root != scratch or root not in Path(job["source"]).parents:
        raise TransferError("INVALID_SCRATCH", "Readback must stay inside the source outbox.")
    directory = root / ".readback" / job_id
    if directory.resolve() != directory:
        raise TransferError("INVALID_SCRATCH", "Readback directory must not be a symlink.")
    file = directory / job["name"]
    marker = "readback:" + job_id
    verified = queue.state(marker)
    if not verify:
        if not file.exists() and not verified and shutil.disk_usage(root).free < job["size"]:
            raise TransferError("READBACK_SPACE", "The source needs space for a readback copy.")
        if not verified:
            directory.mkdir(parents=True, exist_ok=True)
        return {"directory": str(directory), "present": file.is_file(), "verified": bool(verified)}
    if not verified:
        if not file.is_file() or file.is_symlink() or file.stat().st_size != job["size"]:
            raise TransferError("READBACK_INCOMPLETE", "The readback file is missing or incomplete.")
        digest, identity = hash_file(file, no_follow=True)
        if digest != job["sha256"]:
            if fingerprint(file.lstat()) == identity:
                file.unlink()
            raise TransferError("READBACK_HASH_MISMATCH", "The netdisk copy differs from the source package.")
        verified = {"sha256": digest, "size": identity[2]}
        queue.put_state(marker, verified)
    if file.is_file() and not file.is_symlink():
        file.unlink()
    if directory.is_dir():
        directory.rmdir()
    return verified


@contextmanager
def queue_events(directory):
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
    if fd < 0:
        raise OSError(ctypes.get_errno(), "inotify initialization failed")
    try:
        flags = 0x00000200  # DELETE, from SQLite's committed rollback journal
        if libc.inotify_add_watch(fd, os.fsencode(directory), flags) < 0:
            raise OSError(ctypes.get_errno(), "inotify watch failed")
        yield fd
    finally:
        os.close(fd)


def changed(data, journal):
    header = struct.Struct("iIII")
    offset = 0
    while offset < len(data):
        _, mask, _, length = header.unpack_from(data, offset)
        offset += header.size
        name = data[offset:offset + length].split(b"\0", 1)[0]
        if mask & 0x00004000 or name == journal:  # queue overflow also triggers reconciliation
            return True
        offset += length
    return False


def bridge(queue, instance, scratch):
    # Install the watch before enumerating, so commits during startup also wake the bridge.
    seen = set()

    def announce():
        for row in queue.rows():
            if row["stage"] == "queued" and row["id"] not in seen:
                write_message(sys.stdout, {"type": "job", "job": json.loads(row["job"])})
                seen.add(row["id"])

    with queue_events(queue.path.parent) as file_events, selectors.DefaultSelector() as events:
        events.register(file_events, selectors.EVENT_READ, "queue")
        events.register(sys.stdin.fileno(), selectors.EVENT_READ, "input")
        write_message(sys.stdout, {"type": "hello", "protocol": 1, "instance": instance})
        announce()
        pending = b""
        while True:
            for key, _ in events.select():
                if key.data == "queue":
                    if changed(os.read(file_events, 65536), os.fsencode(queue.path.name + "-journal")):
                        announce()
                    continue
                chunk = os.read(sys.stdin.fileno(), 65536)
                if not chunk:
                    return
                pending += chunk
                lines = pending.split(b"\n")
                pending = lines.pop()
                if len(pending) > 65536:
                    raise TransferError("INVALID_RECEIPT", "Receipt exceeds the protocol limit.")
                for line in lines:
                    record = json.loads(line)
                    if record.get("type") != "receipt":
                        raise TransferError("INVALID_RECEIPT", "Expected a verification receipt.")
                    write_message(sys.stdout, acknowledge(queue, scratch, record))


def dispatch(args, instance, directory, scratch, source_root=None):
    queue = Queue(Path(directory).expanduser() / "queue.sqlite3")
    if args.command == "submit":
        if args.stdin:
            records = json.load(sys.stdin)
        elif args.manifest:
            records = json.loads(Path(args.manifest).read_text(encoding="utf-8-sig"))
        else:
            records = [{"source": args.source, "relative": args.relative, "disposable": args.disposable}]
        if not isinstance(records, list) or not records or any(not isinstance(record, dict) for record in records):
            raise TransferError("INVALID_JOB", "Expected a nonempty array of submission records.")
        root = source_root.resolve(strict=True) if source_root else None
        print(json.dumps(submit(queue, instance, records, scratch, root)))
    elif args.command == "status":
        print(json.dumps(queue.status(args.id), ensure_ascii=True))
    elif args.command == "check-source":
        source_present(queue, args.id)
    elif args.command in {"readback-dir", "verify-readback"}:
        print(json.dumps(readback(queue, scratch, args.id, args.command == "verify-readback")))
    elif args.command == "bridge":
        bridge(queue, instance, scratch)
    elif args.command == "capabilities":
        print(json.dumps({"instance": instance, "netdisk_readback": True}))
