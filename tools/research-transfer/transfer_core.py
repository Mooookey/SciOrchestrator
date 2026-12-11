"""Queue records, archive identities and verification shared by both hosts."""

import hashlib
import json
import os
import re
import sqlite3
import stat
import time
from contextlib import contextmanager
from pathlib import Path, PurePosixPath

CHUNK = 4 * 1024 * 1024
INVALID = re.compile(r'[<>:"/\\|?*\x00-\x1f]')
IDENTIFIER = re.compile(r"[a-f0-9]{64}\Z")
RESERVED = re.compile(r"(?:CON|PRN|AUX|NUL|COM[1-9¹²³]|LPT[1-9¹²³]|CONIN\$|CONOUT\$)\Z", re.I)


class TransferError(RuntimeError):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def components(value):
    if not isinstance(value, str):
        raise TransferError("INVALID_PATH", "Archive directory must be text.")
    if value in ("", "."):
        return ()
    parts = value.split("/")
    for part in parts:
        validate_name(part)
    return tuple(parts)


def validate_name(name):
    if (
        not name
        or name.endswith((".", " "))
        or INVALID.search(name)
        or RESERVED.fullmatch(name.split(".", 1)[0].rstrip())
        or len(name.encode("utf-16-le")) > 510
    ):
        raise TransferError("INVALID_PATH", "Invalid Windows archive path component.")
    return name


def archive_path(root, *parts):
    root = root.resolve(strict=True)
    candidate = root.joinpath(*parts)
    if root in candidate.resolve().parents:
        return candidate
    raise TransferError("INVALID_PATH", "Archive path resolves outside its configured root.")


def fingerprint(info):
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]


def hash_file(path, report=None, no_follow=False):
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0)
    if no_follow:
        flags |= os.O_NOFOLLOW | os.O_NONBLOCK
    digest = hashlib.sha256()
    total = 0
    path_before = path.lstat()
    with os.fdopen(os.open(path, flags), "rb") as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode):
            raise TransferError("INVALID_FILE", "Expected a regular file.")
        while chunk := stream.read(CHUNK):
            digest.update(chunk)
            total += len(chunk)
            if report:
                report(total)
        after = os.fstat(stream.fileno())
        path_after = path.lstat()
    # Windows fstat and lstat can differ in file index and timestamp precision.
    if (fingerprint(before) != fingerprint(after) or fingerprint(path_before) != fingerprint(path_after)
            or (os.name != "nt" and fingerprint(after) != fingerprint(path_after))):
        raise TransferError("FILE_CHANGED", "File changed during verification.")
    return digest.hexdigest(), fingerprint(after)


def make_job(instance, source, relative, disposable=False, scratch=None):
    submitted_at = time.time()
    if not isinstance(disposable, bool):
        raise TransferError("INVALID_JOB", "disposable must be a boolean.")
    path = Path(source)
    if not path.is_absolute() or path.is_symlink():
        raise TransferError("INVALID_FILE", "Expected an absolute regular file path.")
    path = path.resolve(strict=True)
    name = validate_name(path.name)
    relative = "/".join(components(relative))
    if disposable:
        require_scratch(path, scratch)
    digest, identity = hash_file(path, no_follow=True)
    archive_key = "/".join((*components(relative), name)).casefold()
    identity_key = json.dumps([instance, archive_key, identity[2], digest], separators=(",", ":"))
    return {
        "id": hashlib.sha256(identity_key.encode()).hexdigest(),
        "instance": instance, "source": str(path), "relative": relative, "name": name,
        "size": identity[2], "sha256": digest, "identity": identity,
        "disposable": disposable, "archive_key": archive_key, "submitted_at": submitted_at,
    }


def checked_job(job, instance):
    if (
        job["instance"] != instance or not IDENTIFIER.fullmatch(job["id"])
        or not IDENTIFIER.fullmatch(job["sha256"]) or type(job["size"]) is not int or job["size"] < 0
        or not PurePosixPath(job["source"]).is_absolute()
        or PurePosixPath(job["source"]).name != validate_name(job["name"])
    ):
        raise TransferError("INVALID_JOB", "Invalid queue record for this instance.")
    relative = components(job["relative"])
    key = "/".join((*relative, job["name"])).casefold()
    identity_key = json.dumps([instance, key, job["size"], job["sha256"]], separators=(",", ":"))
    if key != job["archive_key"] or hashlib.sha256(identity_key.encode()).hexdigest() != job["id"]:
        raise TransferError("INVALID_JOB", "Queue record identity does not match its archive path.")
    return job


def require_scratch(path, scratch):
    if scratch is None or not scratch.is_absolute() or scratch.is_symlink():
        raise TransferError("INVALID_SCRATCH", "Configure a dedicated cloud scratch directory.")
    root = scratch.resolve(strict=True)
    if root == Path(root.anchor) or root == Path.home() or root not in path.parents:
        raise TransferError("INVALID_SCRATCH", "Disposable files must be inside the dedicated scratch directory.")
    return root


def clean_source(job, scratch):
    if not job["disposable"]:
        return "retained"
    path = Path(job["source"])
    root = require_scratch(path, scratch)
    parent = root
    descriptors = []
    try:
        fd = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
        descriptors.append(fd)
        for name in path.parent.relative_to(parent).parts:
            fd = os.open(name, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            descriptors.append(fd)
        file_info = os.stat(path.name, dir_fd=fd, follow_symlinks=False)
        if stat.S_ISREG(file_info.st_mode) and fingerprint(file_info) == job["identity"]:
            os.unlink(path.name, dir_fd=fd)
            os.fsync(fd)
            return "removed"
        return "source_changed"
    except FileNotFoundError:
        return "already_absent"
    except OSError:
        return "cleanup_blocked"
    finally:
        for fd in reversed(descriptors):
            os.close(fd)


class Queue:
    def __init__(self, path):
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.path = path
        with self.connect() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS jobs(
                id TEXT PRIMARY KEY, archive_key TEXT NOT NULL UNIQUE, job TEXT NOT NULL,
                stage TEXT NOT NULL, error TEXT, detail TEXT, bytes INTEGER NOT NULL DEFAULT 0,
                rate REAL, updated REAL NOT NULL, archived REAL, cleanup TEXT)""")
            db.execute("CREATE TABLE IF NOT EXISTS state(key TEXT PRIMARY KEY, value TEXT NOT NULL)")

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=20)
        db.row_factory = sqlite3.Row
        try:
            with db:
                yield db
        finally:
            db.close()

    def add(self, job, stage, exclusive_source=False):
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute("SELECT * FROM jobs WHERE archive_key=?", (job["archive_key"],)).fetchone()
            if existing:
                if existing["id"] != job["id"] or json.loads(existing["job"]).get("mode") != job.get("mode"):
                    raise TransferError("ARCHIVE_CONFLICT", "The archive path is assigned to a different file.")
                return False
            if exclusive_source:
                for row in db.execute("SELECT job, stage, cleanup FROM jobs"):
                    previous = json.loads(row["job"])
                    if previous["source"] != job["source"] or previous["identity"] != job["identity"]:
                        continue
                    if ((previous["disposable"] and row["cleanup"] != "source_changed")
                            or (job["disposable"] and row["stage"] == "queued")):
                        raise TransferError("SOURCE_ALREADY_IN_USE", "A disposable package is reserved by another archive task.")
            db.execute(
                "INSERT INTO jobs(id,archive_key,job,stage,updated) VALUES (?,?,?,?,?)",
                (job["id"], job["archive_key"], json.dumps(job), stage, time.time()),
            )
        return True

    def has_archive(self, key):
        with self.connect() as db:
            return db.execute('SELECT 1 FROM jobs WHERE archive_key=?', (key,)).fetchone() is not None

    def put_state(self, key, value):
        with self.connect() as db:
            db.execute("INSERT OR REPLACE INTO state VALUES (?,?)", (key, json.dumps(value)))

    def take_state(self, key):
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT value FROM state WHERE key=?", (key,)).fetchone()
            db.execute("DELETE FROM state WHERE key=?", (key,))
        return json.loads(row["value"]) if row else None

    def state(self, key):
        with self.connect() as db:
            row = db.execute("SELECT value FROM state WHERE key=?", (key,)).fetchone()
        return json.loads(row["value"]) if row else None

    def retry(self, job_id=None, codes=None):
        with self.connect() as db:
            clauses, values = ["error IS NOT NULL"], []
            if job_id:
                clauses.append("id=?")
                values.append(job_id)
            if codes:
                clauses.append("error IN (" + ",".join("?" for _ in codes) + ")")
                values.extend(codes)
            result = db.execute("UPDATE jobs SET error=NULL, detail=NULL, updated=? WHERE " +
                                " AND ".join(clauses), (time.time(), *values))
            return result.rowcount

    def rows(self, job_id=None):
        with self.connect() as db:
            if job_id:
                return list(db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)))
            return list(db.execute("SELECT * FROM jobs ORDER BY rowid"))

    def one(self, job_id):
        rows = self.rows(job_id)
        if not rows:
            raise TransferError("UNKNOWN_JOB", "Task ID not found.")
        return rows[0]

    def update(self, job_id, **fields):
        allowed = {"stage", "error", "detail", "bytes", "rate", "archived", "cleanup"}
        if not fields or fields.keys() - allowed:
            raise ValueError("Invalid queue update.")
        fields["updated"] = time.time()
        clause = ", ".join(f"{key}=?" for key in fields)
        with self.connect() as db:
            db.execute(f"UPDATE jobs SET {clause} WHERE id=?", (*fields.values(), job_id))

    def transition(self, job_id, stage):
        self.update(job_id, stage=stage, error=None, detail=None, bytes=0, rate=None)

    def block(self, job_id, error):
        self.update(job_id, error=error.code, detail=str(error), rate=None)

    def status(self, job_id=None):
        rows = [self.one(job_id)] if job_id else self.rows()
        with self.connect() as db:
            timings = {row[0][7:]: json.loads(row[1])
                       for row in db.execute("SELECT key,value FROM state WHERE key LIKE 'timing:%'")}
        result = []
        for row in rows:
            data = {key: row[key] for key in row.keys() if key not in {"job", "archive_key"}}
            job = json.loads(row["job"])
            data.update(size=job["size"], submitted_at=job["submitted_at"],
                        archive="/".join((*components(job["relative"]), job["name"])))
            if data["id"] in timings:
                data["timing"] = timings[data["id"]]
            result.append(data)
        return result


class Progress:
    def __init__(self, queue, job, interval=1.0, callback=None):
        self.queue, self.job, self.interval = queue, job, interval
        self.callback = callback
        self.previous_time = time.monotonic()
        self.previous_bytes = None

    def __call__(self, count=None, rate=None, detail=None, force=False):
        now = time.monotonic()
        elapsed = now - self.previous_time
        if not force and count != self.job["size"] and elapsed < self.interval:
            return
        if count is not None:
            count = min(max(0, count), self.job["size"])
            if rate is None and self.previous_bytes is not None and elapsed > 0:
                rate = max(0, count - self.previous_bytes) / elapsed
            self.previous_bytes = count
        fields = {"rate": rate, "detail": detail}
        if count is not None:
            fields["bytes"] = count
        self.queue.update(self.job["id"], **fields)
        if self.callback:
            self.callback(count, rate)
        self.previous_time = now
