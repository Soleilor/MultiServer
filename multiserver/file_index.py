"""Central metadata index for files visible on configured cluster roots."""

from pathlib import Path, PurePosixPath
import json
import sqlite3
import time
import uuid


class FileIndex:
    def __init__(self, database):
        self.database = Path(database)
        self.database.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("""CREATE TABLE IF NOT EXISTS indexed_roots (
                node_id TEXT NOT NULL,
                root_path TEXT NOT NULL,
                scan_id TEXT,
                scan_status TEXT NOT NULL DEFAULT 'never_scanned',
                scan_started_at REAL,
                scan_completed_at REAL,
                last_updated_at REAL,
                indexed_entries INTEGER NOT NULL DEFAULT 0,
                scan_error TEXT,
                PRIMARY KEY(node_id, root_path)
            )""")
            connection.execute("""CREATE TABLE IF NOT EXISTS indexed_paths (
                node_id TEXT NOT NULL,
                path TEXT NOT NULL,
                root_path TEXT NOT NULL,
                name TEXT NOT NULL,
                kind TEXT NOT NULL CHECK(kind IN ('file','directory','symlink','other')),
                size_bytes INTEGER,
                mtime_ns INTEGER NOT NULL,
                mode INTEGER NOT NULL,
                present INTEGER NOT NULL DEFAULT 1,
                source TEXT NOT NULL,
                scan_id TEXT,
                indexed_at REAL NOT NULL,
                PRIMARY KEY(node_id, path)
            )""")
            connection.execute("CREATE INDEX IF NOT EXISTS indexed_paths_name ON indexed_paths(name, present)")
            connection.execute("CREATE INDEX IF NOT EXISTS indexed_paths_root ON indexed_paths(node_id, root_path, present)")
            connection.execute("CREATE INDEX IF NOT EXISTS indexed_paths_mtime ON indexed_paths(mtime_ns, present)")
            root_columns = {row["name"] for row in connection.execute("PRAGMA table_info(indexed_roots)")}
            if "last_updated_at" not in root_columns:
                connection.execute("ALTER TABLE indexed_roots ADD COLUMN last_updated_at REAL")

    def _connect(self):
        connection = sqlite3.connect(str(self.database), timeout=30)
        connection.row_factory = sqlite3.Row
        return connection

    def register_root(self, node_id, root_path):
        node_id = _text(node_id, "node_id")
        root = _root(root_path)
        with self._connect() as connection:
            connection.execute(
                "INSERT OR IGNORE INTO indexed_roots(node_id,root_path,scan_status) "
                "VALUES(?,?,'never_scanned')",
                (node_id, root),
            )
        return self.root_status(node_id, root)

    def begin_scan(self, node_id, root_path, now=None):
        node_id = _text(node_id, "node_id")
        root = _root(root_path)
        scan_id = str(uuid.uuid4())
        started = time.time() if now is None else float(now)
        with self._connect() as connection:
            active = connection.execute(
                "SELECT scan_status FROM indexed_roots WHERE node_id=? AND root_path=?",
                (node_id, root),
            ).fetchone()
            if active is not None and active["scan_status"] == "scanning":
                raise ValueError("A file index scan is already running for this node and root")
            connection.execute(
                "INSERT INTO indexed_roots(node_id,root_path,scan_id,scan_status,scan_started_at,"
                "scan_completed_at,indexed_entries,scan_error) VALUES(?,?,?,'scanning',?,NULL,0,NULL) "
                "ON CONFLICT(node_id,root_path) DO UPDATE SET scan_id=excluded.scan_id,"
                "scan_status='scanning',scan_started_at=excluded.scan_started_at,scan_error=NULL",
                (node_id, root, scan_id, started),
            )
        return scan_id

    def add_scan_batch(self, node_id, root_path, scan_id, entries):
        node_id = _text(node_id, "node_id")
        root = _root(root_path)
        if not isinstance(entries, list):
            raise ValueError("entries must be a list")
        now = time.time()
        entries = list(entries)
        if not entries:
            return 0
        with self._connect() as connection:
            current = connection.execute(
                "SELECT scan_id,scan_started_at FROM indexed_roots WHERE node_id=? AND root_path=?",
                (node_id, root),
            ).fetchone()
            if current is None or current["scan_id"] != scan_id:
                raise ValueError("The file index scan is no longer current")
            values = [
                _entry_values(node_id, root, entry, "scan", scan_id, now)
                + (current["scan_started_at"],)
                for entry in entries
            ]
            connection.executemany(_UPSERT_SCAN, values)
            connection.execute(
                "UPDATE indexed_roots SET indexed_entries=indexed_entries+?,last_updated_at=? "
                "WHERE node_id=? AND root_path=? AND scan_id=?",
                (len(values), now, node_id, root, scan_id),
            )
        return len(values)

    def finish_scan(self, node_id, root_path, scan_id, complete, error=None, now=None):
        node_id = _text(node_id, "node_id")
        root = _root(root_path)
        if not isinstance(complete, bool):
            raise ValueError("complete must be a boolean")
        finished = time.time() if now is None else float(now)
        status = "complete" if complete else "partial"
        message = None if error is None else str(error)[:2000]
        with self._connect() as connection:
            current = connection.execute(
                "SELECT scan_id,scan_started_at FROM indexed_roots WHERE node_id=? AND root_path=?",
                (node_id, root),
            ).fetchone()
            if current is None or current["scan_id"] != scan_id:
                raise ValueError("The file index scan is no longer current")
            if complete:
                connection.execute(
                    "UPDATE indexed_paths SET present=0,indexed_at=? "
                    "WHERE node_id=? AND root_path=? AND present=1 AND indexed_at<=? "
                    "AND (scan_id IS NULL OR scan_id!=?)",
                    (finished, node_id, root, current["scan_started_at"], scan_id),
                )
            connection.execute(
                "UPDATE indexed_roots SET scan_status=?,scan_completed_at=?,last_updated_at=?,scan_error=? "
                "WHERE node_id=? AND root_path=? AND scan_id=?",
                (status, finished, finished, message, node_id, root, scan_id),
            )
        return self.root_status(node_id, root)

    def fail_root(self, node_id, root_path, error, now=None):
        node_id = _text(node_id, "node_id")
        root = _root(root_path)
        failed_at = time.time() if now is None else float(now)
        message = str(error)[:2000]
        with self._connect() as connection:
            connection.execute(
                "INSERT INTO indexed_roots(node_id,root_path,scan_status,scan_completed_at,"
                "last_updated_at,scan_error) VALUES(?,?,'failed',?,?,?) "
                "ON CONFLICT(node_id,root_path) DO UPDATE SET scan_status='failed',"
                "scan_completed_at=excluded.scan_completed_at,last_updated_at=excluded.last_updated_at,"
                "scan_error=excluded.scan_error",
                (node_id, root, failed_at, failed_at, message),
            )
        return self.root_status(node_id, root)

    def recover_incomplete_scans(self, now=None):
        recovered_at = time.time() if now is None else float(now)
        with self._connect() as connection:
            cursor = connection.execute(
                "UPDATE indexed_roots SET scan_status='interrupted',scan_completed_at=?,"
                "scan_error='Index process stopped before the scan completed' "
                "WHERE scan_status='scanning'",
                (recovered_at,),
            )
        return cursor.rowcount

    def record_entries(self, node_id, root_path, entries, source="task", now=None):
        node_id = _text(node_id, "node_id")
        root = _root(root_path)
        if not isinstance(entries, list):
            raise ValueError("entries must be a list")
        indexed = time.time() if now is None else float(now)
        values = [
            _entry_values(node_id, root, entry, _text(source, "source"), None, indexed)
            for entry in entries
        ]
        if not values:
            return 0
        with self._connect() as connection:
            connection.executemany(_UPSERT, values)
            connection.execute(
                "INSERT OR IGNORE INTO indexed_roots(node_id,root_path,scan_status) VALUES(?,?,'never_scanned')",
                (node_id, root),
            )
            connection.execute(
                "UPDATE indexed_roots SET last_updated_at=? WHERE node_id=? AND root_path=?",
                (indexed, node_id, root),
            )
        return len(values)

    def mark_absent(self, node_id, path, descendants=False, now=None):
        node_id = _text(node_id, "node_id")
        normalized = _path(path)
        changed = time.time() if now is None else float(now)
        with self._connect() as connection:
            if descendants:
                cursor = connection.execute(
                    "UPDATE indexed_paths SET present=0,indexed_at=? WHERE node_id=? "
                    "AND (path=? OR substr(path,1,length(?)+1)=? || '/') AND present=1",
                    (changed, node_id, normalized, normalized, normalized),
                )
            else:
                cursor = connection.execute(
                    "UPDATE indexed_paths SET present=0,indexed_at=? WHERE node_id=? AND path=? AND present=1",
                    (changed, node_id, normalized),
                )
            if cursor.rowcount:
                connection.execute(
                    "UPDATE indexed_roots SET last_updated_at=? WHERE node_id=? AND root_path IN ("
                    "SELECT DISTINCT root_path FROM indexed_paths WHERE node_id=? AND "
                    "(path=? OR (?=1 AND substr(path,1,length(?)+1)=? || '/'))) ",
                    (changed, node_id, node_id, normalized, int(descendants), normalized, normalized),
                )
        return cursor.rowcount

    def search(self, query=None, node_id=None, filename=None, path=None, kind=None,
               min_size=None, max_size=None, limit=100, offset=0):
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ValueError("offset must be non-negative")
        conditions = ["indexed_paths.present=1"]
        values = []
        for column, value in (("node_id", node_id), ("name", filename), ("path", path), ("kind", kind)):
            if value is not None:
                conditions.append("indexed_paths." + column + "=?")
                values.append(_text(value, column))
        if query:
            text = _text(query, "query")
            conditions.append("(indexed_paths.name LIKE ? OR indexed_paths.path LIKE ?)")
            values.extend(["%" + text + "%", "%" + text + "%"])
        if min_size is not None:
            conditions.append("indexed_paths.size_bytes>=?")
            values.append(_size(min_size, "min_size"))
        if max_size is not None:
            conditions.append("indexed_paths.size_bytes<=?")
            values.append(_size(max_size, "max_size"))
        where = " WHERE " + " AND ".join(conditions)
        with self._connect() as connection:
            total = connection.execute("SELECT COUNT(*) FROM indexed_paths" + where, values).fetchone()[0]
            rows = connection.execute(
                "SELECT indexed_paths.*,indexed_roots.scan_status AS root_scan_status,"
                "indexed_roots.scan_completed_at AS root_scan_completed_at,"
                "indexed_roots.last_updated_at AS root_last_updated_at,"
                "indexed_roots.scan_error AS root_scan_error FROM indexed_paths "
                "LEFT JOIN indexed_roots USING(node_id,root_path)" + where +
                " ORDER BY indexed_paths.node_id,indexed_paths.path LIMIT ? OFFSET ?",
                values + [limit, offset],
            ).fetchall()
            entries = []
            for row in rows:
                entry = dict(row)
                entry["root_scan"] = {
                    "scan_status": entry.pop("root_scan_status"),
                    "scan_completed_at": entry.pop("root_scan_completed_at"),
                    "last_updated_at": entry.pop("root_last_updated_at"),
                    "scan_error": entry.pop("root_scan_error"),
                }
                entries.append(entry)
        return {"items": entries, "total": total, "limit": limit, "offset": offset}

    def exact_path(self, path, node_id=None):
        normalized = _path(path)
        result = self.search(node_id=node_id, path=normalized, limit=1000)
        return result["items"]

    def roots(self, node_id=None):
        query = "SELECT * FROM indexed_roots"
        values = []
        if node_id is not None:
            query += " WHERE node_id=?"
            values.append(_text(node_id, "node_id"))
        query += " ORDER BY node_id,root_path"
        with self._connect() as connection:
            rows = connection.execute(query, values).fetchall()
        return [dict(row) for row in rows]

    def root_status(self, node_id, root_path):
        node_id = _text(node_id, "node_id")
        root = _root(root_path)
        with self._connect() as connection:
            row = connection.execute(
                "SELECT * FROM indexed_roots WHERE node_id=? AND root_path=?",
                (node_id, root),
            ).fetchone()
        return dict(row) if row else None

    def effective_root_status(self, node_id, root_path):
        """Return the exact root status or the closest indexed ancestor covering it."""
        node_id = _text(node_id, "node_id")
        root = _root(root_path)
        exact = self.root_status(node_id, root)
        if exact is not None and exact["scan_status"] != "never_scanned":
            return exact
        ancestors = [
            item for item in self.roots(node_id=node_id)
            if _within(root, item["root_path"])
            and item["root_path"] != root
            and item["scan_status"] != "never_scanned"
        ]
        if ancestors:
            covering = max(ancestors, key=lambda item: len(item["root_path"]))
            result = dict(covering)
            result["covered_by"] = covering["root_path"]
            return result
        return exact


_UPSERT_SCAN = """INSERT INTO indexed_paths(
    node_id,path,root_path,name,kind,size_bytes,mtime_ns,mode,present,source,scan_id,indexed_at
) VALUES(?,?,?,?,?,?,?,?,1,?,?,?) ON CONFLICT(node_id,path) DO UPDATE SET
    root_path=excluded.root_path,name=excluded.name,kind=excluded.kind,
    size_bytes=excluded.size_bytes,mtime_ns=excluded.mtime_ns,mode=excluded.mode,
    present=1,source=excluded.source,scan_id=excluded.scan_id,indexed_at=excluded.indexed_at
WHERE indexed_paths.source='scan' OR indexed_paths.indexed_at<=?"""


_UPSERT = """INSERT INTO indexed_paths(
    node_id,path,root_path,name,kind,size_bytes,mtime_ns,mode,present,source,scan_id,indexed_at
) VALUES(?,?,?,?,?,?,?,?,1,?,?,?) ON CONFLICT(node_id,path) DO UPDATE SET
    root_path=excluded.root_path,name=excluded.name,kind=excluded.kind,
    size_bytes=excluded.size_bytes,mtime_ns=excluded.mtime_ns,mode=excluded.mode,
    present=1,source=excluded.source,scan_id=excluded.scan_id,indexed_at=excluded.indexed_at"""


def _entry_values(node_id, root, entry, source, scan_id, indexed_at):
    if not isinstance(entry, dict):
        raise ValueError("Each indexed entry must be an object")
    path = _path(entry.get("path"))
    if not _within(path, root):
        raise ValueError("Indexed path is outside its configured root")
    kind = entry.get("kind")
    if kind not in ("file", "directory", "symlink", "other"):
        raise ValueError("Indexed kind must be file, directory, symlink or other")
    size = entry.get("size_bytes")
    if kind in ("file", "symlink", "other"):
        size = _size(size, "size_bytes")
    elif size is not None:
        size = _size(size, "size_bytes")
    mtime_ns = _size(entry.get("mtime_ns"), "mtime_ns")
    mode = _size(entry.get("mode"), "mode")
    return (
        node_id, path, root, PurePosixPath(path).name or "/", kind, size,
        mtime_ns, mode, source, scan_id, indexed_at,
    )


def _root(value):
    path = _path(value)
    if path == "/":
        return path
    return path.rstrip("/")


def _path(value):
    if not isinstance(value, str) or not value.startswith("/"):
        raise ValueError("Indexed paths must be absolute POSIX paths")
    path = PurePosixPath(value)
    if ".." in path.parts or str(path) != value or "//" in value:
        raise ValueError("Indexed paths must be normalized and must not contain traversal")
    return value


def _within(path, root):
    return path == root or root == "/" or path.startswith(root + "/")


def _text(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(name + " must be a non-empty string")
    return value


def _size(value, name):
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(name + " must be a non-negative integer")
    return value


def configured_index_roots(config):
    from .archive_storage import storage_targets

    roots = {}
    nodes = config.get("nodes", {})
    for node_id, node in nodes.items():
        configured = list(node.get("asset_source_roots", []))
        configured.extend(node.get("file_index_roots", []))
        for root in configured:
            normalized = _root(root)
            roots[(node_id, normalized)] = {
                "node_id": node_id,
                "root_path": normalized,
                "ssh_host": node.get("ssh_host") or node.get("weft_host"),
                "source": "node",
            }

    for target in storage_targets(config):
        node_id = target.get("node_id")
        if node_id is None and target.get("ssh_host"):
            node_id = next((
                candidate_id for candidate_id, node in nodes.items()
                if node.get("ssh_host") == target["ssh_host"]
            ), None)
        if node_id is None:
            node_id = config.get("control_node_id")
        if node_id is None:
            continue
        host = target.get("ssh_host")
        if host is None and node_id in nodes:
            host = nodes[node_id].get("ssh_host") or nodes[node_id].get("weft_host")
        roots[(node_id, _root(target["root"]))] = {
            "node_id": node_id,
            "root_path": _root(target["root"]),
            "ssh_host": host,
            "source": "archive",
        }

    backup = config.get("backup")
    if isinstance(backup, dict) and backup.get("root"):
        node_id = backup.get("node_id")
        host = backup.get("ssh_host")
        if node_id is None and host:
            node_id = next((
                candidate_id for candidate_id, node in nodes.items()
                if node.get("ssh_host") == host
            ), None)
        if node_id is None:
            node_id = config.get("control_node_id")
        if node_id is not None:
            if host is None and node_id in nodes:
                host = nodes[node_id].get("ssh_host") or nodes[node_id].get("weft_host")
            root = _root(backup["root"])
            roots[(node_id, root)] = {
                "node_id": node_id, "root_path": root,
                "ssh_host": host, "source": "backup",
            }
    return [roots[key] for key in sorted(roots)]


def scan_root(index, node_id, root_path, host=None, password=None, timeout=86400):
    from .endpoint import walk_tree_batches

    root = _root(root_path)
    scan_id = index.begin_scan(node_id, root)
    batch_count = 0
    final = None
    try:
        if host is None:
            events = walk_tree_batches({"root": root})
            for event in events:
                if event["type"] == "batch":
                    batch_count += index.add_scan_batch(node_id, root, scan_id, event["entries"])
                else:
                    final = event
        else:
            final = _stream_remote_tree(
                host, root, password=password, timeout=timeout,
                on_batch=lambda entries: _add_batch(index, node_id, root, scan_id, entries),
            )
            batch_count = final.pop("indexed_entries", 0)
        if final is None:
            raise RuntimeError("File index scan ended without a completion record")
        status = index.finish_scan(
            node_id, root, scan_id, bool(final.get("complete")),
            error=_format_scan_errors(final),
        )
        return {
            "node_id": node_id, "root_path": root, "scan_id": scan_id,
            "scan_status": status["scan_status"], "indexed_entries": batch_count,
            "scan_completed_at": status["scan_completed_at"],
            "errors": final.get("errors", []),
            "omitted_errors": final.get("omitted_errors", 0),
        }
    except Exception as exc:
        try:
            index.finish_scan(node_id, root, scan_id, False, error=str(exc))
        except ValueError:
            pass
        raise



def _collapse_nested_roots(roots):
    """Keep one widest scan root per node when configured roots overlap."""
    selected = []
    for root in sorted(roots, key=lambda item: (
        item["node_id"], len(PurePosixPath(item["root_path"]).parts), item["root_path"],
    )):
        covered = any(
            existing["node_id"] == root["node_id"]
            and _within(root["root_path"], existing["root_path"])
            for existing in selected
        )
        if not covered:
            selected.append(root)
    return selected

def _add_batch(index, node_id, root, scan_id, entries):
    return index.add_scan_batch(node_id, root, scan_id, entries)


def _format_scan_errors(result):
    errors = result.get("errors", [])
    omitted = result.get("omitted_errors", 0)
    message = "; ".join(
        "{}: {}".format(item.get("path", "?"), item.get("error", "error"))
        for item in errors[:20]
    )
    if omitted:
        message += " ({} additional errors omitted)".format(omitted)
    return message or None


def _stream_remote_tree(host, root, password, timeout, on_batch):
    import base64
    import os
    import re
    import selectors
    import shlex
    import shutil
    import subprocess
    import time

    from .endpoint import __file__ as endpoint_file

    if not isinstance(host, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", host):
        raise ValueError("Invalid configured SSH host for file index scan")
    source = Path(endpoint_file).read_bytes()
    encoded = base64.b64encode(source).decode("ascii")
    code = 'import base64;exec(base64.b64decode("{}"))'.format(encoded)
    remote_command = shlex.join(["python3", "-c", code, "stream_tree"])
    command = ["ssh", "-T", "-o", "ConnectTimeout=8"]
    environment = os.environ.copy()
    if password is None:
        command.extend(["-o", "BatchMode=yes"])
    else:
        sshpass = shutil.which("sshpass") or environment.get("MULTISERVER_SSHPASS_BIN")
        if not sshpass or not Path(sshpass).is_file():
            raise RuntimeError("Password SSH requires the local sshpass executable")
        command = [
            sshpass, "-e", *command,
            "-o", "PreferredAuthentications=password,keyboard-interactive",
            "-o", "PubkeyAuthentication=no",
        ]
        environment["SSHPASS"] = password
    command.extend([host, remote_command])
    process = subprocess.Popen(
        command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL, env=environment,
    )
    selector = selectors.DefaultSelector()
    selector.register(process.stdout, selectors.EVENT_READ)
    buffer = bytearray()
    deadline = time.monotonic() + timeout
    final = None
    indexed_entries = 0
    try:
        process.stdin.write((json.dumps({"root": root}) + "\n").encode("utf-8"))
        process.stdin.close()
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("File index scan timed out for node " + host)
            ready = selector.select(min(remaining, 1.0))
            if not ready:
                if process.poll() is not None:
                    chunk = process.stdout.read()
                    if chunk:
                        buffer.extend(chunk)
                    break
                continue
            chunk = os.read(process.stdout.fileno(), 65536)
            if not chunk:
                break
            buffer.extend(chunk)
            while b"\n" in buffer:
                line, _, remainder = buffer.partition(b"\n")
                buffer = bytearray(remainder)
                if not line:
                    continue
                event = json.loads(line)
                if event.get("type") == "batch":
                    indexed_entries += on_batch(event.get("entries", []))
                elif event.get("type") == "complete":
                    final = event
                else:
                    raise ValueError("Invalid file index stream event")
        if buffer.strip():
            event = json.loads(buffer)
            if event.get("type") == "complete":
                final = event
            elif event.get("type") == "batch":
                indexed_entries += on_batch(event.get("entries", []))
        return_code = process.wait(timeout=max(1, deadline - time.monotonic()))
        if return_code != 0:
            raise RuntimeError("SSH file index scan failed for node " + host)
        if final is None:
            raise RuntimeError("Remote file index scan ended without a completion record")
        final["indexed_entries"] = indexed_entries
        return final
    finally:
        selector.close()
        if process.poll() is None:
            process.kill()
            process.wait()
        process.stdout.close()


def scan_configured_roots(index, config, node_id=None, root_path=None, password=None):
    from concurrent.futures import ThreadPoolExecutor, as_completed

    from .credentials import password_for_node

    configured = configured_index_roots(config)
    if node_id is not None:
        configured = [root for root in configured if root["node_id"] == node_id]
    if root_path is not None:
        normalized_root = _root(root_path)
        configured = [root for root in configured if root["root_path"] == normalized_root]
    else:
        configured = _collapse_nested_roots(configured)
    if not configured:
        raise ValueError("No configured file-index roots match this request")

    limit = config.get("file_index_scan_concurrency", 3)
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 16:
        raise ValueError("file_index_scan_concurrency must be from 1 to 16")

    def scan(target):
        target_node = target["node_id"]
        target_root = target["root_path"]
        try:
            target_password = (
                password_for_node(config, target_node, password)
                if target_node in config.get("nodes", {}) else password
            )
            return scan_root(
                index, target_node, target_root, host=target.get("ssh_host"),
                password=target_password,
                timeout=config.get("file_index_scan_timeout_seconds", 86400),
            )
        except Exception as exc:
            current = index.root_status(target_node, target_root)
            if current is None or current["scan_status"] != "scanning":
                index.fail_root(target_node, target_root, exc)
            return {
                "node_id": target_node, "root_path": target_root,
                "scan_status": "failed", "error": str(exc),
            }

    results = []
    with ThreadPoolExecutor(max_workers=min(limit, len(configured))) as pool:
        futures = [pool.submit(scan, target) for target in configured]
        for future in as_completed(futures):
            results.append(future.result())
    return sorted(results, key=lambda item: (item["node_id"], item["root_path"]))
