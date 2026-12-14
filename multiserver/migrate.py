"""Plan and resume direct, metadata-based copies from SSH workers."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import fcntl
import fnmatch
import heapq
import json
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
from contextlib import contextmanager


# Runs on the storage host's SSH peers, including workers with Python 3.6.
WORKER = r'''
import fnmatch, json, os, stat, sys
from pathlib import Path

request = json.load(sys.stdin)
root = Path(request['root'])
if not root.is_absolute() or root.resolve(strict=True) != root or not root.is_dir():
    raise ValueError('source root must be an absolute, regular directory')
root_device = root.stat().st_dev


def identity(s):
    return [s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns]


def inventory():
    rows = []
    pending = [str(root)]
    while pending:
        folder = pending.pop()
        with os.scandir(folder) as children:
            for child in children:
                if child.is_symlink():
                    continue
                rel = os.path.relpath(child.path, str(root))
                if any(fnmatch.fnmatchcase(rel, p) or fnmatch.fnmatchcase(child.name, p)
                       for p in request['exclude']):
                    continue
                info = child.stat(follow_symlinks=False)
                if info.st_dev != root_device:
                    continue
                if stat.S_ISDIR(info.st_mode):
                    pending.append(child.path)
                elif stat.S_ISREG(info.st_mode) and any(
                    fnmatch.fnmatchcase(rel, p) or fnmatch.fnmatchcase(child.name, p)
                    for p in request['include']
                ):
                    rows.append([rel, *identity(info)])
    print(json.dumps(rows))


def stream():
    output = sys.stdout.buffer

    def send(value):
        output.write((json.dumps(value) + '\n').encode())
        output.flush()

    for row in request['rows']:
        relative = Path(row[0])
        path = root / relative
        started = False
        try:
            if relative.is_absolute() or '..' in relative.parts or path.resolve(strict=True) != path:
                raise ValueError('unexpected source path')
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
            with os.fdopen(os.open(str(path), flags), 'rb') as incoming:
                info = os.fstat(incoming.fileno())
                if not stat.S_ISREG(info.st_mode) or identity(info) != row[1:]:
                    raise ValueError('source changed since planning')
                send({'path': row[0]})
                started = True
                remaining = info.st_size
                while remaining:
                    block = incoming.read(min(remaining, 4 * 1024**2))
                    if not block:
                        raise ValueError('short read')
                    output.write(block)
                    remaining -= len(block)
                stable = identity(info) == identity(os.fstat(incoming.fileno())) == identity(path.lstat())
                send({'stable': stable})
        except (OSError, ValueError) as exc:
            if started:
                raise
            send({'path': row[0], 'error': str(exc)})


if request['action'] == 'scan':
    inventory()
elif request['action'] == 'copy':
    stream()
else:
    raise ValueError('unknown operation')
'''


def metadata_key(row):
    return PurePosixPath(row[0]).name, row[3], row[4]


def relative_path(value):
    path = PurePosixPath(value)
    if path.is_absolute() or '..' in path.parts or not path.parts or str(path) != value:
        raise ValueError(f'Invalid relative path {value!r}')
    return Path(value)


def local_directory(path, create=False):
    if create:
        path.mkdir(mode=0o700, exist_ok=True)
    if not path.is_absolute() or path.resolve(strict=True) != path or not path.is_dir():
        raise ValueError(f'Expected an absolute directory without symlinks at {path}')
    return path


def packet(value):
    return (json.dumps(value, ensure_ascii=True, separators=(',', ':')) + '\n').encode()


def print_result(value):
    print(packet(value).decode().rstrip(), flush=True)


def ssh(source):
    return [
        'ssh', '-T', '-oProxyCommand=none', '-oProxyJump=none',
        '-oStrictHostKeyChecking=yes', '-oConnectTimeout=10', '-oConnectionAttempts=1',
        '-oNumberOfPasswordPrompts=1', '-oServerAliveInterval=15', '-oServerAliveCountMax=3',
        '-oCompression=no', source['host'], 'exec nice -n 10 python3 -u -c ' + shlex.quote(WORKER),
    ]


@contextmanager
def temporary_environment():
    """Honor configured SSH authentication, optionally with password from the environment."""
    temporary_root = Path.home() / '.local' / 'state' / 'multiserver' / 'tmp'
    temporary_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='multiserver-ssh-', dir=temporary_root) as directory:
        env = dict(os.environ)
        if env.get('MULTISERVER_SSH_PASSWORD'):
            helper = Path(directory) / 'askpass'
            helper.write_text('#!/bin/sh\nprintf "%s\\n" "$MULTISERVER_SSH_PASSWORD"\n', encoding='utf-8')
            helper.chmod(0o700)
            env.update(SSH_ASKPASS=str(helper), SSH_ASKPASS_REQUIRE='force', DISPLAY='multiserver')
        yield env


def validate_source(source):
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]*', source['id']):
        raise ValueError('Invalid source ID')
    if not re.fullmatch(r'[A-Za-z0-9_][A-Za-z0-9_.@-]*', source['host']):
        raise ValueError('Invalid SSH host or alias')
    path = PurePosixPath(source['root'])
    if not path.is_absolute() or path == PurePosixPath('/') or '..' in path.parts:
        raise ValueError('Invalid source root')
    if not isinstance(source.get('include'), list) or not source['include']:
        raise ValueError('Each source requires explicit include patterns')
    if not all(isinstance(pattern, str) and pattern for pattern in source['include'] + source.get('exclude', [])):
        raise ValueError('Invalid file selection pattern')


def scan(source, env):
    request = dict(action='scan', root=source['root'], include=source['include'], exclude=source.get('exclude', []))
    result = subprocess.run(ssh(source), input=packet(request), stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, env=env, timeout=600)
    if result.returncode:
        raise ValueError(f"Source inventory failed for {source['id']} (SSH exit {result.returncode})")
    return json.loads(result.stdout)


def save_new(path, body):
    with tempfile.NamedTemporaryFile(dir=path.parent) as staged:
        staged.write(packet(body))
        staged.flush()
        os.fsync(staged.fileno())
        os.link(staged.name, path)


def make_plan(spec, path, workers, env):
    sources = spec['sources']
    if not sources or len({source['id'] for source in sources}) != len(sources):
        raise ValueError('Specify unique IDs for the source roots')
    for source in sources:
        validate_source(source)
    destination = local_directory(Path(spec['destination']))
    groups = defaultdict(list)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for source, rows in zip(sources, pool.map(lambda s: scan(s, env), sources)):
            seen = set()
            for row in rows:
                relative_path(row[0])
                if len(row) != 6 or row[0] in seen or row[3] < 0:
                    raise ValueError('Invalid worker inventory')
                seen.add(row[0])
                groups[metadata_key(row)].append([source['id'], row])
    ordered = [sorted(members) for _, members in sorted(groups.items())]
    plan = dict(version=1, destination=str(destination), sources=sources, groups=ordered)
    save_new(path, plan)
    print_result({'plan': str(path), 'source_paths': sum(map(len, ordered)),
                  'distinct_files': len(ordered), **status(plan)})


def target_path(destination, member):
    source, row = member
    return destination / source / relative_path(row[0])


def classify(path, row):
    try:
        info = path.lstat()
    except FileNotFoundError:
        return 'missing'
    if (stat.S_ISREG(info.st_mode) and path.resolve(strict=True) == path
            and (info.st_size, info.st_mtime_ns) == tuple(row[3:5])):
        return 'matching'
    return 'conflict'


def inspect_group(destination, members):
    missing = None
    for member in members:
        state = classify(target_path(destination, member), member[1])
        if state == 'matching':
            return state, None
        if state == 'missing' and missing is None:
            missing = member
    return ('missing', missing) if missing is not None else ('conflict', None)


def status(plan):
    destination = Path(plan['destination'])
    counts = Counter()
    sizes = Counter()
    for members in plan['groups']:
        label, _ = inspect_group(destination, members)
        counts[label] += 1
        sizes[label] += members[0][1][3]
    return {'files': dict(counts), 'bytes': dict(sizes)}


def export_verified(plan, output):
    destination = local_directory(Path(plan['destination']))
    verified = []
    for members in plan['groups']:
        for member in members:
            path = target_path(destination, member)
            if classify(path, member[1]) == 'matching':
                verified.append({'archive_path': str(path), 'sources': members})
                break
    save_new(output, {'version': 1, 'destination': str(destination), 'groups': verified})
    print_result({'verified_manifest': str(output), 'groups': len(verified),
                  'source_paths': sum(len(group['sources']) for group in verified)})


def sync_archive_directories(path, destination):
    while True:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        if path == destination:
            break
        path = path.parent


def publish(wire, destination, member, staging):
    row = member[1]
    header = json.loads(wire.readline(65536))
    if header.get('path') != row[0]:
        raise ValueError('Worker stream path differs from the plan')
    if 'error' in header:
        return 'source_changed_or_unreadable'
    target = target_path(destination, member)
    with tempfile.NamedTemporaryFile(dir=staging) as output:
        remaining = row[3]
        zero_block = bytes(1024**2)
        while remaining:
            block = wire.read(min(remaining, len(zero_block)))
            if not block:
                raise ValueError('Short transfer')
            if block == zero_block[:len(block)]:
                output.seek(len(block), os.SEEK_CUR)
            else:
                output.write(block)
            remaining -= len(block)
        output.truncate(row[3])
        if json.loads(wire.readline(100)) != {'stable': True}:
            return 'source_changed_or_unreadable'
        output.flush()
        os.utime(output.fileno(), ns=(row[4], row[4]))
        os.fsync(output.fileno())
        parent = destination
        for part in target.relative_to(destination).parts[:-1]:
            parent = local_directory(parent / part, create=True)
        try:
            os.link(output.name, target)
        except FileExistsError:
            pass
        sync_archive_directories(parent, destination)
    return classify(target, row)


def transfer(source, members, destination, env, staging):
    counts = Counter()
    copied_bytes = 0
    problem = None
    request = packet(dict(action='copy', root=source['root'], rows=[row for _, row in members]))
    with tempfile.TemporaryFile(dir=staging) as errors, tempfile.TemporaryFile(dir=staging) as control:
        control.write(request)
        control.seek(0)
        with subprocess.Popen(ssh(source), stdin=control, stdout=subprocess.PIPE, stderr=errors, env=env) as proc:
            try:
                for member in members:
                    label = publish(proc.stdout, destination, member, staging)
                    counts[label] += 1
                    if label == 'matching':
                        copied_bytes += member[1][3]
                    if sum(counts.values()) % 32 == 0:
                        print_result({'source': source['id'], 'files': dict(counts), 'bytes': copied_bytes})
                if proc.stdout.read(1):
                    raise ValueError('Unexpected data after last file')
            except (ValueError, OSError) as exc:
                proc.terminate()
                problem = str(exc)
            code = proc.wait()
    print_result(dict(source=source['id'], files=dict(counts), bytes=copied_bytes, exit_code=code, error=problem))
    return code == 0 and problem is None


def transfer_batches(by_source, workers):
    batches = []
    for source, members in by_source.items():
        members.sort(key=lambda member: member[1][3], reverse=True)
        slots = min(workers, len(members))
        queue = [(0, lane, []) for lane in range(slots)]
        heapq.heapify(queue)
        for member in members:
            weight, lane, bucket = heapq.heappop(queue)
            bucket.append(member)
            heapq.heappush(queue, (weight + max(1, member[1][3]), lane, bucket))
        # Start one lane from each available source before opening extra lanes.
        lanes = sorted(queue, key=lambda item: (-item[0], item[1]))
        batches.extend((rank, -weight, source, bucket)
                       for rank, (weight, _, bucket) in enumerate(lanes))
    batches.sort(key=lambda batch: batch[:3])
    return [(source, bucket) for _, _, source, bucket in batches]


def run_plan(plan, workers, env, min_free_bytes=0):
    destination = local_directory(Path(plan['destination']))
    sources = {item['id']: item for item in plan['sources']}
    flags = os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW
    with os.fdopen(os.open(destination / '.multiserver-migrate.lock', flags, 0o600), 'rb') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        by_source = defaultdict(list)
        counts = Counter()
        sizes = Counter()
        for group in plan['groups']:
            label, representative = inspect_group(destination, group)
            counts[label] += 1
            sizes[label] += group[0][1][3]
            if label == 'missing':
                by_source[representative[0]].append(representative)
        batches = transfer_batches(by_source, workers)
        before = {'files': dict(counts), 'bytes': dict(sizes)}
        print_result({'before': before, 'parallel_lanes': min(workers, len(batches))})
        if counts['missing'] and shutil.disk_usage(destination).free < min_free_bytes + sizes['missing']:
            raise ValueError('Pending files would exceed the destination free-space reserve')
        with tempfile.TemporaryDirectory(prefix='.migration-stage-', dir=destination) as staging:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                jobs = [pool.submit(transfer, sources[source], members, destination, env, staging)
                        for source, members in batches]
                successful = all([job.result() for job in jobs])
        after = status(plan)
    print_result({'after': after})
    return 0 if successful and not (after['files'].get('missing') or after['files'].get('conflict')) else 1


def load_plan(path):
    plan = json.loads(path.read_bytes())
    if plan['version'] != 1:
        raise ValueError('Unsupported migration plan version')
    ids = set()
    for source in plan['sources']:
        validate_source(source)
        ids.add(source['id'])
    seen = set()
    for group in plan['groups']:
        key = metadata_key(group[0][1])
        if key in seen:
            raise ValueError('Duplicate metadata key in plan')
        seen.add(key)
        for source, row in group:
            relative_path(row[0])
            if source not in ids or len(row) != 6 or row[3] < 0 or metadata_key(row) != key:
                raise ValueError('Invalid source record in plan')
    return plan


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workers', type=int, default=4)
    commands = parser.add_subparsers(dest='command', required=True)
    plan = commands.add_parser('plan')
    plan.add_argument('spec', type=Path)
    plan.add_argument('plan', type=Path)
    run = commands.add_parser('run')
    run.add_argument('plan', type=Path)
    run.add_argument('--min-free-bytes', type=int, default=0)
    commands.add_parser('status').add_argument('plan', type=Path)
    verified = commands.add_parser('verified')
    verified.add_argument('plan', type=Path)
    verified.add_argument('output', type=Path)
    args = parser.parse_args()
    if args.workers < 1:
        parser.error('--workers must be positive')
    if args.command == 'run' and args.min_free_bytes < 0:
        parser.error('--min-free-bytes cannot be negative')
    try:
        if args.command == 'verified':
            export_verified(load_plan(args.plan), args.output)
            return 0
        if args.command == 'status':
            print_result(status(load_plan(args.plan)))
            return 0
        with temporary_environment() as env:
            if args.command == 'plan':
                make_plan(json.loads(args.spec.read_bytes()), args.plan, args.workers, env)
                return 0
            return run_plan(load_plan(args.plan), args.workers, env, args.min_free_bytes)
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
        print(f'multiserver-migrate: {exc}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
