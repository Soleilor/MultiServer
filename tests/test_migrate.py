import contextlib
import io
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from multiserver import migrate


class MigrationTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name).resolve()
        self.archive = self.root / 'archive'
        self.archive.mkdir()
        self.sources = []
        for name in ('a', 'b'):
            source = self.root / name
            source.mkdir()
            self.sources.append({'id': name, 'host': name, 'root': str(source), 'include': ['*.bin']})
        worker = patch.object(migrate, 'ssh', return_value=[sys.executable, '-u', '-c', migrate.WORKER])
        worker.start()
        self.addCleanup(worker.stop)
        output = contextlib.redirect_stdout(io.StringIO())
        output.__enter__()
        self.addCleanup(output.__exit__, None, None, None)

    def seed(self, source, name, data):
        path = self.root / source / name
        path.write_bytes(data)
        stamp = 1700000000123456789
        os.utime(path, ns=(stamp, stamp))
        return path

    def plan(self):
        path = self.root / 'plan.json'
        migrate.make_plan({'destination': str(self.archive), 'sources': self.sources}, path, 2, os.environ)
        return migrate.load_plan(path)

    def test_parallel_sources_and_same_plan_resume(self):
        self.seed('a', 'large.bin', b'a' * 3200)
        self.seed('a', 'another.bin', b'a' * 1600)
        self.seed('a', 'empty.bin', b'')
        self.seed('b', 'small.bin', b'b')
        plan = self.plan()
        moving = self.root / 'b'
        offline = self.root / 'offline'
        moving.rename(offline)
        transfer = migrate.transfer
        barrier = threading.Barrier(2)
        first_hosts = []
        started = threading.Lock()

        def observe_first_transfers(source, members, *args):
            with started:
                first = len(first_hosts) < 2
                if first:
                    first_hosts.append(source['id'])
            if first:
                barrier.wait(timeout=5)
            return transfer(source, members, *args)

        try:
            with patch.object(migrate, 'transfer', side_effect=observe_first_transfers):
                self.assertEqual(migrate.run_plan(plan, 2, os.environ), 1)
        finally:
            offline.rename(moving)
        self.assertCountEqual(first_hosts, ['a', 'b'])
        self.assertEqual(migrate.status(plan)['files'], {'matching': 3, 'missing': 1})
        original = (self.archive / 'a' / 'large.bin').stat()
        with patch.object(migrate, 'transfer', wraps=transfer) as resumed:
            self.assertEqual(migrate.run_plan(plan, 2, os.environ), 0)
        self.assertEqual([call.args[0]['id'] for call in resumed.call_args_list], ['b'])
        self.assertEqual((self.archive / 'a' / 'large.bin').stat().st_ino, original.st_ino)
        self.assertEqual(migrate.status(plan)['files'], {'matching': 4})

    def test_receipt_covers_duplicates_and_excludes_conflicts(self):
        self.seed('a', 'duplicate.bin', b'key')
        self.seed('b', 'duplicate.bin', b'key')
        self.seed('b', 'conflict.bin', b'correct')
        plan = self.plan()
        self.assertEqual(migrate.run_plan(plan, 2, os.environ), 0)
        (self.archive / 'b' / 'conflict.bin').write_bytes(b'different')
        receipt = self.root / 'review.json'
        migrate.export_verified(plan, receipt)
        groups = json.loads(receipt.read_text())['groups']
        self.assertEqual(len(groups), 1)
        self.assertEqual(Path(groups[0]['archive_path']).name, 'duplicate.bin')
        self.assertEqual([source for source, _ in groups[0]['sources']], ['a', 'b'])
        with self.assertRaises(FileExistsError):
            migrate.export_verified(plan, receipt)

    def test_migration_retains_sparse_allocation_and_trailing_zeroes(self):
        name = 'sparse.bin'
        zeroes = bytes(4 * 1024**2)
        content = zeroes + b'payload' + zeroes
        source = self.seed('a', name, content)
        stamp = source.stat().st_mtime_ns
        plan = self.plan()

        self.assertEqual(migrate.run_plan(plan, 2, os.environ), 0)

        archived = self.archive / 'a' / name
        info = archived.stat()
        self.assertEqual(info.st_size, len(content))
        self.assertEqual(info.st_mtime_ns, stamp)
        self.assertEqual(archived.read_bytes(), content)
        # Some filesystems allocate a leading gap on write even when truncate extends sparsely.
        with tempfile.NamedTemporaryFile(dir=self.archive) as probe:
            probe.seek(len(zeroes))
            probe.write(b'payload')
            probe.truncate(len(content))
            probe.flush()
            os.fsync(probe.fileno())
            probe_blocks = os.fstat(probe.fileno()).st_blocks
        if probe_blocks * 512 < len(content) // 2:
            self.assertLess(info.st_blocks * 512, len(content) // 2)

    def test_space_reserve_blocks_when_free_bytes_are_all_reserved(self):
        self.seed('a', 'new.bin', b'migrate')
        plan = self.plan()
        free = shutil.disk_usage(self.archive).free
        with patch.object(migrate, 'transfer') as transfer:
            with self.assertRaisesRegex(ValueError, 'free-space reserve'):
                migrate.run_plan(plan, 2, os.environ, min_free_bytes=free)
        transfer.assert_not_called()
