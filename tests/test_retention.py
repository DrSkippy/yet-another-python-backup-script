"""Run with: python -m unittest discover tests"""
import importlib.util
import logging
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent.parent / 'bin' / 'yap-backs.py'
spec = importlib.util.spec_from_file_location('yap_backs', SCRIPT)
yap = importlib.util.module_from_spec(spec)
spec.loader.exec_module(yap)

POLICY = {'keep_last': 3, 'keep_weekly': 4, 'keep_monthly': 3}


class RetentionTest(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def add(self, relative):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'x')
        return path

    def dump(self, job, day):
        return self.add(f'{day:%Y}/postgresql_backups/{job}_{day:%Y%m%d}_020000.sql.gz')

    def files(self):
        return {p for p in self.root.rglob('*') if p.is_file()}

    def test_keeps_last_weekly_and_monthly_across_years(self):
        start = datetime(2026, 10, 1)
        paths = {start + timedelta(days=n): self.dump('db', start + timedelta(days=n))
                 for n in range(95)}  # through Sunday 2027-01-03
        yap.prune_backups(self.root, POLICY, dryrun=False)
        expected = {(2027, 1, 3), (2027, 1, 2), (2027, 1, 1),        # last 3
                    (2026, 12, 27), (2026, 12, 20), (2026, 12, 13),  # weekly
                    (2026, 12, 31), (2026, 11, 30)}                  # monthly
        self.assertEqual(self.files(), {paths[datetime(*d)] for d in expected})

    def test_dry_run_reports_the_same_files_but_deletes_nothing(self):
        for n in range(40):
            self.dump('db', datetime(2026, 11, 1) + timedelta(days=n))
        before = self.files()
        planned, _ = yap.prune_backups(self.root, POLICY)
        self.assertEqual(self.files(), before)
        deleted, _ = yap.prune_backups(self.root, POLICY, dryrun=False)
        self.assertTrue(planned)
        self.assertEqual(planned, deleted)

    def test_stopped_job_keeps_its_last_backup(self):
        old = self.dump('retired', datetime(2020, 1, 1))
        for n in range(10):
            self.dump('live', datetime(2026, 12, 1) + timedelta(days=n))
        yap.prune_backups(self.root, {**POLICY, 'keep_weekly': 0, 'keep_monthly': 0}, dryrun=False)
        self.assertTrue(old.exists())

    def test_ignores_files_it_did_not_create(self):
        others = {self.add(f'2026/{name}') for name in (
            'ownCloud.bak.2026-09-06.zip', 'joplin_backups/2026-11-07.jex',
            'notes_2026-01-01_0200.tar.gz', 'backup-x_2026-99-01_0200.tar.gz',
            'postgresql_backups/db_20260101_020000.sql.gz.keep')}
        others.add(self.add('restic/data/db_20260101_020000.sql.gz'))
        yap.prune_backups(self.root, {**POLICY, 'keep_last': 1}, dryrun=False)
        self.assertEqual(self.files(), others)
        self.assertEqual(yap.find_backups(self.root), {})

    def test_rejects_unsafe_config(self):
        for bad in (None, {}, {'keep_last': 0}, {'keep_last': -1}, {'keep_last': '3'},
                    {'keep_last': True}, {'keep_last': 3, 'keep_dayly': 7}):
            with self.subTest(bad), self.assertRaises(ValueError):
                yap.parse_retention({'retention': bad})
        self.assertIsNone(yap.parse_retention({}))

    def test_missing_source_is_a_failure_not_an_empty_tarball(self):
        created, failed = yap.create_gzipped_tarballs(
            [(self.root / 'gone', self.root / '2026', 'backup-gone')], dryrun=False)
        self.assertEqual((created, failed), ([], ['backup-gone.tar.gz']))
        self.assertEqual(self.files(), set())


if __name__ == '__main__':
    unittest.main()
