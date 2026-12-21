#!/usr/bin/env python3
"""Unit tests for .github/scripts/verify-it-reports.py (no Maven/DB required)."""
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

SCRIPT_PATH = Path(__file__).resolve().parent / 'verify-it-reports.py'
SPEC = importlib.util.spec_from_file_location('verify_it_reports', SCRIPT_PATH)
MOD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MOD)


class VerifyItReportsTest(unittest.TestCase):
    def _write_cls(self, path: Path, tests: list[dict]) -> None:
        path.write_text(json.dumps({'schema': 1, 'tests': tests}, indent=2), encoding='utf-8')

    def _write_xml(self, reports: Path, cls: str, tests: int, failures=0, errors=0, skipped=0) -> None:
        xml = (
            f'<testsuite name="{cls}" tests="{tests}" failures="{failures}" '
            f'errors="{errors}" skipped="{skipped}"/>'
        )
        (reports / f'TEST-{cls}.xml').write_text(xml, encoding='utf-8')

    def test_check_classification_detects_missing_and_stale(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            it_file = root / 'manager/tm/src/it/java/com/tapdata/tm/a/AlphaIT.java'
            it_file.parent.mkdir(parents=True)
            it_file.write_text('class AlphaIT {}', encoding='utf-8')
            cls_path = root / '.github/it-classification.json'
            cls_path.parent.mkdir(parents=True)

            # Missing AlphaIT & stale BetaIT
            self._write_cls(cls_path, [{
                'module': 'manager/tm',
                'class': 'com.tapdata.tm.a.BetaIT',
                'layer': 'tm-l1-lite',
                'policy': 'pr-required',
                'editions': ['oss'],
            }])
            errs = MOD.check_classification(root, cls_path)
            self.assertEqual(2, len(errs))
            self.assertTrue(any('Unclassified' in e and 'AlphaIT' in e for e in errs))
            self.assertTrue(any('Stale' in e and 'BetaIT' in e for e in errs))

            # Exact match passes
            self._write_cls(cls_path, [{
                'module': 'manager/tm',
                'class': 'com.tapdata.tm.a.AlphaIT',
                'layer': 'tm-l1-lite',
                'policy': 'pr-required',
                'editions': ['oss'],
            }])
            self.assertEqual([], MOD.check_classification(root, cls_path))

    def test_verify_reports_blocks_missing_skipped_and_failed(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cls_path = root / 'cls.json'
            reports = root / 'reports'
            reports.mkdir()
            self._write_cls(cls_path, [
                {
                    'module': 'manager/tm',
                    'class': 'com.tapdata.tm.PassIT',
                    'layer': 'tm-l1-lite',
                    'policy': 'pr-required',
                    'editions': ['oss'],
                    'requires_mongo': False,
                },
                {
                    'module': 'manager/tm',
                    'class': 'com.tapdata.tm.SkippedMongoIT',
                    'layer': 'tm-l1',
                    'policy': 'pr-required',
                    'editions': ['oss'],
                    'requires_mongo': True,
                },
                {
                    'module': 'manager/tm',
                    'class': 'com.tapdata.tm.MissingIT',
                    'layer': 'tm-l1-lite',
                    'policy': 'pr-required',
                    'editions': ['oss'],
                    'requires_mongo': False,
                },
                {
                    'module': 'manager/tm',
                    'class': 'com.tapdata.tm.EnterpriseOnlyIT',
                    'layer': 'tm-l1-lite',
                    'policy': 'pr-required',
                    'editions': ['enterprise'],
                    'requires_mongo': False,
                },
            ])
            self._write_xml(reports, 'com.tapdata.tm.PassIT', tests=3)
            self._write_xml(reports, 'com.tapdata.tm.SkippedMongoIT', tests=1, skipped=1)

            summary, errs = MOD.verify_reports(cls_path, reports, 'manager/tm', {'pr-required'}, 'oss', base_dir=root)
            self.assertEqual(3, summary['expected_classes'])
            self.assertEqual(3, summary['total_executed_cases'])
            self.assertTrue(any('Skipped test forbidden' in e and 'SkippedMongoIT' in e for e in errs))
            self.assertTrue(any('Missing required IT report' in e and 'MissingIT' in e for e in errs))
            self.assertFalse(any('EnterpriseOnlyIT' in e for e in errs))

            # Fix both -> 0 violations
            self._write_xml(reports, 'com.tapdata.tm.SkippedMongoIT', tests=1, skipped=0)
            self._write_xml(reports, 'com.tapdata.tm.MissingIT', tests=2, skipped=0)
            summary2, errs2 = MOD.verify_reports(cls_path, reports, 'manager/tm', {'pr-required'}, 'oss', base_dir=root)
            self.assertEqual([], errs2)
            self.assertEqual(6, summary2['total_executed_cases'])

    def test_rejects_path_traversal_outside_root(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'repo'
            root.mkdir()
            with self.assertRaises(ValueError):
                MOD.resolve_confined_path(root, Path('../outside.json'), '.json')
            with self.assertRaises(ValueError):
                MOD.resolve_confined_path(root, Path('not-json.txt'), '.json')
            with self.assertRaises(ValueError):
                MOD.load_classification(Path('../outside.json'), root)


if __name__ == '__main__':
    unittest.main()
