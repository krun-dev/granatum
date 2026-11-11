"""验证范围适配不会隐藏同文件的其他用例，也不会接受过期的排除清单。"""
import importlib.util
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location(
    'sqltest_gate', Path(__file__).resolve().parents[1] / 'scripts/run-sqltests.py')
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)


class SqltestGateTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.suite = self.root / 'suite'
        self.suite.mkdir()
        self.manifest = self.root / 'files.txt'
        self.manifest.write_text('mixed.sqltest\n')
        self.exclusions = self.root / 'exclusions.txt'
        self.exclusions.write_text('mixed.sqltest known-attach\n')
        self.original = ('@database :memory:\n'
                         'test ordinary { SELECT 1; }\nexpect { 1 }\n'
                         'test known-attach {\n ATTACH ":memory:" AS aux;\n}\nexpect {}\n'
                         'test new-attach {\n ATTACH ":memory:" AS other;\n}\nexpect {}\n')
        (self.suite / 'mixed.sqltest').write_text(self.original)

    def prepare(self):
        return gate.prepare_suite(self.suite, self.manifest, self.exclusions, self.root / 'out')

    def test_only_exact_case_is_marked_and_source_is_unchanged(self):
        files, count = self.prepare()
        output = files[0].read_text()
        self.assertEqual(count, 1)
        self.assertEqual(output.count(gate.SKIP), 1)
        self.assertIn(gate.SKIP + 'test known-attach', output)
        self.assertIn('test ordinary { SELECT 1; }', output)
        self.assertNotIn(gate.SKIP + 'test new-attach', output)
        self.assertEqual((self.suite / 'mixed.sqltest').read_text(), self.original)

    def test_removed_or_renamed_case_fails(self):
        self.exclusions.write_text('mixed.sqltest missing\n')
        with self.assertRaisesRegex(ValueError, 'exactly one test'):
            self.prepare()

    def test_case_no_longer_requiring_attach_fails(self):
        path = self.suite / 'mixed.sqltest'
        path.write_text(self.original.replace('ATTACH ":memory:" AS aux;', 'SELECT 2;'))
        with self.assertRaisesRegex(ValueError, 'no longer contains ATTACH'):
            self.prepare()

    def test_exact_unsupported_pragma_has_its_own_reason(self):
        for reason, pragma, message in [
            ('ignore-check-constraints', 'ignore_check_constraints=ON',
             'setting ignore_check_constraints is unsupported'),
            ('non-sqlite-cdc', "capture_data_changes_conn='full'",
             'non-SQLite CDC case is outside SQLite compatibility scope'),
        ]:
            with self.subTest(reason=reason):
                self.exclusions.write_text(f'mixed.sqltest unsupported-pragma {reason}\n')
                source = ('test unsupported-pragma {\n'
                          f' PRAGMA {pragma};\n}}\nexpect {{}}\n'
                          'test ordinary { SELECT 1; }\nexpect { 1 }\n')
                (self.suite / 'mixed.sqltest').write_text(source)
                files, count = self.prepare()
                output = files[0].read_text()
                self.assertEqual(count, 1)
                self.assertIn(f'@skip "Granatum: {message}"', output)
                self.assertEqual(output.count('@skip '), 1)
                self.assertNotIn(gate.SKIP, output)
                self.assertIn('test ordinary { SELECT 1; }', output)
                self.assertEqual((self.suite / 'mixed.sqltest').read_text(), source)

    def test_query_only_pragma_does_not_justify_exclusion(self):
        self.exclusions.write_text('mixed.sqltest getter ignore-check-constraints\n')
        (self.suite / 'mixed.sqltest').write_text(
            'test getter {\n PRAGMA ignore_check_constraints;\n}\nexpect { 0 }\n')
        with self.assertRaisesRegex(ValueError, 'no longer contains.*setting'):
            self.prepare()

    def test_pragma_exclusion_fails_if_setting_was_removed(self):
        self.exclusions.write_text('mixed.sqltest known-attach ignore-check-constraints\n')
        with self.assertRaisesRegex(ValueError, 'no longer contains.*ignore_check_constraints'):
            self.prepare()

    def test_unknown_exclusion_reason_fails(self):
        self.exclusions.write_text('mixed.sqltest known-attach arbitrary-reason\n')
        with self.assertRaisesRegex(ValueError, 'unknown exclusion reason'):
            self.prepare()

    def test_duplicate_exclusion_fails(self):
        self.exclusions.write_text('mixed.sqltest known-attach\nmixed.sqltest known-attach\n')
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            self.prepare()


if __name__ == '__main__':
    unittest.main()
