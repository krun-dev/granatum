#!/usr/bin/env python3
"""在临时副本中标注已知产品边界，保留 SQLTest 的显式 skipped 结果。"""
import argparse
from pathlib import Path
import re
import subprocess
import sys
import tempfile


SKIP = '@skip "Granatum: ATTACH across database streams is unsupported"\n'

# Reasons are deliberately finite. An exclusion is pinned to one named case
# and must still contain the specific unsupported operation when the corpus changes.
EXCLUSION_REASONS = {
    'attach': (SKIP, r'^\s*ATTACH\s', 'ATTACH'),
    'ignore-check-constraints': (
        '@skip "Granatum: setting ignore_check_constraints is unsupported"\n',
        r'^\s*PRAGMA\s+ignore_check_constraints\s*(?:=|\()',
        'PRAGMA ignore_check_constraints setting'),
    'non-sqlite-cdc': (
        '@skip "Granatum: non-SQLite CDC case is outside SQLite compatibility scope"\n',
        r'^\s*PRAGMA\s+capture_data_changes_conn\s*(?:=|\()',
        'PRAGMA capture_data_changes_conn setting'),
}


def entries(path):
    return [line.strip() for line in path.read_text().splitlines()
            if line.strip() and not line.lstrip().startswith('#')]


def prepare_suite(suite, manifest, exclusions, destination):
    files = entries(manifest)
    if not files or len(files) != len(set(files)):
        raise ValueError('SQLTest file manifest is empty or contains duplicates')
    excluded = {}
    for line in entries(exclusions):
        parts = line.split()
        if len(parts) not in (2, 3):
            raise ValueError(f'invalid SQLTest exclusion: {line}')
        filename, name = parts[:2]
        reason = parts[2] if len(parts) == 3 else 'attach'
        if reason not in EXCLUSION_REASONS:
            raise ValueError(f'unknown exclusion reason: {reason}')
        if filename not in files or (filename, name) in excluded:
            raise ValueError(f'duplicate or unselected SQLTest exclusion: {line}')
        excluded[filename, name] = (reason, False)
    paths = []
    for filename in files:
        relative = Path(filename)
        if relative.is_absolute() or '..' in relative.parts:
            raise ValueError(f'invalid SQLTest file path: {filename}')
        source = (suite / relative).read_text()
        for (file, name), (reason, _) in excluded.items():
            if file != filename:
                continue
            header = re.compile(r'^test[ \t]+' + re.escape(name) + r'[ \t]*\{', re.M)
            matches = list(header.finditer(source))
            if len(matches) != 1:
                raise ValueError(f'exclusion must match exactly one test: {file}: {name}')
            match = matches[0]
            # Removed/changed unsupported operations require a fresh review;
            # never silently hide a now-supported case, including expect-error tests.
            following = re.search(r'^test[ \t]+', source[match.end():], re.M)
            end = match.end() + following.start() if following else len(source)
            skip, required, operation = EXCLUSION_REASONS[reason]
            if not re.search(required, source[match.end():end], re.I | re.M):
                raise ValueError(f'excluded case no longer contains {operation}: {file}: {name}')
            source = source[:match.start()] + skip + source[match.start():]
            excluded[file, name] = (reason, True)
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(source)
        paths.append(target)
    if not all(applied for _, applied in excluded.values()):
        raise ValueError('SQLTest exclusions were not applied')
    return paths, len(excluded)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('suite', type=Path)
    parser.add_argument('manifest', type=Path)
    parser.add_argument('exclusions', type=Path)
    parser.add_argument('runner')
    parser.add_argument('options', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='granatum-sqltests-') as directory:
        paths, skipped = prepare_suite(args.suite, args.manifest, args.exclusions, Path(directory))
        print(f'Granatum SQLTest: {len(paths)} files, {skipped} explicit product-boundary exclusions '
              '(reported as skipped; upstream corpus unchanged)', file=sys.stderr)
        return subprocess.run([args.runner, 'run', *map(str, paths), *args.options]).returncode


if __name__ == '__main__':
    try:
        sys.exit(main())
    except (OSError, ValueError) as error:
        sys.exit(f'SQLTest gate: {error}')
