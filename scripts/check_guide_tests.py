#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Check explicit libtest targets and filters in current guides against real binaries."""
import argparse
from collections import defaultdict
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import tempfile

from check_guide_targets import COMMAND, HISTORICAL, PACKAGE, ROOT
from list_compiled_tests import inventory


@dataclass(frozen=True)
class Selection:
    source: str
    command: str
    group: tuple
    targets: tuple
    filters: tuple
    exact: bool
    mode: str


def parse(source, command):
    words = shlex.split(command)[2:]
    split = words.index('--') if '--' in words else len(words)
    cargo = argparse.ArgumentParser(allow_abbrev=False, add_help=False)
    cargo.add_argument('-p', '--package', required=True)
    for flag in ('locked', 'offline', 'release', 'no-default-features', 'all-features',
                 'lib', 'tests', 'all-targets', 'quiet', 'no-fail-fast'):
        cargo.add_argument('--' + flag, action='store_true')
    cargo.add_argument('--features', action='append', default=[])
    for kind in ('test', 'example', 'bin'):
        cargo.add_argument('--' + kind, action='append', default=[])
    cargo.add_argument('pattern', nargs='?')
    args = cargo.parse_args(words[:split])
    harness = argparse.ArgumentParser(allow_abbrev=False, add_help=False)
    harness.add_argument('--test-threads', type=int)
    harness.add_argument('--nocapture', action='store_true')
    harness.add_argument('--exact', action='store_true')
    mode = harness.add_mutually_exclusive_group()
    for flag in ('ignored', 'include-ignored'):
        mode.add_argument('--' + flag, dest='mode', action='store_const', const=flag)
    harness.add_argument('patterns', nargs='*')
    options = harness.parse_intermixed_args(words[split + 1:])
    filters = ([args.pattern] if args.pattern is not None else []) + options.patterns
    targets = [('--lib',)] if args.lib else []
    for kind in ('test', 'example', 'bin'):
        targets.extend(('--' + kind, name) for name in getattr(args, kind))
    if not targets:
        if filters or options.mode:
            raise ValueError(f'{source}: filtered commands need an explicit target: {command}')
        return None
    # Never pass arbitrary flags, paths or shell fragments from Markdown to Cargo.
    group = ['-p', args.package]
    for flag in ('release', 'no-default-features', 'all-features'):
        if getattr(args, flag.replace('-', '_')):
            group.append('--' + flag)
    for feature in args.features:
        if not re.fullmatch(r'[\w,/-]+', feature) or feature.startswith('-'):
            raise ValueError(f'{source}: unsupported feature selection {feature!r}')
        group.extend(['--features', feature])
    for name in [args.package, *(t[1] for t in targets if len(t) == 2)]:
        if not re.fullmatch(r'[\w][\w-]*', name):
            raise ValueError(f'{source}: unsupported package or target {name!r}')
    if any(not text for text in filters):
        raise ValueError(f'{source}: empty test filter')
    return Selection(source, command, tuple(group), tuple(targets), tuple(filters),
                     options.exact, options.mode or 'ordinary')


def selections(guides):
    for source, text in guides:
        for hit in COMMAND.finditer(re.sub(r'\\\r?\n', ' ', text)):
            command = hit.group().strip()
            if re.match(r'cargo\s+test\s', command) and PACKAGE.search(command):
                selected = parse(source, command)
                if selected:
                    yield selected


def build_plan(requests):
    groups = defaultdict(set)
    for request in requests:
        groups[request.group].update(request.targets)
    return {group: [*group, *(arg for target in sorted(targets) for arg in target)]
            for group, targets in sorted(groups.items())}


def index(group, records):
    result = {}
    for record in records:
        kind, = record['kind']
        target = ('--lib',) if kind == 'lib' else ('--' + kind, record['target'])
        key = (group, target)
        if key in result:
            raise ValueError(f'duplicate target {key}')
        result[key] = record
    return result


def audit(requests, compiled):
    rows = []
    errors = []
    for req in requests:
        for target in req.targets:
            record = compiled.get((req.group, target))
            if record is None:
                errors.append(f'{req.source}: no inventory for {req.group} {target}')
                continue
            names = set(record['tests'])
            ignored = set(record['ignored'])
            if req.mode == 'ordinary':
                names -= ignored
            elif req.mode == 'ignored':
                names &= ignored
            # libtest ORs multiple filters. A surviving filter must not hide a stale one.
            for pattern in req.filters or (None,):
                if pattern is None:
                    hits = names
                elif req.exact:
                    hits = names.intersection([pattern])
                else:
                    hits = {name for name in names if pattern in name}
                if not hits:
                    errors.append(f'{req.source}: no runnable tests for {target}, '
                                  f'filter={pattern!r}: {req.command}')
                rows.append(dict(source=req.source, command=req.command, target=target,
                                 pattern=pattern, matches=sorted(hits)))
    if not rows:
        errors.append('no explicit compiled guide targets checked')
    if errors:
        raise ValueError('\n'.join(errors))
    return rows


def compile_group(root, target_dir, flags):
    cmd = ['cargo', 'test', '--locked', '--no-run', '--message-format=json-render-diagnostics',
           '--target-dir', str(target_dir), *flags]
    env = dict(os.environ, CARGO_BUILD_BUILD_DIR=str(target_dir), CARGO_TARGET_DIR=str(target_dir))
    output = subprocess.check_output(cmd, cwd=root, env=env, text=True)
    return inventory(output.splitlines())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True, help='new report file')
    args = parser.parse_args()
    paths = [ROOT / 'README.md', ROOT / 'README_CN.md']
    docs = sorted(p for p in (ROOT / 'docs').glob('*.md') if p.name not in HISTORICAL)
    if not docs:
        parser.error('check out the docs submodule before checking test filters')
    requests = list(selections((p.name, p.read_text(encoding='utf-8')) for p in paths + docs))
    compiled = {}
    with tempfile.TemporaryDirectory(prefix='parrot-guide-tests-') as temp:
        for group, flags in build_plan(requests).items():
            compiled.update(index(group, compile_group(ROOT, Path(temp), flags)))
    rows = audit(requests, compiled)
    with args.output.open('x') as stream:
        json.dump(rows, stream, ensure_ascii=False, indent=2)
    print(f'Checked {len(requests)} explicit commands, {len(rows)} target/filter selections')


if __name__ == '__main__':
    main()
