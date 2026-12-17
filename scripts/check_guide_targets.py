#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Check literal Cargo package and target selections in current top-level guides."""
import argparse
import json
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
HISTORICAL = {'PERF_BASELINE.md', 'ENGINE_STRESS_REPORT.md'}
COMMAND = re.compile(r'\bcargo[ \t]+(?:build|check|test|run|bench|clippy)\b[^`\n;&|]*')
PACKAGE = re.compile(r'(?<!\S)(?:-p|--package)(?:\s+|=)([\w-]+)')
TARGET = re.compile(r'(?<!\S)--(test|example|bench|bin)(?:\s+|=)([\w-]+)')


def selections(text):
    for command in COMMAND.finditer(re.sub(r'\\\r?\n', ' ', text)):
        args = re.split(r'\s+--(?:\s|$)', command.group(), maxsplit=1)[0]
        packages = PACKAGE.findall(args)
        if packages:
            yield packages, TARGET.findall(args)


def check(metadata, guides):
    members = set(metadata['workspace_members'])
    packages = {p['name']: {(kind, t['name']) for t in p['targets'] for kind in t['kind']}
                for p in metadata['packages'] if p['id'] in members}
    errors = []
    commands = targets = 0
    for path, text in guides:
        for names, selected in selections(text):
            commands += 1
            for name in names:
                if name not in packages:
                    errors.append(f'{path}: missing workspace package {name}')
            for kind, target in selected:
                targets += 1
                if not any((kind, target) in packages.get(name, ()) for name in names):
                    errors.append(f'{path}: missing --{kind} {target} for {names}')
    if not commands or not targets:
        errors.append('no named Cargo commands or targets found')
    if errors:
        raise ValueError('\n'.join(errors))
    return commands, targets


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--readmes-only', action='store_true', help='checkout without the docs submodule')
    args = parser.parse_args()
    metadata = json.loads(subprocess.check_output(
        ['cargo', 'metadata', '--offline', '--locked', '--no-deps', '--format-version=1'], cwd=ROOT))
    groups = {'READMEs': [ROOT / 'README.md', ROOT / 'README_CN.md']}
    if not args.readmes_only:
        groups['docs'] = sorted(path for path in (ROOT / 'docs').glob('*.md') if path.name not in HISTORICAL)
    for group, guides in groups.items():
        commands, targets = check(metadata, ((path.name, path.read_text(encoding='utf-8')) for path in guides))
        print(f'{group}: checked {commands} Cargo commands and {targets} named targets in {len(guides)} files')


if __name__ == '__main__':
    try:
        main()
    except ValueError as error:
        sys.exit(str(error))
