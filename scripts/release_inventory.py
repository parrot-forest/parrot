# SPDX-License-Identifier: AGPL-3.0-only
"""Validate Cargo lock identities and describe the union of the packaged graphs."""
from collections import defaultdict
import json
import re
import tomllib
from urllib.parse import quote

from release_registry import CRATES_IO

EXTERNAL_PARROT_CRATES = frozenset({'parrot-scheme-rust', 'parrot-scheme-host-metadata'})


def is_local_release_member(name):
    return name.startswith('parrot-') and name not in EXTERNAL_PARROT_CRATES


def graph(text):
    packages = {}
    by_name = defaultdict(list)
    for package in tomllib.loads(text)['package']:
        name = package['name']
        key = (name, package['version'])
        if key in packages:
            raise ValueError(f'duplicate lock identity: {key}')
        packages[key] = package
        by_name[name].append(key)
    edges = {}
    for key, package in packages.items():
        dependencies = set()
        for spec in package.get('dependencies', []):
            # Catalogs use one registry and disambiguate repeated names by version.
            name, space, version = spec.partition(' ')
            choices = by_name[name] if not space else [(name, version)]
            if len(choices) != 1 or choices[0] not in packages or choices[0] in dependencies:
                raise ValueError(f'{key}: invalid or ambiguous lock dependency {spec}')
            dependencies.add(choices[0])
        edges[key] = dependencies
    return packages, edges


def release_graph(text):
    packages, edges = graph(text)
    for key, package in packages.items():
        if is_local_release_member(package['name']):
            if 'source' in package or 'checksum' in package:
                raise ValueError(f'{key}: expected a local release member')
        elif package.get('source') != CRATES_IO or not re.fullmatch('[0-9a-f]{64}', package.get('checksum', '')):
            raise ValueError(f'{key}: release dependency lacks a pinned crates.io checksum')
    return packages, edges


def checked_graph(folder, hashes, release):
    pinned, allowed = release
    packages, edges = graph((folder / 'Cargo.lock').read_text())
    roots = []
    for key, entry in packages.items():
        name, version = key
        identifier = f'{name}-{version}'
        if 'source' not in entry:
            if 'checksum' in entry:
                raise ValueError(f'{identifier}: unexpected root checksum')
            roots.append(key)
        else:
            if is_local_release_member(name):
                expected = hashes.get(identifier + '.crate')
            else:
                expected = pinned.get(key, {}).get('checksum')
            if not expected or entry['source'] != CRATES_IO or entry.get('checksum') != expected:
                raise ValueError(f'{folder.name}: wrong archive referenced by lockfile: {identifier}')
        if not edges[key] <= allowed.get(key, set()):
            raise ValueError(f'{folder.name}: unpinned dependencies of {identifier}')
    if len(roots) != 1 or '-'.join(roots[0]) != folder.name:
        raise ValueError(f'{folder.name}: unexpected lockfile roots')
    todo = list(roots)
    seen = set()
    while todo:
        key = todo.pop()
        if key not in seen:
            seen.add(key)
            todo.extend(edges[key] - seen)
    if seen != packages.keys():
        raise ValueError(f'{folder.name}: unreachable lockfile entries')
    return edges


def purl(key):
    name, version = key
    return f'pkg:cargo/{quote(name, safe="")}@{quote(version, safe="")}'


def inventory(folders, hashes, release_text):
    release = release_graph(release_text)
    packages, _ = release
    members = {f'{n}-{v}.crate' for n, v in packages if is_local_release_member(n)}
    if set(hashes) != members or {folder.name + '.crate' for folder in folders.values()} != members:
        raise ValueError('release members differ from the pinned inventory')
    edges = defaultdict(set)
    for folder in folders.values():
        for key, children in checked_graph(folder, hashes, release).items():
            edges[key].update(children)
    if edges.keys() != packages.keys():
        raise ValueError(f'incomplete archive inventory: {sorted(packages.keys() - edges.keys())}')
    components, dependencies = [], []
    for key, children in sorted(edges.items()):
        name, version = key
        digest = hashes.get(f'{name}-{version}.crate', packages[key].get('checksum'))
        if not re.fullmatch('[0-9a-f]{64}', digest or ''):
            raise ValueError(f'{key}: missing archive digest')
        ref = purl(key)
        components.append({'type': 'library', 'name': name, 'version': version,
                           'bom-ref': ref, 'purl': ref, 'hashes': [{'alg': 'SHA-256', 'content': digest}]})
        dependencies.append({'ref': ref, 'dependsOn': sorted(map(purl, children))})
    bom = {'bomFormat': 'CycloneDX', 'specVersion': '1.5', 'version': 1,
           'components': components, 'dependencies': dependencies}
    return (json.dumps(bom, indent=2, sort_keys=True) + '\n').encode()
