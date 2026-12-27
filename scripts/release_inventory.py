# SPDX-License-Identifier: AGPL-3.0-only
"""Validate Cargo lock identities and describe the union of the packaged graphs."""
from collections import defaultdict
import json
import re
import tomllib
from urllib.parse import quote

from release_registry import CRATES_IO, EXTERNAL_PARROT_CRATES, is_local_release_member


def format_key(key):
    name, version, source = key
    return f'{name} {version}' + (f' ({source})' if source else '')


def package_key(package):
    return package['name'], package['version'], package.get('source')


def dependency_key(spec, by_name):
    name, space, remainder = spec.partition(' ')
    if not space:
        choices = by_name[name]
    else:
        version, source_marker, source = remainder.partition(' (')
        if source_marker:
            if not source.endswith(')'):
                raise ValueError(f'invalid lock dependency {spec}')
            source = source[:-1]
        else:
            source = None
        choices = [key for key in by_name[name]
                   if key[1] == version and (source is None or key[2] == source)]
    if len(choices) != 1:
        raise ValueError(f'ambiguous lock dependency {spec}')
    return choices[0]


def graph(text):
    packages = {}
    by_name = defaultdict(list)
    for package in tomllib.loads(text)['package']:
        key = package_key(package)
        if key in packages:
            raise ValueError(f'duplicate lock identity: {format_key(key)}')
        packages[key] = package
        by_name[key[0]].append(key)
    edges = {}
    for key, package in packages.items():
        dependencies = set()
        for spec in package.get('dependencies', []):
            dependency = dependency_key(spec, by_name)
            if dependency not in packages or dependency in dependencies:
                raise ValueError(f'{format_key(key)}: invalid or duplicate lock dependency {spec}')
            dependencies.add(dependency)
        edges[key] = dependencies
    return packages, edges


def release_graph(text):
    packages, edges = graph(text)
    for key, package in packages.items():
        if package.get('source') is None:
            if not is_local_release_member(package['name']):
                raise ValueError(f'{format_key(key)}: expected a local release member')
            if 'source' in package or 'checksum' in package:
                raise ValueError(f'{format_key(key)}: expected a local release member')
        elif package.get('source') != CRATES_IO or not re.fullmatch('[0-9a-f]{64}', package.get('checksum', '')):
            raise ValueError(f'{format_key(key)}: release dependency lacks a pinned crates.io checksum')
    return packages, edges


def checked_graph(folder, hashes, release):
    pinned, allowed = release
    packages, edges = graph((folder / 'Cargo.lock').read_text())
    roots = []
    registry_root = next(
        (key for key, entry in packages.items()
         if entry.get('source') == CRATES_IO and key not in pinned
         and f'{key[0]}-{key[1]}' == folder.name),
        None,
    )
    if registry_root is not None:
        # Cargo rewrites a root package's dev/test dependency cycle to a
        # registry copy while packaging. It is not a runtime dependency
        # and cannot be checked against the release lock before publish.
        edges.pop(registry_root, None)
        for dependencies in edges.values():
            dependencies.discard(registry_root)
        packages.pop(registry_root)
    def canonical(key):
        if key[2] == CRATES_IO and (key[0], key[1], None) in pinned:
            return key[0], key[1], None
        return key
    normalized_edges = {
        canonical(key): {canonical(child) for child in children}
        for key, children in edges.items()
    }
    for key, entry in packages.items():
        name, version, source = key
        identifier = f'{name}-{version}'
        if source is None:
            if 'checksum' in entry:
                raise ValueError(f'{identifier}: unexpected root checksum')
            roots.append(key)
        else:
            if key in pinned:
                expected = pinned[key].get('checksum')
            elif is_local_release_member(name) and (name, version, None) in pinned:
                expected = hashes.get(identifier + '.crate')
            else:
                expected = None
            if not expected or entry['source'] != CRATES_IO or entry.get('checksum') != expected:
                raise ValueError(f'{folder.name}: wrong archive referenced by lockfile: {identifier}')
        normalized_key = canonical(key)
        if not normalized_edges[normalized_key] <= allowed.get(normalized_key, set()):
            raise ValueError(f'{folder.name}: unpinned dependencies of {identifier}')
    if len(roots) != 1 or f'{roots[0][0]}-{roots[0][1]}' != folder.name:
        raise ValueError(f'{folder.name}: unexpected lockfile roots')
    todo = list(roots)
    seen = set()
    while todo:
        key = todo.pop()
        if key not in seen:
            seen.add(key)
            todo.extend(normalized_edges[canonical(key)] - seen)
    if seen != {canonical(key) for key in packages}:
        raise ValueError(f'{folder.name}: unreachable lockfile entries')
    return normalized_edges


def purl(key):
    name, version, _ = key
    return f'pkg:cargo/{quote(name, safe="")}@{quote(version, safe="")}'


def inventory(folders, hashes, release_text):
    release = release_graph(release_text)
    packages, _ = release
    members = {f'{n}-{v}.crate' for n, v, source in packages
               if source is None and is_local_release_member(n)}
    if set(hashes) != members or {folder.name + '.crate' for folder in folders.values()} != members:
        raise ValueError('release members differ from the pinned inventory')
    edges = defaultdict(set)
    for folder in folders.values():
        for key, children in checked_graph(folder, hashes, release).items():
            edges[key].update(children)
    if edges.keys() != packages.keys():
        raise ValueError(f'incomplete archive inventory: {sorted(packages.keys() - edges.keys())}')
    components, dependencies = [], []
    references = set()
    for key, children in sorted(edges.items()):
        name, version, _ = key
        digest = hashes.get(f'{name}-{version}.crate', packages[key].get('checksum'))
        if not re.fullmatch('[0-9a-f]{64}', digest or ''):
            raise ValueError(f'{key}: missing archive digest')
        ref = purl(key)
        if ref in references:
            raise ValueError(f'duplicate SBOM reference: {ref}')
        references.add(ref)
        components.append({'type': 'library', 'name': name, 'version': version,
                           'bom-ref': ref, 'purl': ref, 'hashes': [{'alg': 'SHA-256', 'content': digest}]})
        dependencies.append({'ref': ref, 'dependsOn': sorted(map(purl, children))})
    bom = {'bomFormat': 'CycloneDX', 'specVersion': '1.5', 'version': 1,
           'components': components, 'dependencies': dependencies}
    return (json.dumps(bom, indent=2, sort_keys=True) + '\n').encode()
