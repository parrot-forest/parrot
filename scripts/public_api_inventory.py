#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Rustdoc JSON 60 inventory. Compare separately compiled, locked consumers."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]
PACKAGES = {"parrot-actor": "parrot", "parrot-api": "parrot_api",
            "parrot-api-derive": "parrot_api_derive", "parrot-app": "parrot_app",
            "parrot-remote": "parrot_remote"}


def digest(obj):
    return hashlib.sha256(json.dumps(obj, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def rustdoc(manifest, package, features=(), offline=True):
    # Only the rustdoc JSON step requires unstable options on the validation compiler.
    args = ["cargo", "rustdoc", "--lib", "--locked", "--manifest-path", str(manifest), "-p", package]
    if offline:
        args.append("--offline")
    if "no-default" in features:
        args.append("--no-default-features")
        features = tuple(f for f in features if f != "no-default")
    if features:
        args += ["--features", ",".join(features)]
    args += ["--", "-Z", "unstable-options", "--document-hidden-items", "--output-format", "json"]
    subprocess.run(args, cwd=ROOT, env=dict(os.environ, RUSTC_BOOTSTRAP="1"), check=True)
    path = Path(os.environ["CARGO_TARGET_DIR"]) / "doc" / (PACKAGES[package] + ".json")
    data = json.loads(path.read_bytes())
    if data["format_version"] != 60 or data["index"][str(data["root"])]["name"] != PACKAGES[package]:
        raise ValueError(f"unexpected rustdoc schema or root for {package}")
    return data


def public_items(data):
    index, paths = data["index"], data["paths"]
    found = {}

    def normalize(node):
        # Local numeric IDs are assigned by traversal order. Names and type
        # paths survive independent rustdoc invocations.
        if isinstance(node, list):
            return [normalize(item) for item in node]
        if not isinstance(node, dict):
            return node
        result = {}
        for key, value in node.items():
            if key in {"items", "impls", "implementations", "variants", "has_body"}:
                continue
            if key in {"tuple", "fields"} and isinstance(value, list):
                result[key] = [index.get(str(i), {}).get("name") for i in value]
            elif key == "id":
                result[key] = paths.get(str(value), {}).get("path", node.get("path"))
            else:
                result[key] = normalize(value)
        return result

    def walk(identity, parent, chain, rename=None, inherited=False, hidden=False):
        if identity is None or identity in chain:
            return
        item = index.get(str(identity))
        if not item or item["crate_id"] != 0:
            return
        kind, obj = next(iter(item["inner"].items()))
        if not inherited and item["visibility"] != "public" and kind != "variant":
            return
        name = rename or item["name"]
        hidden |= any("hidden" in str(a) for a in item["attrs"])
        chain = chain | {identity}
        if kind == "use":
            name = obj["name"]
            target = index.get(str(obj["id"]))
            if obj["is_glob"]:
                if target and target["crate_id"] == 0 and "module" in target["inner"]:
                    for child in target["inner"]["module"]["items"]:
                        walk(child, parent, chain, hidden=hidden)
                    return
                name = obj["source"] + "::*"
            elif target and target["crate_id"] == 0:
                walk(obj["id"], parent, chain, name, True, hidden)
                return
        if name is None:
            raise ValueError(f"unnamed {kind} under {parent}")
        path = (parent + "::" if parent else "") + name
        key = path + " " + kind
        signature = normalize(obj)
        if key in found and found[key][0] != signature:
            raise ValueError("ambiguous path " + key)
        found[key] = (signature, hidden)
        if kind in {"trait", "module"}:
            for child in obj["items"]:
                walk(child, path, chain, inherited=kind == "trait", hidden=hidden)
        if kind == "enum":
            for child in obj["variants"]:
                walk(child, path, chain, inherited=True, hidden=hidden)
        if kind in {"struct", "union", "variant"}:
            form = obj.get("kind", {})
            members = obj.get("fields", [])
            if isinstance(form, dict):
                members = form.get("tuple", form.get("plain", form.get("struct", {})).get("fields", []))
            for child in members:
                walk(child, path, chain, inherited=kind == "variant", hidden=hidden)
        if not isinstance(obj, dict):
            return
        for impl_id in obj.get("impls", []):
            impl = index[str(impl_id)]["inner"]["impl"]
            if impl["trait"] is None:
                for child in impl["items"]:
                    walk(child, path, chain, hidden=hidden)
                continue
            # Record the public trait surface, including auto/blanket and negative impls.
            # Rustdoc gives synthetic items different numeric IDs per build.
            trait = impl["trait"]
            display = "::".join(paths.get(str(trait["id"]), {}).get("path", [trait["path"]]))
            normalized = normalize(impl)
            identity = digest([normalized["trait"], normalized["for"], normalized["blanket_impl"]])
            label = "auto" if impl["is_synthetic"] else "blanket" if impl["blanket_impl"] else "explicit"
            if impl["is_negative"]:
                label = "negative-" + label
            tag = f"{path} as {display}#{identity[:16]} {label}_impl"
            normalized["members"] = {
                child["name"]: normalize(child["inner"]) for child in
                (index[str(i)] for i in impl["items"]) if child["name"]
            }
            if tag in found and found[tag][0] != normalized:
                raise ValueError("ambiguous trait implementation " + tag)
            found[tag] = (normalized, hidden)

    walk(data["root"], "", frozenset(), inherited=True)
    if len(found) < 2:
        raise ValueError("empty public inventory")
    return found


def layer(path):
    if " as parrot_api::engine::" in path or "::__parrot_engine_binding" in path:
        return "engine"
    if path.startswith("parrot_app"):
        return "application"
    if path.startswith("parrot_remote") or "::RemoteMessage" in path:
        return "remote"
    if (path.startswith(("parrot_api::engine", "parrot_api::runtime"))
            or any(("::" + part) in path for part in ("Engine", "AsyncEngine", "ActixEngine",
                    "ErasedActor", "ActorRefErased", "RuntimeActor", "BoxedActorRefErased",
                    "TokioActorRuntime", "SpawnOptions", "BoxedResult"))):
        return "engine"
    return "actor"


def collect(manifest, packages, features=(), offline=True):
    records = {}
    for package in packages:
        records.update(public_items(rustdoc(manifest, package, features, offline)))
    wildcard = "parrot::parrot_api_derive::* use"
    if wildcard in records:
        _, hidden = records.pop(wildcard)
        macros = [k.split("::")[1].split()[0] for k in records if k.startswith("parrot_api_derive::")
                  and k.endswith(" proc_macro")]
        if not macros:
            raise ValueError("unresolved macro exports")
        for name in macros:
            records[f"parrot::{name} use"] = ({"source": "parrot_api_derive::" + name}, hidden)
    for key, (item, hidden) in list(records.items()):
        if key.endswith("::* use"):
            raise ValueError(f"unresolved glob: {key}")
        if key.endswith(" use") and item["source"].startswith("parrot_api_derive::"):
            records[key] = ({"source": item["source"]}, hidden)
    return records


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--published", type=Path)
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--classify", type=Path,
                        help="re-classify an existing snapshot without regenerating rustdoc")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--extended", action="store_true")
    parser.add_argument("--fetch", action="store_true")
    args = parser.parse_args()
    if args.classify:
        save(json.loads(args.classify.read_bytes()), args.output)
        return
    if args.published is None or args.candidate is None:
        parser.error("provide published and candidate manifests or --classify")
    common = list(PACKAGES)[:3]
    old = collect(args.published, common)
    current = collect(args.candidate, common)
    changes = {"added": sorted(current.keys() - old.keys()), "removed": sorted(old.keys() - current.keys()),
               "changed": sorted(k for k in current.keys() & old.keys() if old[k] != current[k])}
    summary = {"changes": {k: len(v) for k, v in changes.items()}, "published": len(old),
               "candidate": len(current), "published_digest": digest(old),
               "candidate_digest": digest(current)}
    profiles = {"consumer": current}
    if args.extended:
        for package, flags in [
            ("parrot-app", ()), ("parrot-app", ("host",)), ("parrot-app", ("postgres",)),
            ("parrot-app", ("wasm",)), ("parrot-app", ("dylib",)),
            ("parrot-app", ("host", "postgres", "wasm", "dylib")),
            ("parrot-remote", ()), ("parrot-remote", ("mem",)),
            ("parrot-api", ("remote",)), ("parrot-api", ("remote-protobuf",)),
            ("parrot-actor", ("parrot_envelope_legacy",)),
            ("parrot-actor", ("actor-macros",)),
            ("parrot-actor", ("actor-macros", "parrot_envelope_legacy")),
            ("parrot-api-derive", ("actor-macros",)),
            ("parrot-remote", ("no-default", "mem")),
            ("parrot-remote", ("no-default",)),
            ("parrot-app", ("host", "postgres", "wasm")),
            ("parrot-app", ("host", "postgres", "dylib")),
            ("parrot-app", ("host", "wasm", "dylib")),
        ]:
            label = package + "/" + ("+".join(flags) or "default")
            profiles[label] = collect(ROOT / "Cargo.toml", [package], flags, not args.fetch)
    rows = {}
    for profile, items in profiles.items():
        for path, (signature, hidden) in items.items():
            bucket = rows.setdefault(path, {"profiles": {}})
            key = ("hidden:" if hidden else "public:") + digest(signature)
            bucket["profiles"].setdefault(key, []).append(profile)
    changed = {key: {"old": old[key], "new": current[key]} for key in changes["changed"]}
    published = {path: (digest(sig), hidden) for path, (sig, hidden) in old.items()}
    summary["profiles"] = {name: len(items) for name, items in profiles.items()}
    save({"summary": summary, "differences": changes, "details": changed,
          "published": published, "entries": rows}, args.output)


def save(data, output):
    rows, old, summary = data["entries"], data["published"], data["summary"]
    profiles = Counter()
    for path, row in rows.items():
        row["layer"] = layer(path)
        row["owner"] = {"actor": "actor-api", "application": "app-runtime",
                        "engine": "engine-spi", "remote": "remote-protocol"}[row["layer"]]
        labels = [label for names in row["profiles"].values() for label in names]
        if not labels or len(set(labels)) != len(labels) or path.endswith("::* use"):
            raise ValueError(f"ambiguous export or profile: {path}")
        profiles.update(labels)
        if all(key.startswith("hidden:") for key in row["profiles"]):
            row["stability"] = "hidden-compat"
        elif path in old:
            row["stability"] = "published-compat"
        else:
            row["stability"] = "candidate"
        if path.endswith(" proc_macro") or (path.endswith(" use") and
                any(path.endswith("::" + name + " use") for name in
                    ("actor", "Message", "MessageDerive", "ParrotActor", "ParrotTypedActor", "RemoteMessage"))):
            row["expansion"] = "parrot-api or parrot-actor::api"
        if path.endswith(" macro"):
            row["expansion"] = "$crate::logging" if path.startswith("parrot::") else "$crate::message, $crate::types"
    if dict(profiles) != summary["profiles"] or len(old) != summary["published"]:
        raise ValueError("missing inventory rows")
    summary["counts"] = dict(Counter(row["layer"] for row in rows.values()))
    with output.open("x", encoding="utf8") as out:
        json.dump(data, out, ensure_ascii=False, sort_keys=True)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
