# SPDX-License-Identifier: AGPL-3.0-only
import io
from pathlib import Path
import re
import tarfile
import tempfile
import tomllib
import unittest

from source_download import verify_members


class SourceVersion(unittest.TestCase):
    def test_orchestration_embedded_files_are_in_source_offer(self):
        root = Path(__file__).resolve().parents[3]
        listing = root / "apps/websearch/source-files.txt"
        files = {root / line.split(" ", 1)[1] for line in listing.read_text().splitlines()}
        embedded = re.compile(r'include_(?:bytes|str)!\s*\(\s*"([^"]+)"')
        for source in (root / "crates/parrot-orchestration").glob("*/src/**/*.rs"):
            for name in embedded.findall(source.read_text()):
                with self.subTest(source=source, name=name):
                    self.assertIn((source.parent / name).resolve(), files)

    def test_workspace_test_targets_are_in_source_offer(self):
        # Cargo metadata can silently omit missing targets that cargo build
        # rejects when parsing the workspace in a downloaded source tree.
        root = Path(__file__).resolve().parents[3]
        listing = root / "apps/websearch/source-files.txt"
        files = {Path(line.split(" ", 1)[1]) for line in listing.read_text().splitlines()}
        for manifest in sorted(files):
            if manifest.name != "Cargo.toml" or manifest.parts[0] not in {"crates", "apps"}:
                continue
            package = tomllib.loads((root / manifest).read_text())
            for target in package.get("test", []):
                with self.subTest(manifest=manifest, target=target):
                    name = target["name"]
                    paths = ([target["path"]] if "path" in target else
                             [f"tests/{name}.rs", f"tests/{name}/main.rs"])
                    self.assertTrue(any(manifest.parent / path in files for path in paths),
                                    f"missing test source in download: {paths}")

    def test_archive_with_same_version_label_and_other_source_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            app = root / "apps/websearch"
            app.mkdir(parents=True)
            listing = "644 apps/websearch/main.rs\n"
            (app / "source-files.txt").write_text(listing)
            main = app / "main.rs"
            main.write_bytes(b"fn main() {}")
            main.chmod(0o644)
            body = io.BytesIO()
            with tarfile.open(fileobj=body, mode="w:gz") as archive:
                archive.add(main, arcname="parrot-websearch/apps/websearch/main.rs")
            verify_members(body.getvalue(), root)
            main.write_bytes(b"fn main() { }")
            with self.assertRaisesRegex(ValueError, "source differs"):
                verify_members(body.getvalue(), root)
