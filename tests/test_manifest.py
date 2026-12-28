"""Static consistency checks for manifest.yaml, qca.yaml and tools/.

These guard the declared plugin surface rather than runtime behaviour. A
marketplace package that ships a tool yaml missing from ``qca.yaml``, or an
author field that disagrees with ``manifest.yaml``, installs but never exposes
the tool, so the mismatch is caught here instead.
"""

from __future__ import annotations

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).parents[1]
EXPECTED_AUTHOR = "zhongchiwork-ops"
EXPECTED_NAME = "qoder-cloud-agents"
EMAIL_RE = re.compile(r"^[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+$")


def _load(relative: str) -> dict:
    return yaml.safe_load((ROOT / relative).read_text(encoding="utf-8"))


def test_manifest_declares_every_required_field():
    manifest = _load("manifest.yaml")
    for key in (
        "author",
        "name",
        "version",
        "type",
        "icon",
        "plugins",
        "privacy",
        "repo",
        "contact",
        "label",
        "description",
        "meta",
    ):
        assert manifest.get(key), f"manifest.yaml: {key} is missing"
    for key in ("version", "arch", "runner"):
        assert manifest["meta"].get(key), f"manifest.yaml: meta.{key} is missing"
    for key in ("language", "version", "entrypoint"):
        assert manifest["meta"]["runner"].get(key), f"manifest.yaml: meta.runner.{key} is missing"
    for locale in ("en_US",):
        assert manifest["label"].get(locale)
        assert manifest["description"].get(locale)


def test_manifest_identity_and_repository_match():
    manifest = _load("manifest.yaml")
    assert manifest["author"] == EXPECTED_AUTHOR
    assert manifest["name"] == EXPECTED_NAME
    assert manifest["repo"] == f"https://github.com/{EXPECTED_AUTHOR}/{EXPECTED_NAME}"
    assert manifest["type"] == "plugin"


def test_manifest_contact_is_a_bare_email():
    manifest = _load("manifest.yaml")
    assert EMAIL_RE.match(manifest["contact"]), manifest["contact"]
    assert "mailto:" not in manifest["contact"]


def test_manifest_versions_are_aligned():
    manifest = _load("manifest.yaml")
    assert manifest["version"] == manifest["meta"]["version"]


def test_manifest_referenced_files_exist():
    manifest = _load("manifest.yaml")
    assert (ROOT / "_assets" / manifest["icon"]).is_file()
    assert (ROOT / manifest["privacy"]).is_file()


def test_declares_the_qoder_api_host():
    manifest = _load("manifest.yaml")
    assert "api.qoder.com" in manifest["network"]["domains"]


def test_provider_declares_the_tools_that_ship():
    manifest = _load("manifest.yaml")
    provider = _load("qca.yaml")
    assert provider["identity"]["author"] == manifest["author"]
    assert provider["identity"]["name"] == manifest["name"]

    declared = provider["tools"]
    assert declared, "qca.yaml declares no tools"
    for entry in declared:
        assert (ROOT / entry).is_file(), f"qca.yaml lists a missing tool: {entry}"

    # Every tool yaml on disk has to be reachable from the provider, otherwise
    # it is dead weight inside the package.
    on_disk = {f"tools/{path.name}" for path in (ROOT / "tools").glob("*.yaml")}
    assert on_disk == set(declared)


def test_extra_python_entrypoints_exist():
    provider = _load("qca.yaml")
    assert (ROOT / provider["extra"]["python"]["source"]).is_file()
    for entry in provider["tools"]:
        doc = _load(entry)
        assert (ROOT / doc["extra"]["python"]["source"]).is_file(), entry


def test_tool_identity_matches_its_file_and_the_manifest():
    manifest = _load("manifest.yaml")
    for entry in _load("qca.yaml")["tools"]:
        doc = _load(entry)
        identity = doc["identity"]
        stem = Path(entry).stem
        assert identity["name"] == stem, entry
        assert identity["author"] == manifest["author"], entry
        assert identity["label"]["en_US"], entry
        assert doc["description"]["human"]["en_US"], entry
