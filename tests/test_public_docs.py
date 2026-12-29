"""Check public Markdown contracts in the existing unittest gate."""

import json
from pathlib import Path
import re
import unittest

from pydantic import TypeAdapter

from babojubus.core._incident_review import AuditPage, validate_result_page
from babojubus.configuration.settings import Config
from babojubus.dispatch._dispatcher_contract import WorkerDirectory
from babojubus.prepare.manifest import DESTINATION_MANIFEST_VERSION
from babojubus.dispatch.profiles import Catalog


ROOT = Path(__file__).resolve().parents[1]
README = ROOT / "README.md"
REFERENCE = ROOT / "docs/reference.md"
ARCHITECTURE = ROOT / "docs/architecture.md"
DOT = ROOT / "dot-instructions.md"


def prose(path):
    return re.sub(r"^```.*?^```$", "", path.read_text(encoding="utf-8"), flags=re.M | re.S)


def anchors(path):
    # Simple ATX headings used by these guides.
    for heading in re.findall(r"^#+ (.+)$", prose(path), re.M):
        yield re.sub(r"[^\w -]", "", heading.lower()).replace(" ", "-")


def decision_rows(text, header):
    """Read one simple Markdown table, including tables in the quoted Dot prompt."""
    lines = [line.removeprefix("> ").strip() for line in text.splitlines()]
    start = lines.index(header) + 1
    if lines[start].strip("| -") or lines[start].count("|") != header.count("|"):
        raise AssertionError(f"Invalid table separator for {header}")
    rows = []
    for line in lines[start + 1:]:
        if not line.startswith("|"):
            break
        rows.append(tuple(cell.strip() for cell in line[1:-1].split("|")))
    return rows


class PublicDocsTests(unittest.TestCase):
    def test_local_links_and_fragments(self):
        guides = set((ROOT / "docs").rglob("*.md"))
        skills = ROOT / "skills"
        for path in (README, DOT, *guides, *skills.rglob("*.md")):
            boundary = skills / path.relative_to(skills).parts[0] if path.is_relative_to(skills) else ROOT
            for link in re.findall(r"\[[^\]]+\]\(([^)]+)\)", prose(path)):
                if link.startswith("https://"):
                    continue
                with self.subTest(path=path.name, link=link):
                    name, _, fragment = link.partition("#")
                    target = (path.parent / name).resolve() if name else path
                    self.assertTrue(target.is_relative_to(boundary) and target.exists())
                    if fragment:
                        self.assertIn(fragment, set(anchors(target)))

    def test_guides_reachable_from_readme(self):
        pending = [README]
        visited = set()
        while pending:
            path = pending.pop()
            if path in visited:
                continue
            visited.add(path)
            for name in re.findall(r"\[[^\]]+\]\(([^)#]+\.md)(?:#[^)]*)?\)", prose(path)):
                target = (path.parent / name).resolve()
                if target.is_relative_to(ROOT / "docs") and target.is_file():
                    pending.append(target)
        self.assertFalse(set((ROOT / "docs").rglob("*.md")) - visited)

    def test_approval_versions(self):
        rows = decision_rows(prose(REFERENCE), "| Dispatcher mode | Task | Manifest | Destination check |")
        self.assertCountEqual([row[:3] for row in rows], [
            ("Standalone", "v2", f"v{DESTINATION_MANIFEST_VERSION}"),
            ("Remote", "v2", f"v{DESTINATION_MANIFEST_VERSION}"),
        ])

        for mode, _, _, binding in rows:
            with self.subTest(mode=mode):
                if mode == "Standalone":
                    self.assertIn("config path", binding)
                    self.assertIn("database path", binding)
                else:
                    for field in ("origin", "hub_id", "node_id", "protocol_version"):
                        self.assertIn(f"`{field}`", binding)

    def test_review_access_contract(self):
        self.assertIn("docs/reference.md#task-access", prose(README))
        self.assertIn("reference.md#task-access", prose(ARCHITECTURE))
        access = prose(REFERENCE).split("### Task access\n", 1)[1].split("\n### ", 1)[0]
        self.assertIn("`allowed_paths`", access)
        for path, text in ((REFERENCE, access), (DOT, prose(DOT))):
            with self.subTest(path=path.name):
                self.assertCountEqual(decision_rows(text, "| Situation | Source policy |"), [
                    ("Default or snapshot-only request", "Snapshot only"),
                    ("Independent verification of repository, pinned SHAs and exact `committed_paths`",
                     "Snapshot + read-only connected GitHub"),
                    ("Missing paths, uncertain origin, pins or access", "Snapshot only, report limitation"),
                    ("Uncommitted changes, attachments or `.dot-bridge/diff.patch`", "Snapshot only"),
                    ("Conflicting versions", "Keep separate, preserve snapshot"),
                ])

    def test_dot_result_decisions(self):
        rows = decision_rows(prose(DOT), "| Substantive answer | Execution evidence | Outcome |")
        self.assertCountEqual(rows, [
            ("Yes", "Verified match", "`completed`"),
            ("Yes", "Missing, partial or mismatched", "`unverified`"),
            ("No", "Any", "`blocked`"),
        ])

    def test_configuration_examples(self):
        readme = README.read_text(encoding="utf-8")
        oauth = json.loads(re.search(r"<<'JSON'\n(.*?)\nJSON\n", readme, re.S)[1])
        Config.model_validate(oauth)
        for path in (README, REFERENCE):
            for block in re.findall(r"```json\n(.*?)\n```", path.read_text(encoding="utf-8"), re.S):
                value = json.loads(block)
                if isinstance(value, dict) and "default_missing" in value:
                    # The Worker list shares a key with a config, but not its shape.
                    self.assertEqual(TypeAdapter(WorkerDirectory).validate_python(value, strict=True), value)
                elif isinstance(value, dict) and "workers" in value:
                    Config.model_validate({**oauth, **value} if "smtp" in value else value)
                if isinstance(value, dict) and "profiles" in value:
                    Catalog.model_validate(value)

    def test_incident_examples_match_the_result_and_audit_contracts(self):
        pages = {}
        for block in re.findall(r"```json\n(.*?)\n```", REFERENCE.read_text(encoding="utf-8"), re.S):
            value = json.loads(block)
            if isinstance(value, dict):
                pages |= {name: value for name in ("results", "events") if name in value}
        page, audit = pages["results"], pages["events"]
        validate_result_page(page, page["worker"], page["from_utc"], page["until_utc"], 50, None)
        self.assertEqual(TypeAdapter(AuditPage).validate_python(audit, strict=True), audit)
