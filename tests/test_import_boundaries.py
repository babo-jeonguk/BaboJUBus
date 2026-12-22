"""Keep the package's import graph acyclic and pointed at the modules that own each contract."""

import ast
import tempfile
import unittest
from pathlib import Path


PACKAGE = Path(__file__).resolve().parent.parent / "babojubus"
_LOADERS = {"importlib", "pkgutil", "runpy"}
_DATA_MODULES = {"importlib.metadata", "importlib.resources"}  # these only read package data

# Contracts and owners shared by several modules. Each may import only what is listed.
ALLOWED_IMPORTS = {
    "_batch_admission": {"config", "errors", "task_snapshot"},
    "_delivery": {"_wire_rules"},
    "_destination": {"_node_protocol", "errors"},
    "_dispatcher_contract": {
        "_batch_admission", "_delivery", "_destination", "_hub_status", "_task_outcome", "task_snapshot",
    },
    "_maintenance_publication": {"_maintenance_errors"},
    "_node_protocol": set(),
    "_profile_contract": set(),
    "_retention_policy": set(),
    "_task_outcome": {"model_catalog"},
    "_wire_rules": {"_encoding"},
    "_work_protocol": {"_wire_rules"},
}

_ASSEMBLY = {"__main__", "runtime"}
_LOCAL_HUB = {"_hub_nodes", "_hub_storage", "_storage", "dispatcher", "doorbell", "queue"}

# Modules that must not reach another one, directly or through any chain.
UNREACHABLE = {
    "_hub_operator": {*_ASSEMBLY, "_storage", "queue", "server"},
    "_hub_replay": {"queue"},
    "_hub_status": {"_notifications", "_storage"},
    "_image_inspection": {*_ASSEMBLY, "queue", "server"},
    "_remote_dispatcher": {*_ASSEMBLY, *_LOCAL_HUB},
    "_storage": {
        *_ASSEMBLY, "_image_inspection", "_notifications", "_offline_migration", "config",
        "hub_maintenance", "queue", "server", "task_snapshot",
    },
    "config": {"_hub_storage", "_storage"},
    "hub_delivery": {*_ASSEMBLY, "server"},
    "hub_maintenance": {*_ASSEMBLY, "server"},
    "prepare": _LOCAL_HUB,
    "remote": {*_ASSEMBLY, *_LOCAL_HUB, "_dispatch_target", "profiles"},
    "server": {*_ASSEMBLY, "_remote_dispatcher", "dispatcher", "doorbell"},
    "task_snapshot": {*_LOCAL_HUB, "profiles", "remote"},
}


def _module_name(root: Path, path: Path) -> str:
    parts = [root.name, *path.relative_to(root).with_suffix("").parts]
    if parts[-1] == "__init__":
        parts.pop()
    return ".".join(parts)


def _resolve(name: str, modules: set[str]) -> str | None:
    """Return the nearest package module that provides a dotted name."""
    while name:
        if name in modules:
            return name
        name = name.rpartition(".")[0]
    return None


def package_edges(root: Path) -> dict[str, set[str]]:
    """Collect every explicit internal import, in any scope, without running the package."""
    paths: dict[str, Path] = {}
    for path in sorted(root.rglob("*.py")):
        name = _module_name(root, path)
        if name in paths:
            raise AssertionError(f"{paths[name]} and {path} share the name {name}.")
        paths[name] = path
    modules = set(paths)
    edges: dict[str, set[str]] = {}
    for module, path in paths.items():
        package = module.rpartition(".")[0]
        targets: set[str] = set()
        tree = ast.parse(path.read_text(encoding="utf-8"), str(path))
        for line in _dynamic_imports(tree):
            raise AssertionError(f"{path.name}:{line} imports a module dynamically.")
        if path.name == "__init__.py" and len(tree.body) > (ast.get_docstring(tree) is not None):
            raise AssertionError(f"{path} must stay empty; import from the module that owns the name.")
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                base = node.module or ""
                if node.level:
                    parents = package.split(".")
                    anchor = ".".join(parents[:len(parents) - node.level + 1])
                    base = f"{anchor}.{base}" if base else anchor
                names = [f"{base}.{alias.name}" for alias in node.names]
            else:
                continue
            targets.update(target for name in names if (target := _resolve(name, modules)) is not None)
        edges[module] = targets
    return edges


def _dynamic_imports(tree: ast.AST) -> list[int]:
    """Find __import__ and imports of the modules that load others by name."""
    lines = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found = any(alias.name.partition(".")[0] in _LOADERS for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names = [f"{node.module}.{alias.name}".split(".") for alias in node.names]
            found = any(
                name[-1] == "__import__"
                or not node.level and name[0] in _LOADERS and ".".join(name[:2]) not in _DATA_MODULES
                for name in names
            )
        elif isinstance(node, (ast.Name, ast.Attribute)):
            found = (node.id if isinstance(node, ast.Name) else node.attr) == "__import__"
        else:
            continue
        if found:
            lines.append(node.lineno)
    return lines


def reachable(edges: dict[str, set[str]], start: str) -> set[str]:
    found: set[str] = set()
    pending = [start]
    while pending:
        for target in edges[pending.pop()]:
            if target not in found:
                found.add(target)
                pending.append(target)
    return found


def cyclic_components(edges: dict[str, set[str]]) -> set[frozenset[str]]:
    """Group modules that reach each other, including a module that imports itself."""
    reach = {module: reachable(edges, module) for module in edges}
    return {
        frozenset(other for other in reach[module] if module in reach[other])
        for module in edges if module in reach[module]
    }


class CollectorTests(unittest.TestCase):
    def edges(self, **sources):
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "pkg"
        for name, source in {"__init__": "", **sources}.items():
            path = root / f"{name.replace('__in__', '/')}.py"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(source, encoding="utf-8")
        return {
            module.removeprefix("pkg."): {target.removeprefix("pkg.") for target in targets}
            for module, targets in package_edges(root).items()
        }

    def test_every_import_form_and_scope_is_an_edge(self):
        forms = {
            "relative": "from .b import name",
            "alias": "from . import b as other",
            "absolute": "import pkg.b as other",
            "absolute_from": "from pkg import b",
            "multiline": "from .b import (\n    one,\n    two,\n)",
            "local": "def load():\n    from .b import name",
            "typing": "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from .b import Name",
            "guarded": "try:\n    from . import b\nexcept ImportError:\n    b = None",
        }
        for label, source in forms.items():
            with self.subTest(form=label):
                self.assertEqual(self.edges(a=source, b="")["a"], {"b"})

    def test_imports_from_outside_the_package_are_not_edges(self):
        edges = self.edges(a="import json\nfrom pathlib import Path", b="")
        self.assertEqual(edges, {"pkg": set(), "a": set(), "b": set()})

    def test_a_package_initialiser_may_hold_only_a_docstring(self):
        # Any name bound there could hide a module or re-export an upper one.
        for source in (
            "VERSION = 1", "import queue", "from . import a", "from .a import name",
            "from .a import *", "def make_a():\n    a = []\n    return a",
        ):
            for package in ("__init__", "sub__in____init__"):
                with self.subTest(source=source, package=package), \
                        self.assertRaisesRegex(AssertionError, "must stay empty"):
                    self.edges(**{package: source, "a": ""})
        self.assertEqual(self.edges(__init__='"""Describe the package."""', a="import pkg")["a"], {"pkg"})

    def test_a_module_and_a_package_may_not_share_a_name(self):
        with self.assertRaisesRegex(AssertionError, "share the name pkg.sub"):
            self.edges(sub="", sub__in____init__="import queue")

    def test_subpackage_imports_resolve_from_their_own_package(self):
        edges = self.edges(top="", sub__in____init__="", sub__in__leaf="from ..top import x\nfrom . import peer",
                           sub__in__peer="")
        self.assertEqual(edges["sub.leaf"], {"top", "sub.peer"})

    def test_cycles_and_self_imports_are_reported_but_chains_are_not(self):
        self.assertEqual(cyclic_components(self.edges(a="from . import b", b="from . import c", c="")), set())
        self.assertEqual(
            cyclic_components(self.edges(
                a="from . import b", b="def f():\n    from . import a", c="from . import c",
            )),
            {frozenset({"a", "b"}), frozenset({"c"})},
        )

    def test_dynamic_imports_are_rejected(self):
        for source in (
            "__import__('pkg.b')",
            "load = __import__",
            "import importlib\nimportlib.import_module('pkg.b')",
            "import importlib as loader\nloader.import_module('pkg.b')",
            "import importlib.util\nimportlib.import_module('pkg.b')",
            "from importlib import import_module",
            "def f():\n    from importlib import import_module as load\n    load('pkg.b')",
            "from builtins import __import__ as load\nload('pkg.b')",
            "import builtins\nbuiltins.__import__('pkg.b')",
            "import importlib\nloader = importlib\nloader.import_module('pkg.b')",
            "from importlib import util",
            "from importlib.util import find_spec",
            "from importlib import *",
            "from pkgutil import resolve_name\nresolve_name('pkg.b')",
            "import runpy",
            "from pkgutil import resources",
            "from runpy import metadata",
        ):
            with self.subTest(source=source), self.assertRaisesRegex(AssertionError, "dynamically"):
                self.edges(a=source, b="")

    def test_resources_and_unrelated_methods_are_not_dynamic_imports(self):
        for source in (
            "from importlib.resources import files\nfiles('pkg')",
            "from importlib import metadata, resources",
            "def resolve(importlib):\n    return importlib.import_module('b')",
        ):
            with self.subTest(source=source):
                self.assertEqual(self.edges(a=source, b="")["a"], set())


class PackageBoundaryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.graph = {
            module.removeprefix("babojubus."): {target.removeprefix("babojubus.") for target in targets}
            for module, targets in package_edges(PACKAGE).items()
        }

    def test_there_are_no_import_cycles(self):
        self.assertEqual([sorted(component) for component in cyclic_components(self.graph)], [])

    def test_shared_owners_import_only_what_is_listed(self):
        for module, allowed in ALLOWED_IMPORTS.items():
            with self.subTest(module=module):
                self.assertLessEqual(self.graph[module], allowed)

    def test_lower_modules_cannot_reach_upper_ones(self):
        for module, forbidden in UNREACHABLE.items():
            with self.subTest(module=module):
                self.assertLessEqual(forbidden, set(self.graph), "Update the rule for a renamed module.")
                self.assertEqual(reachable(self.graph, module) & forbidden, set())


if __name__ == "__main__":
    unittest.main()
