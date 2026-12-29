"""Keep the package's import graph acyclic and pointed at the modules that own each contract."""

import ast
from graphlib import TopologicalSorter
from importlib.util import resolve_name
import tempfile
import unittest
from pathlib import Path


PACKAGE = Path(__file__).resolve().parent.parent / "babojubus"
_LOADERS = {"importlib", "pkgutil", "runpy"}
_DATA_MODULES = {"importlib.metadata", "importlib.resources"}  # these only read package data

# The modules that assemble and start the product. Every other module lives in a folder.
ROOT_MODULES = {"__main__", "approved_submit", "doctor", "runtime"}

# Folders each folder may import from, besides itself. Lower folders never import higher ones or the root.
FOLDER_IMPORTS = {
    "core": set(),
    "configuration": {"core"},
    "storage": {"core"},
    "notify": {"configuration", "core", "storage"},
    "queue": {"core", "notify", "storage"},
    "dispatch": {"configuration", "core", "notify", "queue"},
    "prepare": {"configuration", "core", "dispatch"},
    "hub": {"configuration", "core", "dispatch", "notify", "queue", "storage"},
    "maintenance": {"configuration", "core", "hub", "notify", "storage"},
}

# Contracts and owners shared by several modules. Each may import only what is listed.
ALLOWED_IMPORTS = {
    "configuration.settings": {
        "core._encoding", "core._node_protocol", "core._retention_policy", "core._wire_rules", "core.errors",
    },
    "core._batch_admission": {"core._wire_rules", "core.errors", "core.task_snapshot"},
    "core._certificate_dates": set(),
    "core._delivery": {"core._wire_rules"},
    "core._expiry": {"core._node_protocol"},
    "core._model_ids": set(),
    "core._node_protocol": set(),
    "core._profile_contract": set(),
    "core._retention_policy": set(),
    "core._task_outcome": {"core._model_ids"},
    "core._wire_rules": {"core._encoding", "core.errors"},
    "core._work_protocol": {
        "core._encoding", "core._hub_status", "core._incident_review", "core._profile_contract", "core._wire_rules",
        "core.errors",
    },
    "dispatch._destination": {"core._node_protocol", "core.errors"},
    "dispatch._dispatcher_contract": {
        "core._batch_admission", "core._delivery", "core._hub_status", "core._incident_review", "core._task_outcome",
        "core._work_protocol", "core.task_snapshot", "dispatch._destination",
    },
    "dispatch._node_credential": {
        "configuration.settings", "core._encoding", "core._node_protocol", "core.errors", "dispatch._destination",
        "dispatch._renewal_state",
    },
    "dispatch._node_https": {
        "configuration.settings", "core._certificate_dates", "core._encoding", "core._node_protocol", "core.errors",
    },
    "dispatch._renewal_state": {"core._encoding", "core._node_protocol"},
    "hub._mcp_tools": {"core.errors"},
    "maintenance._maintenance_publication": {"maintenance._maintenance_errors"},
    "prepare.model_catalog": {"core._encoding", "core._model_ids"},
}

_ASSEMBLY = {"__main__", "runtime"}
_LOCAL_HUB = {
    "dispatch.dispatcher", "hub._hub_nodes", "notify.doorbell", "queue.queue",
    "storage._hub_storage", "storage._storage",
}
# One module per protocol the servers speak. None may reach another.
_PROTOCOLS = {"hub.dispatcher_mcp", "hub.server", "hub.worker_mcp"}

# The remote connection: node credential, HTTPS exchange, identity and the operations that use them.
_REMOTE = {"dispatch._node_credential", "dispatch._node_https", "dispatch._remote_identity", "dispatch.remote"}

# Modules that must not reach another one, directly or through any chain.
UNREACHABLE = {
    "approved_submit": {"prepare.model_catalog"},  # the approved task already holds its model and effort
    "configuration.settings": {"storage._hub_storage", "storage._storage"},
    "core._batch_admission": {"configuration.settings"},
    "core._hub_status": {"notify._notifications", "storage._storage"},
    "core.task_snapshot": {*_LOCAL_HUB, *_REMOTE, "dispatch.profiles"},
    "dispatch._remote_dispatcher": {*_ASSEMBLY, *_LOCAL_HUB},
    **{
        module: {*_ASSEMBLY, *_LOCAL_HUB, "dispatch._dispatch_target", "dispatch.profiles"} for module in _REMOTE
    },
    "hub._hub_operator": {*_ASSEMBLY, *_PROTOCOLS, "queue.queue", "storage._storage"},
    **{
        module: {
            *_ASSEMBLY, *_PROTOCOLS - {module}, "dispatch._remote_dispatcher", "dispatch.dispatcher", "notify.doorbell",
        }
        for module in _PROTOCOLS
    },
    "maintenance._image_inspection": {*_ASSEMBLY, *_PROTOCOLS, "queue.queue"},
    "maintenance.hub_maintenance": {*_ASSEMBLY, *_PROTOCOLS},
    "notify.hub_delivery": {*_ASSEMBLY, *_PROTOCOLS},
    "prepare.prepare": _LOCAL_HUB,
    "queue._hub_replay": {"queue.queue"},
    "storage._storage": {
        *_ASSEMBLY, *_PROTOCOLS, "configuration.settings", "core.task_snapshot", "maintenance._image_inspection",
        "maintenance._offline_migration", "maintenance.hub_maintenance", "notify._notifications", "queue.queue",
    },
}


def _module_name(root: Path, path: Path) -> str:
    parts = [root.name, *path.relative_to(root).with_suffix("").parts]
    if parts[-1] == "__init__":
        parts.pop()
    return ".".join(parts)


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
                named, members = [alias.name for alias in node.names], []
            elif isinstance(node, ast.ImportFrom):
                try:
                    base = resolve_name("." * node.level + (node.module or ""), package)
                except ImportError as error:
                    raise AssertionError(f"{path.name}:{node.lineno} imports from outside the package.") from error
                named, members = [base], [f"{base}.{alias.name}" for alias in node.names]
            else:
                continue
            named = [name for name in named if name.partition(".")[0] == root.name]
            if missing := set(named) - modules:
                raise AssertionError(f"{path.name}:{node.lineno} imports {min(missing)}, which is no module.")
            # A member is a module of its own or a name that the module before "import" provides.
            targets.update(member if member in modules else name for name in named for member in members or [name])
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
        for target in edges.get(pending.pop(), ()):
            if target not in found:
                found.add(target)
                pending.append(target)
    return found


def split_packages(root: Path) -> tuple[dict[str, set[str]], set[str]]:
    """Return the edges between modules and the packages, all named relative to the root package."""
    def local(name: str) -> str:
        return name.removeprefix(f"{root.name}.")

    packages = {local(_module_name(root, path)) for path in root.rglob("__init__.py")}
    edges = {local(module): {local(target) for target in targets} for module, targets in package_edges(root).items()}
    return {module: targets for module, targets in edges.items() if module not in packages}, packages


def misplaced_imports(
    edges: dict[str, set[str]], packages: set[str], folders: dict[str, set[str]], root_modules: set[str],
) -> list[str]:
    """List modules outside a known folder and imports that a folder does not allow."""
    problems = []
    for module, targets in sorted(edges.items()):
        folder = module.rpartition(".")[0]
        if folder not in folders and module not in root_modules:
            problems.append(f"{module} belongs in a listed folder")
            continue
        for target in sorted(targets):
            target_folder = target.rpartition(".")[0]
            if target in packages:
                # An empty package provides no name, so this import is stale or misspelt.
                problems.append(f"{module} imports only the package {target}")
            elif folder and target_folder != folder and target_folder not in folders[folder]:
                problems.append(f"{module} may not import {target}")
    return problems


def modules_reaching(edges: dict[str, set[str]], folder: str, forbidden: set[str]) -> list[str]:
    """List the folder's modules that reach a forbidden one, directly or through any chain."""
    return sorted(
        module for module in edges if module.startswith(f"{folder}.") and reachable(edges, module) & forbidden
    )


class CollectorTests(unittest.TestCase):
    def package(self, **sources):
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "pkg"
        for name, source in {"__init__": "", **sources}.items():
            path = root / f"{name.replace('__in__', '/')}.py"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(source, encoding="utf-8")
        return root

    def edges(self, **sources):
        root = self.package(**sources)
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


    def misplaced(self, **sources):
        folders = {"low": set(), "mid": {"low"}, "high": {"low", "mid"}}
        packages = {f"{folder}__in____init__": "" for folder in folders}
        return misplaced_imports(*split_packages(self.package(**packages, **sources)), folders, {"main"})

    def test_folders_import_only_the_folders_listed_for_them(self):
        self.assertEqual(self.misplaced(
            main="from .high import top\nfrom .low.mid import name",
            high__in__top="from . import peer\nfrom ..mid.mid import name\nfrom pkg.low import mid as other",
            high__in__peer="", mid__in__mid="from ..low import mid", low__in__mid="",
        ), [])
        for label, source in {
            "upper": "from ..high.top import name",
            "root": "from ..main import name",
            "local": "def load():\n    from ..high import top",
            "typing": "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from pkg.high.top import Name",
        }.items():
            with self.subTest(form=label):
                problems = self.misplaced(main="", high__in__top="", mid__in__mid=source)
                self.assertEqual(problems, [f"mid.mid may not import {'main' if label == 'root' else 'high.top'}"])

    def test_every_module_lives_in_a_listed_folder(self):
        self.assertEqual(
            self.misplaced(main="", stray="", new__in____init__="", new__in__leaf=""),
            ["new.leaf belongs in a listed folder", "stray belongs in a listed folder"],
        )

    def test_an_import_must_name_a_module_not_only_its_package(self):
        # An old flat path such as pkg.mid still imports, but resolves to the empty folder.
        for source in ("from ..low import missing", "from pkg.low import Name", "import pkg.low"):
            with self.subTest(source=source):
                self.assertEqual(
                    self.misplaced(mid__in__mid=source, low__in__mid=""), ["mid.mid imports only the package low"],
                )

    def test_an_import_must_spell_an_existing_module(self):
        # None of these run, so only the collector can notice them.
        for source in (
            "from .gone import name", "from pkg.gone.leaf import name", "import pkg.gone",
            "import pkg.b.missing", "from pkg.b.missing import name", "from .b.missing import name",
        ):
            with self.subTest(source=source), self.assertRaisesRegex(AssertionError, "which is no module"):
                self.edges(a=f"def load():\n    {source}", b="")

    def test_a_forbidden_module_is_found_through_allowed_folders(self):
        edges = {
            "prepare.some": {"dispatch.middle"}, "prepare.other": {"dispatch.profiles"},
            "dispatch.middle": {"queue.queue"}, "dispatch.profiles": {"dispatch.remote"},
            "dispatch.remote": set(), "queue.queue": set(),
        }
        self.assertEqual(misplaced_imports(edges, set(), FOLDER_IMPORTS, ROOT_MODULES), [])
        self.assertEqual(modules_reaching(edges, "prepare", _LOCAL_HUB), ["prepare.some"])

    def test_a_relative_import_may_not_leave_the_package(self):
        for name, source in {"a": "from ..b import name", "sub__in__leaf": "from ... import b"}.items():
            with self.subTest(module=name), self.assertRaisesRegex(AssertionError, "outside the package"):
                self.edges(**{"sub__in____init__": "", "b": "", name: source})


class PackageBoundaryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.graph, cls.packages = split_packages(PACKAGE)

    def assert_modules(self, names):
        self.assertLessEqual(names, set(self.graph), "Update the rule for a renamed module.")

    def test_there_are_no_import_cycles(self):
        TopologicalSorter(self.graph).prepare()  # Raises CycleError with the offending path.

    def test_modules_live_and_import_where_their_folder_allows(self):
        self.assert_modules(ROOT_MODULES)
        self.assertEqual(self.packages, {PACKAGE.name, *FOLDER_IMPORTS}, "Every folder needs an __init__.py.")
        self.assertEqual(misplaced_imports(self.graph, self.packages, FOLDER_IMPORTS, ROOT_MODULES), [])

    def test_shared_owners_import_only_what_is_listed(self):
        for module, allowed in ALLOWED_IMPORTS.items():
            with self.subTest(module=module):
                self.assert_modules({module, *allowed})
                self.assertLessEqual(self.graph[module], allowed)

    def test_lower_modules_cannot_reach_upper_ones(self):
        for module, forbidden in UNREACHABLE.items():
            with self.subTest(module=module):
                self.assert_modules({module, *forbidden})
                self.assertEqual(reachable(self.graph, module) & forbidden, set())

    def test_preparation_never_reaches_the_local_queue(self):
        # The folder may import dispatch for destinations and profiles, but not its local Dispatcher.
        self.assertEqual(modules_reaching(self.graph, "prepare", _LOCAL_HUB), [])


if __name__ == "__main__":
    unittest.main()
