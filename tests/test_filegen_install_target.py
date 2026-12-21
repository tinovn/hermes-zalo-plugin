"""Test that file-gen libraries install into the interpreter we actually run on.

The auto-installer passed a hardcoded ``--python /opt/hermes/.venv/bin/python3``
to ``uv pip install``. No Hermes install has a venv at that path — the real one
is ``/opt/hermes/hermes-agent/.venv`` — so every attempt failed. It failed
*quietly*: the exception is caught and logged as a WARNING, and the bot simply
answers as if the document feature does not exist.

Observed on two production VPSes on 2026-08-18: 117 failed attempts on one,
and on both, python-pptx / openpyxl / weasyprint / pypdf were missing, so
customers asking for PowerPoint, Excel or PDF got nothing.

A hardcoded interpreter path cannot be right for every deployment, so this
test pins the invariant instead of the path: install into the environment the
gateway imports from.

That used to be ``sys.executable``. Hermes 1.0.x breaks it: the gateway starts
with the checkout's venv Python, then swaps ``sys.path`` to a PM-managed
environment under ``~/.hermes/installs/``. On 2026-12-21 a customer's Excel
request failed with "No module named 'openpyxl'" right after the installer
logged success, because the libs went into the checkout venv. The target is
now ``_runtime_python()``: the venv of the first ``site-packages`` on
``sys.path``, falling back to ``sys.executable``.
"""

import ast
import os
import re
import unittest

_ADAPTER = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "adapter.py"
)


def _source() -> str:
    with open(_ADAPTER, encoding="utf-8") as f:
        return f.read()


class TestFileGenInstallTarget(unittest.TestCase):
    def test_installs_into_the_running_interpreter(self):
        m = re.search(
            r'\["uv",\s*"pip",\s*"install",\s*"--python",\s*([^\]]+?)\]\s*\+\s*needed',
            _source(),
        )
        self.assertIsNotNone(m, "could not find the uv pip install call")
        target = m.group(1).strip()
        self.assertEqual(
            target, "_runtime_python()",
            f"file-gen libs install into {target}; anything but the environment "
            f"the gateway imports from is wrong (a hardcoded path on hosts whose "
            f"venv lives elsewhere, sys.executable on Hermes 1.0.x), and the failure "
            f"is only a WARNING so nobody notices until a customer asks for a file",
        )

    def test_no_hardcoded_venv_path_remains(self):
        # assertFalse, not assertNotIn: the container here is the whole
        # 500 KB adapter source and assertNotIn would dump all of it into the
        # failure message, burying the one line that matters.
        self.assertFalse(
            "/opt/hermes/.venv" in _source(),
            "hardcoded venv path is back; that directory does not exist on a "
            "standard Hermes install",
        )

    def test_sys_is_imported_where_it_is_used(self):
        """sys.executable at runtime needs sys in scope — NameError otherwise."""
        tree = ast.parse(_source())
        for node in ast.walk(tree):
            if not isinstance(node, ast.FunctionDef):
                continue
            src = ast.get_source_segment(_source(), node) or ""
            if "sys.executable" not in src:
                continue
            imports_sys = any(
                isinstance(n, ast.Import) and any(a.name == "sys" for a in n.names)
                for n in ast.walk(node)
            )
            module_level = re.search(r"^import sys$", _source(), re.MULTILINE)
            self.assertTrue(
                imports_sys or module_level,
                f"{node.name}() uses sys.executable but sys is not imported "
                f"in the function or at module level",
            )



def _load_runtime_python():
    """Compile _runtime_python() on its own: importing the adapter pulls in Hermes."""
    tree = ast.parse(_source())
    node = next(n for n in tree.body
                if isinstance(n, ast.FunctionDef) and n.name == "_runtime_python")
    namespace = {"os": os}
    exec(compile(ast.Module(body=[node], type_ignores=[]), _ADAPTER, "exec"), namespace)
    return namespace["_runtime_python"]


class TestRuntimePython(unittest.TestCase):
    def setUp(self):
        import sys
        import tempfile

        self._sys_path = list(sys.path)
        self._tmp = tempfile.TemporaryDirectory()
        self.root = self._tmp.name
        self.runtime_python = _load_runtime_python()

    def tearDown(self):
        import sys

        sys.path[:] = self._sys_path
        self._tmp.cleanup()

    def _venv(self, name: str) -> str:
        site = os.path.join(self.root, name, "lib", "python3.14", "site-packages")
        os.makedirs(site)
        os.makedirs(os.path.join(self.root, name, "bin"))
        with open(os.path.join(self.root, name, "bin", "python"), "w"):
            pass
        return site

    def test_picks_the_environment_imports_resolve_from(self):
        """Hermes 1.0.x: PM puts its environment's site-packages first."""
        import sys

        pm_site = self._venv("pm-env")
        checkout_site = self._venv("checkout-venv")
        sys.path[:] = ["/srv/hermes", pm_site + os.sep, checkout_site]
        self.assertEqual(self.runtime_python(),
                         os.path.join(self.root, "pm-env", "bin", "python"))

    def test_falls_back_to_sys_executable(self):
        import sys

        sys.path[:] = ["/srv/hermes", os.path.join(self.root, "no-such", "site-packages")]
        self.assertEqual(self.runtime_python(), sys.executable)


if __name__ == "__main__":
    unittest.main()
