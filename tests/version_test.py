#!/usr/bin/env python3

import importlib.util
import io
import os
import sys
import tempfile
import types
import unittest
from contextlib import redirect_stdout
from unittest import mock

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
VERSION_FILE = os.path.join(REPO_ROOT, "version.txt")

APP_SCRIPTS = {
    "bacnet-scan": os.path.join(REPO_ROOT, "bacnet-scan.py"),
    "bacnet-write": os.path.join(REPO_ROOT, "bacnet-write.py"),
    "udmi-commissioning": os.path.join(REPO_ROOT, "udmi-commissioning.py"),
    "sheet2mangojson": os.path.join(REPO_ROOT, "sheet2mangojson.py"),
}


def _has_module(name):
    try:
        return importlib.util.find_spec(name) is not None
    except ModuleNotFoundError:
        return False


def _install_missing_stubs():
    """Install minimal stubs for optional third-party packages not present in the test env."""
    if "BAC0" not in sys.modules and not _has_module("BAC0"):
        bac0_stub = types.ModuleType("BAC0")
        bac0_stub.lite = mock.MagicMock()
        bac0_stub.device = mock.MagicMock()
        bac0_stub.log_level = mock.MagicMock()
        sys.modules["BAC0"] = bac0_stub

    if "tabulate" not in sys.modules and not _has_module("tabulate"):
        tabulate_stub = types.ModuleType("tabulate")
        tabulate_stub.tabulate = lambda df, **kwargs: str(df)
        sys.modules["tabulate"] = tabulate_stub

    if "pyfiglet" not in sys.modules and not _has_module("pyfiglet"):
        pyfiglet_stub = types.ModuleType("pyfiglet")

        class _FakeFiglet:
            def __init__(self, *args, **kwargs):
                pass

            def renderText(self, text):
                return str(text)

        pyfiglet_stub.Figlet = _FakeFiglet
        sys.modules["pyfiglet"] = pyfiglet_stub

    if (
        "google.cloud.pubsub_v1" not in sys.modules
        and not _has_module("google.cloud.pubsub_v1")
    ):
        google_mod = sys.modules.setdefault("google", types.ModuleType("google"))
        cloud_mod = sys.modules.setdefault(
            "google.cloud", types.ModuleType("google.cloud")
        )
        pubsub_mod = types.ModuleType("google.cloud.pubsub_v1")
        pubsub_mod.subscriber = types.SimpleNamespace(
            message=types.SimpleNamespace(Message=object)
        )
        pubsub_mod.SubscriberClient = mock.MagicMock()
        cloud_mod.pubsub_v1 = pubsub_mod
        google_mod.cloud = cloud_mod
        sys.modules["google.cloud.pubsub_v1"] = pubsub_mod

    if "tkinter" not in sys.modules and not _has_module("tkinter"):
        tk_mod = types.ModuleType("tkinter")
        tk_mod.filedialog = types.ModuleType("tkinter.filedialog")
        tk_mod.messagebox = types.ModuleType("tkinter.messagebox")
        sys.modules["tkinter"] = tk_mod
        sys.modules["tkinter.filedialog"] = tk_mod.filedialog
        sys.modules["tkinter.messagebox"] = tk_mod.messagebox


def _load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class TestAppVersions(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        _install_missing_stubs()
        cls.modules = {
            app: _load_module(app.replace("-", "_") + "_vertest", path)
            for app, path in APP_SCRIPTS.items()
        }

    def test_version_file_loaded_by_all_programs(self):
        self.assertTrue(os.path.isfile(VERSION_FILE))
        expected = {}
        with open(VERSION_FILE, "r", encoding="utf-8") as handle:
            for line in handle:
                cleaned = line.strip()
                if not cleaned or cleaned.startswith("#"):
                    continue
                key, val = cleaned.split("=", 1)
                expected[key.strip()] = val.split("#", 1)[0].strip()

        for app, mod in self.modules.items():
            self.assertIn(app, expected, f"Missing '{app}' in version.txt")
            self.assertEqual(mod.__version__, expected[app])

    def test_individual_version_override_per_program(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            custom_version_file = os.path.join(tmpdir, "version.txt")
            with open(custom_version_file, "w", encoding="utf-8") as handle:
                handle.write(
                    "# Custom individual versions\n"
                    "bacnet-scan=1.2.3  # inline comment\n"
                    "bacnet-write: 2.0.1\n"
                    "udmi-commissioning.py = 0.99\n"
                    "sheet2mangojson=3.4.5\n"
                )

            self.assertEqual(
                self.modules["bacnet-scan"].load_app_version(
                    "bacnet-scan", default="0.0", version_file=custom_version_file
                ),
                "1.2.3",
            )
            self.assertEqual(
                self.modules["bacnet-write"].load_app_version(
                    "bacnet-write", default="0.0", version_file=custom_version_file
                ),
                "2.0.1",
            )
            self.assertEqual(
                self.modules["udmi-commissioning"].load_app_version(
                    "udmi-commissioning",
                    default="0.0",
                    version_file=custom_version_file,
                ),
                "0.99",
            )
            self.assertEqual(
                self.modules["sheet2mangojson"].load_app_version(
                    "sheet2mangojson", default="0.0", version_file=custom_version_file
                ),
                "3.4.5",
            )

    def test_missing_or_partial_version_file_uses_default(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            missing_file = os.path.join(tmpdir, "nonexistent.txt")
            self.assertEqual(
                self.modules["bacnet-scan"].load_app_version(
                    "bacnet-scan", default="9.9.9", version_file=missing_file
                ),
                "9.9.9",
            )

            partial_file = os.path.join(tmpdir, "version.txt")
            with open(partial_file, "w", encoding="utf-8") as handle:
                handle.write("bacnet-write=7.7.7\n")

            self.assertEqual(
                self.modules["bacnet-scan"].load_app_version(
                    "bacnet-scan", default="0.46", version_file=partial_file
                ),
                "0.46",
            )
            self.assertEqual(
                self.modules["bacnet-write"].load_app_version(
                    "bacnet-write", default="0.45", version_file=partial_file
                ),
                "7.7.7",
            )

    def test_pyinstaller_meipass_resolution(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            meipass_dir = os.path.join(tmpdir, "meipass")
            exe_dir = os.path.join(tmpdir, "bin")
            os.makedirs(meipass_dir)
            os.makedirs(exe_dir)

            with open(os.path.join(meipass_dir, "version.txt"), "w", encoding="utf-8") as f:
                f.write("bacnet-scan=5.0.0\n")

            mod = self.modules["bacnet-scan"]
            with mock.patch.object(sys, "frozen", True, create=True), mock.patch.object(
                sys, "_MEIPASS", meipass_dir, create=True
            ), mock.patch.object(sys, "executable", os.path.join(exe_dir, "bacnet-scan")):
                self.assertEqual(mod.load_app_version("bacnet-scan", default="0.0"), "5.0.0")

    def test_cli_version_flag(self):
        for app in ("bacnet-scan", "bacnet-write"):
            mod = self.modules[app]
            parser = mod.build_parser()
            buf = io.StringIO()
            with redirect_stdout(buf):
                with self.assertRaises(SystemExit) as ctx:
                    parser.parse_args(["--version"])
            self.assertEqual(ctx.exception.code, 0)
            self.assertIn(mod.__version__, buf.getvalue())

    def test_pyinstaller_scripts_bundle_version_txt(self):
        builder_scripts = [
            f
            for f in os.listdir(REPO_ROOT)
            if f.startswith("pyinstaller-appbuilder-") and f.endswith(".sh")
        ]
        self.assertGreater(len(builder_scripts), 0)
        for script_name in builder_scripts:
            with open(os.path.join(REPO_ROOT, script_name), "r", encoding="utf-8") as f:
                content = f.read()
            self.assertIn(
                "cp -r /src/version.txt /build",
                content,
                f"{script_name} does not copy version.txt",
            )
            self.assertIn(
                '--add-data "version.txt:."',
                content,
                f"{script_name} does not bundle version.txt in PyInstaller",
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
