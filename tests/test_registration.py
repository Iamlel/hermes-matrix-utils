"""Registration, layout, and manifest tests for the standalone matrix-utils plugin (stdlib unittest style)."""

import importlib.util
import re
import sys
import tempfile
import types
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

HTTPX_STUBBED = False
try:
    import httpx  # noqa: F401
except ImportError:  # stdlib-only check without httpx: registration never touches the network
    HTTPX_STUBBED = True
    stub = types.ModuleType("httpx")

    class _E(Exception):
        pass

    for n in ("ConnectError", "ConnectTimeout", "PoolTimeout", "TimeoutException", "TransportError"):
        setattr(stub, n, type(n, (_E,), {}))
    stub.AsyncClient = type("AsyncClient", (), {})
    sys.modules["httpx"] = stub

if "matrix_utils" not in sys.modules:
    _spec = importlib.util.spec_from_file_location(
        "matrix_utils",
        ROOT / "__init__.py",
        submodule_search_locations=[str(ROOT)],
    )
    assert _spec is not None and _spec.loader is not None
    _mod = importlib.util.module_from_spec(_spec)
    sys.modules["matrix_utils"] = _mod
    _spec.loader.exec_module(_mod)

import matrix_utils  # noqa: E402
from matrix_utils import command_discovery as cd, newroom as nr, room_leave as rl  # noqa: E402


class Ctx:
    def __init__(self):
        self.hooks, self.commands, self.tools, self.platform_handlers = {}, {}, [], []

    def register_hook(self, name, cb):
        self.hooks[name] = cb

    def register_tool(self, **kw):
        self.tools.append(kw)

    def register_command(self, name, handler, description="", args_hint="", argument_mode=None):
        self.commands[name] = dict(handler=handler, description=description, args_hint=args_hint)

    def register_platform_handler(self, platform, factory):
        self.platform_handlers.append((platform, factory))


class Registration(unittest.TestCase):
    def setUp(self):
        self.ctx = Ctx()
        matrix_utils.register(self.ctx)

    def test_exact_surface(self):
        self.assertEqual(sorted(self.ctx.hooks), ["pre_gateway_dispatch", "pre_llm_call"])
        self.assertEqual(sorted(self.ctx.commands), ["commands-matching", "newroom"])
        self.assertEqual(self.ctx.tools, [])
        [(platform, factory)] = self.ctx.platform_handlers
        self.assertEqual(platform, "matrix")
        self.assertIsInstance(factory.__self__, rl.LeaveWatcher)
        self.assertEqual(factory.__func__, rl.LeaveWatcher.factory)
        self.assertIs(self.ctx.hooks["pre_gateway_dispatch"], cd.pre_gateway_dispatch)
        self.assertIs(self.ctx.hooks["pre_llm_call"], matrix_utils.pre_llm_call)
        self.assertEqual(matrix_utils.PLUGIN_NAME, "matrix-utils")

    def test_commands(self):
        n, l = self.ctx.commands["newroom"], self.ctx.commands["commands-matching"]
        self.assertIsInstance(n["handler"], nr.NewRoomCommand)
        self.assertEqual(n["args_hint"], "<name>")
        self.assertEqual(
            n["description"],
            f"Create a new private encrypted room with Hermes (name: 1-{nr.TITLE_MAX} characters)",
        )
        self.assertIsInstance(l["handler"], cd.ListingCommand)
        self.assertEqual(l["args_hint"], "[letters]")
        self.assertTrue(l["description"])

    def test_no_voice_imports(self):
        banned = re.compile(r"native_rtc|matrix_caller|bridge|voice|audio|livekit|rtc", re.I)
        for f in ("__init__.py", "newroom.py", "command_discovery.py", "room_leave.py"):
            for line in (ROOT / f).read_text().splitlines():
                if re.match(r"\s*(from|import)\s", line):
                    self.assertIsNone(banned.search(line), (f, line))

    def test_an_older_context_without_platform_handlers_still_registers(self):
        ctx = Ctx()
        ctx.register_platform_handler = None
        matrix_utils.register(ctx)
        self.assertEqual(sorted(ctx.commands), ["commands-matching", "newroom"])

    def test_data_dir_fallback(self):
        with tempfile.TemporaryDirectory() as td:
            mod = types.ModuleType("hermes_constants")
            mod.get_hermes_home = lambda: td
            prev = sys.modules.get("hermes_constants")
            sys.modules["hermes_constants"] = mod
            try:
                self.assertEqual(matrix_utils._data_dir(), Path(td) / "plugin-data" / "matrix-utils")
            finally:
                if prev is None:
                    sys.modules.pop("hermes_constants", None)
                else:
                    sys.modules["hermes_constants"] = prev

    def test_pre_llm_call_vetoes(self):
        veto = matrix_utils.pre_llm_call(session_id="s", user_message="/newroom Secret", platform="matrix")
        self.assertIsNotNone(veto)
        self.assertEqual(veto, nr.queued_command_block("/newroom Secret", "matrix"))
        veto2 = matrix_utils.pre_llm_call(session_id="s", user_message="/commands-matching n", platform="matrix")
        self.assertIsNotNone(veto2)
        self.assertEqual(veto2, cd.queued_discovery_block("/commands-matching n", "matrix"))
        self.assertIsNone(matrix_utils.pre_llm_call(session_id="s", user_message="hello", platform="matrix"))
        self.assertIsNone(matrix_utils.pre_llm_call())

    def test_newroom_sets_call_member_power_level_zero(self):
        body = nr.creation_request("Room", "@owner:example.org", nr.request_key("$ev1"))
        self.assertEqual(
            body["power_level_content_override"],
            {"invite": 50, "events": {"org.matrix.msc3401.call.member": 0}},
        )

    def test_scope_from_accepts_https_homeserver_and_refuses_invalid(self):
        base = {
            "MATRIX_ALLOWED_USERS": "@owner:example.org",
            "MATRIX_ALLOWED_ROOMS": "!main:example.org",
            "MATRIX_E2EE_MODE": "required",
            "MATRIX_HOMESERVER": "https://matrix.example.org:8448/",
            "MATRIX_ACCESS_TOKEN": "tok",
        }
        scope = nr.scope_from(base.get)
        self.assertIsNotNone(scope)
        self.assertEqual(scope.homeserver, "https://matrix.example.org:8448")
        for bad in (
            "",
            "http://matrix.example.org",
            "https://user:pass@matrix.example.org",
            "https://matrix.example.org/path",
            "https://matrix.example.org?q=1",
            "https://matrix.example.org#frag",
            "https://matrix.example.org:99999",
        ):
            self.assertIsNone(nr.scope_from((base | {"MATRIX_HOMESERVER": bad}).get), bad)


class Manifest(unittest.TestCase):
    def test_plugin_yaml(self):
        text = (ROOT / "plugin.yaml").read_text()
        top = {}
        for line in text.splitlines():
            m = re.match(r"^([a-z_]+):\s*(.*)$", line)
            self.assertIsNotNone(m, line)
            top[m.group(1)] = m.group(2)
        self.assertEqual(top["name"], "matrix-utils")
        self.assertEqual(top["version"], "0.1.0")
        self.assertEqual(top["manifest_version"], "2")
        self.assertEqual(top["api_version"], "1")
        self.assertEqual(top["homepage"], "https://github.com/Iamlel/hermes-matrix-utils")
        self.assertEqual(top["license"], "MIT")
        self.assertEqual(top["provides_hooks"], "[pre_gateway_dispatch, pre_llm_call]")
        self.assertNotIn("provides_tools", top)
        self.assertNotIn("voice", text.lower())
        self.assertIn("leave", top["description"].lower())
        self.assertIn("forget", top["description"].lower())
        self.assertIn("leave_unlinked_dm", top["description"])

    def test_init_docstring_discloses_bot_leave(self):
        doc = matrix_utils.__doc__ or ""
        self.assertIn("leaves and forgets", doc)
        self.assertIn("leave_unlinked_dm", doc)

    def test_root_plugin_files_present(self):
        for name in ("__init__.py", "command_discovery.py", "newroom.py", "room_leave.py", "plugin.yaml"):
            self.assertTrue((ROOT / name).is_file(), name)


if __name__ == "__main__":
    unittest.main()
