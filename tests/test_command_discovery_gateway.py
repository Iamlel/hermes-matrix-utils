"""Matrix command discovery through the REAL pinned gateway (``GatewayRunner._handle_message``, the base adapter's
busy lane, the post-turn drain and the ``pre_llm_call`` collector), wired the way the staged registration wires it:

* ``pre_gateway_dispatch`` -> ``command_discovery.pre_gateway_dispatch``
* plugin command ``commands-matching`` -> ``command_discovery.ListingCommand()``
* ``pre_llm_call`` -> ``newroom.queued_command_block(...) or command_discovery.queued_discovery_block(...)``

Offline and source-only: a bare runner (``object.__new__``, the pinned ``tests/gateway`` pattern), a per-test
HERMES_HOME, no plugin discovery, no network, synthetic ids (example.invalid). Inbound text is shaped by the real
Matrix adapter's ``!command`` normalization, so ``!help`` arrives as ``/help`` (COMMAND) and ``!m`` stays ``!m``
(TEXT), exactly as the adapter hands them to the gateway."""

from __future__ import annotations

import asyncio
import os
import time
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from matrix_utils import command_discovery as cd
from matrix_utils import newroom as nr

OWNER = "@owner:example.invalid"
GUEST = "@guest:example.invalid"
BOT = "@bot:example.invalid"
MAIN = "!main:example.invalid"  # here: the owner's DM with the bot
SHARED = "!shared:example.invalid"  # a Shared Chat group room on the same allowlist
TIMEOUT = 30  # seconds; pytest-timeout is not installed, so every await is bounded here
LISTING_FOOTER = "Type them with `!` (your client may also accept `/`). Nothing here was run."


async def bounded(awaitable):
    return await asyncio.wait_for(awaitable, TIMEOUT)


# ── isolation: never the live Hermes home, never a credential ─────────────────────────────────────────────────

_SECRETISH = ("TOKEN", "SECRET", "PASSWORD", "API_KEY", "ACCESS_KEY", "PRIVATE_KEY", "CREDENTIAL")


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    for name in list(os.environ):
        if (any(part in name.upper() for part in _SECRETISH) or name.startswith(("MATRIX_", "GATEWAY_"))
                or name.startswith("HERMES_")):
            monkeypatch.delenv(name, raising=False)
    home = tmp_path / "hermes_home"
    for sub in ("sessions", "cron", "memories", "skills", "plugins"):
        (home / sub).mkdir(parents=True)
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HOME", str(tmp_path / "user"))
    monkeypatch.setenv("HERMES_GATEWAY_LOCK_DIR", str(tmp_path / "gateway-locks"))
    monkeypatch.setenv("HERMES_TEST_ISOLATION", str(home))
    monkeypatch.setenv("HERMES_DISABLE_LAZY_INSTALLS", "1")
    monkeypatch.setenv("HERMES_GATEWAY_BUSY_ACK_ENABLED", "false")  # the busy ack is not what is under test
    monkeypatch.setenv("TZ", "UTC")
    import hermes_constants

    monkeypatch.setattr(hermes_constants, "_get_platform_default_hermes_home", lambda: tmp_path / "default_root")
    monkeypatch.setattr(hermes_constants, "_PINNED_PROCESS_HERMES_HOME", None, raising=False)
    import sys

    hermes_state = sys.modules.get("hermes_state")
    if hermes_state is not None and hasattr(hermes_state, "DEFAULT_DB_PATH"):
        monkeypatch.setattr(hermes_state, "DEFAULT_DB_PATH", home / "state.db")
    secret_scope = sys.modules.get("agent.secret_scope")
    if secret_scope is not None and hasattr(secret_scope, "_MULTIPLEX_ACTIVE"):
        monkeypatch.setattr(secret_scope, "_MULTIPLEX_ACTIVE", False)
    monkeypatch.setattr(cd, "_gateway", None)
    return home


# ── the staged wiring, through the pinned plugin lookups the gateway calls ────────────────────────────────────

class Wiring:
    """What the staged ``register`` installs, served through ``hermes_cli.plugins`` / ``hermes_cli.lifecycle``."""

    def __init__(self):
        self.ran: list[tuple[str, str]] = []  # (command, raw_args) for every plugin handler OTHER than the listing
        self.hooks: list[str] = []
        self.dispatch_results: list = []
        self.rosters = {MAIN: [OWNER, BOT], "!other:example.invalid": [OWNER, BOT], SHARED: [OWNER, BOT, GUEST]}
        self.roster_requests: list[str] = []
        self.table = {
            cd.LISTING: {"handler": cd.ListingCommand(), "description": "List the commands you can use here",
                         "args_hint": "[letters]", "plugin": "matrix-utils"},
            nr.COMMAND: {"handler": self._recorder(nr.COMMAND), "description": "Create a new private encrypted room",
                         "args_hint": "<name>", "plugin": "matrix-utils"},
            "mood": {"handler": self._recorder("mood"), "description": "Set a mood", "args_hint": "",
                     "plugin": "other"},
        }

    def _recorder(self, name):
        def handler(raw_args: str = "", **_context):
            self.ran.append((name, raw_args))
            return f"RAN {name} {raw_args}".rstrip()
        return handler

    async def pre_gateway_dispatch(self, **kwargs):
        result = await cd.pre_gateway_dispatch(**kwargs)  # an async hook: the gateway awaits it (ainvoke_hook)
        self.dispatch_results.append((kwargs["event"].text, result))
        return result

    @staticmethod
    def pre_llm_call(session_id: str = "", **kwargs):
        user_message, platform = kwargs.get("user_message"), kwargs.get("platform")
        return nr.queued_command_block(user_message, platform) or cd.queued_discovery_block(user_message, platform)

    def invoke(self, name, **kwargs):
        self.hooks.append(name)
        assert name != "pre_gateway_dispatch", "the gateway awaits pre_gateway_dispatch (ainvoke_hook)"
        result = self.pre_llm_call(**kwargs) if name == "pre_llm_call" else None
        return [] if result is None else [result]

    async def ainvoke(self, name, **kwargs):
        if name != "pre_gateway_dispatch":
            return self.invoke(name, **kwargs)
        self.hooks.append(name)
        result = await self.pre_gateway_dispatch(**kwargs)
        return [] if result is None else [result]


SKILLS = {"/meditate": {"name": "meditate", "description": "Guided breathing"}}


@pytest.fixture
def wired(monkeypatch, isolated):
    import agent.secret_scope as secret_scope
    import agent.skill_commands as skill_commands
    import hermes_cli.lifecycle as lifecycle
    import hermes_cli.plugins as plugins

    wiring = Wiring()
    monkeypatch.setattr(plugins, "get_plugin_commands", lambda: wiring.table)
    monkeypatch.setattr(plugins, "get_plugin_command_handler",
                        lambda name: (wiring.table.get(name) or {}).get("handler"))
    monkeypatch.setattr(plugins, "fire_pre_command_hook", lambda **kwargs: None)
    monkeypatch.setattr(plugins, "invoke_hook", wiring.invoke)
    monkeypatch.setattr(plugins, "ainvoke_hook", wiring.ainvoke)
    monkeypatch.setattr(lifecycle, "invoke_hook", wiring.invoke)
    monkeypatch.setattr(lifecycle, "ainvoke_hook", wiring.ainvoke)
    monkeypatch.setattr(skill_commands, "get_skill_commands", lambda: SKILLS)
    # /newroom's own scope (one owner, one main room, required E2EE, an HTTPS homeserver): synthetic values.
    scope = {"MATRIX_ALLOWED_USERS": OWNER, "MATRIX_ALLOWED_ROOMS": f"{MAIN},{SHARED}", "MATRIX_E2EE_MODE": "required",
             "MATRIX_HOMESERVER": "https://matrix.example.invalid", "MATRIX_ACCESS_TOKEN": "synthetic"}
    real_get_secret = secret_scope.get_secret
    monkeypatch.setattr(secret_scope, "get_secret",
                        lambda name, *a, **k: scope[name] if name in scope else real_get_secret(name, *a, **k))
    # The gateway's own allowlist: the owner only (real authorization below, no _is_user_authorized stub).
    monkeypatch.setenv("MATRIX_ALLOWED_USERS", OWNER)
    # The DM check's homeserver: a fake behind httpx.MockTransport (never a network request).
    import httpx
    from urllib.parse import unquote

    def homeserver(request):
        path = unquote(request.url.path)
        wiring.roster_requests.append(path)
        if path == "/_matrix/client/v3/account/whoami":
            return httpx.Response(200, json={"user_id": BOT})
        for room, joined in wiring.rosters.items():
            if path == f"/_matrix/client/v3/rooms/{room}/members":
                return httpx.Response(200, json={"chunk": [
                    {"type": "m.room.member", "state_key": user, "content": {"membership": "join"}} for user in joined]})
        return httpx.Response(404, json={"errcode": "M_NOT_FOUND"})

    monkeypatch.setattr(cd, "_matrix_rooms", lambda scope: nr.MatrixRooms(scope, httpx.AsyncClient(
        base_url=scope.homeserver, transport=httpx.MockTransport(homeserver))))
    return wiring


# ── a bare runner and a Matrix adapter (pinned tests/gateway patterns, Platform.MATRIX) ───────────────────────

def _platform():
    from gateway.config import Platform

    return Platform.MATRIX


def _source(user=OWNER, chat=MAIN, chat_type="dm"):
    from gateway.session import SessionSource

    return SessionSource(platform=_platform(), chat_id=chat, chat_type=chat_type, user_id=user, user_name="Synthetic")


def _event(body, source=None, message_id="$synthetic"):
    """The event the real Matrix adapter hands the gateway for ``body`` (its ``!command`` normalization)."""
    from gateway.platforms.event import MessageEvent, MessageType
    from plugins.platforms.matrix.adapter import _normalize_matrix_bang_command

    text = _normalize_matrix_bang_command(body)
    kind = MessageType.COMMAND if text.startswith("/") else MessageType.TEXT
    return MessageEvent(text=text, message_type=kind, source=source or _source(), message_id=message_id)


def _adapter_class():
    from gateway.config import PlatformConfig
    from gateway.platforms.base import BasePlatformAdapter, SendResult

    class MatrixLike(BasePlatformAdapter):
        """Records every send; no transport."""

        def __init__(self):
            super().__init__(PlatformConfig(enabled=True, token="synthetic"), _platform())
            self.sent: list[tuple[str, str]] = []

        async def connect(self):
            return True

        async def disconnect(self):
            return None

        async def send(self, chat_id, content, reply_to=None, metadata=None):
            self.sent.append((chat_id, content))
            return SendResult(success=True, message_id=f"$sent{len(self.sent)}")

        async def get_chat_info(self, chat_id):
            return {"id": chat_id, "type": "dm"}

    return MatrixLike


class RunningAgent:
    """A turn in flight. Records every way the busy lane could feed text into it."""

    _supports_active_turn_redirect = True

    def __init__(self):
        self.steered: list[str] = []
        self.redirected: list[str] = []
        self.interrupted: list = []
        self._active_children: list = []

    def steer(self, text, *args, **kwargs):
        self.steered.append(text)
        return True

    def redirect(self, text, *args, **kwargs):
        self.redirected.append(text)
        return True

    def interrupt(self, message=None, *args, **kwargs):
        self.interrupted.append(message)


def _runner(adapter=None, *, busy_mode="interrupt"):
    from gateway.config import GatewayConfig, PlatformConfig
    from gateway.run import GatewayRunner
    from gateway.session import SessionEntry, build_session_key

    runner = object.__new__(GatewayRunner)
    runner.config = GatewayConfig(platforms={_platform(): PlatformConfig(enabled=True, token="synthetic")})
    adapter = adapter if adapter is not None else _adapter_class()()
    runner.adapters = {_platform(): adapter}
    runner._voice_mode = {}
    runner.hooks = SimpleNamespace(emit=AsyncMock(), emit_collect=AsyncMock(return_value=[]), loaded_hooks=False)
    entry = SessionEntry(session_key=build_session_key(_source()), session_id="sess-synthetic",
                         created_at=datetime.now(), updated_at=datetime.now(), platform=_platform(), chat_type="dm")
    runner.session_store = MagicMock()
    runner.session_store.get_or_create_session.return_value = entry
    runner.session_store.load_transcript.return_value = []
    runner.session_store.has_any_sessions.return_value = True
    runner.pairing_store = MagicMock()
    runner.pairing_store.is_approved.return_value = False
    runner.pairing_store._is_rate_limited.return_value = False
    runner._running_agents, runner._pending_messages, runner._pending_approvals = {}, {}, {}
    runner._session_db = None
    runner._reasoning_config = None
    runner._provider_routing = {}
    runner._fallback_model = None
    runner._show_reasoning = False
    runner._busy_input_mode = busy_mode
    runner._set_session_env = lambda _context: None
    runner._emit_gateway_run_progress = AsyncMock()
    # The model/session turn: entering it at all is the failure.
    runner._handle_message_with_agent = AsyncMock(side_effect=AssertionError("an agent turn was started"))
    runner._run_agent = AsyncMock(side_effect=AssertionError("the agent ran"))
    adapter.set_message_handler(runner._handle_message)
    adapter.gateway_runner = runner
    return runner, adapter


def _key(runner, source=None):
    return runner._session_key_for_source(source or _source())


def _assert_no_turn(runner):
    """No model or session turn. The turn entry points raise if entered, which is the real guard: transcript rows
    are written only by a turn (and ``_session_db`` is None here); the session-store checks below are a second,
    weaker net for the store's own writers."""
    runner._handle_message_with_agent.assert_not_called()
    runner._run_agent.assert_not_called()
    for writer in ("append_to_transcript", "rewrite_transcript", "update_session"):
        assert not getattr(runner.session_store, writer).called, f"the transcript was touched ({writer})"


def _listed(reply):
    """Every ``!name`` in a listing (the compact form or the per-line form), in order."""
    import re

    lines = reply.splitlines()
    if lines and lines[0].startswith("Commands you can use here ("):
        return re.findall(r"`!([a-z0-9_-]+)`", lines[0].split(": ", 1)[1])
    return [re.match(r"- `!([a-z0-9_-]+)", line).group(1) for line in lines if line.startswith("- `!")]


# ── 1. idle, authorized owner: /, /m, !, !m list and take no turn ─────────────────────────────────────────────

@pytest.mark.parametrize("body", ["/", "!"])
async def test_idle_bare_sign_lists_every_permitted_command(wired, body):
    runner, adapter = _runner()
    reply = await bounded(runner._handle_message(_event(body)))

    assert reply.startswith("Commands you can use here (") and reply.endswith(LISTING_FOOTER)
    names = set(_listed(reply))
    assert {"help", "new", "status", "newroom", "mood", "meditate"} <= names
    assert cd.LISTING not in names
    assert wired.dispatch_results == [(_event(body).text, {"action": "rewrite", "text": "/commands-matching"})]
    assert wired.ran == [] and adapter.sent == []
    _assert_no_turn(runner)


@pytest.mark.parametrize("body", ["/m", "!m", "/M", "!M"])
async def test_idle_prefix_lists_only_permitted_commands_starting_with_it(wired, body):
    runner, adapter = _runner()
    reply = await bounded(runner._handle_message(_event(body)))

    lines = reply.splitlines()
    assert lines[0] == "Commands starting with `!m` that you can use here:"
    assert lines[-1] == LISTING_FOOTER
    names = _listed(reply)
    assert names and all(name.startswith("m") for name in names)
    assert {"model", "mood", "meditate"} <= set(names) and "newroom" not in names
    assert "- `!mood` — Set a mood" in lines
    assert wired.ran == [] and adapter.sent == []
    _assert_no_turn(runner)


# ── 2. exact commands keep precedence ─────────────────────────────────────────────────────────────────────────

async def _builtin(runner, name):
    """What the pinned built-in handler itself answers (the reference the gateway reply must equal)."""
    return await bounded(getattr(runner, f"_handle_{name}_command")(_event(f"/{name}")))


@pytest.mark.parametrize("body", ["/help", "!help", "!HELP"])
async def test_help_is_still_the_built_in_help(wired, body):
    runner, adapter = _runner()
    reply = await bounded(runner._handle_message(_event(body)))

    assert reply == await _builtin(runner, "help")
    assert not reply.startswith(("Commands you can use here", "Commands starting with"))
    assert wired.dispatch_results == [("/help", None)]  # the hook left it alone
    assert wired.ran == [] and adapter.sent == []
    _assert_no_turn(runner)


@pytest.mark.parametrize("body", ["/v", "!v"])
async def test_a_registry_alias_even_one_letter_long_is_dispatched_as_itself(wired, body):
    """``v`` is the registry alias of ``/version``: exact, so ``/v`` is the version and never "commands starting
    with v"."""
    runner, adapter = _runner()
    reply = await bounded(runner._handle_message(_event(body)))

    assert reply == await _builtin(runner, "version")
    assert wired.dispatch_results == [("/v", None)]
    assert wired.ran == [] and adapter.sent == []
    _assert_no_turn(runner)


@pytest.mark.parametrize(("body", "ran"), [("/newroom Trip", ("newroom", "Trip")), ("!newroom Trip", ("newroom", "Trip")),
                                          ("/mood", ("mood", "")), ("!mood", ("mood", "")),
                                          ("/newroom", ("newroom", ""))])
async def test_an_exact_plugin_command_runs_itself_and_nothing_is_listed(wired, body, ran):
    runner, adapter = _runner()
    reply = await bounded(runner._handle_message(_event(body)))

    assert reply == f"RAN {ran[0]} {ran[1]}".rstrip()
    assert wired.ran == [ran]
    assert wired.dispatch_results[0][1] is None
    assert adapter.sent == []
    _assert_no_turn(runner)


# ── 3. a single prefix match is listed, never run ─────────────────────────────────────────────────────────────

@pytest.mark.parametrize("body", ["/moo", "!moo", "!MOO", "/mood_"])
async def test_a_single_prefix_match_is_listed_not_run(wired, body):
    """``/mo`` would also match the built-ins ``/moa`` and ``/model``; ``/moo`` matches only the plugin ``mood``."""
    runner, adapter = _runner()
    reply = await bounded(runner._handle_message(_event(body)))

    if body == "/mood_":  # not a prefix of anything: the no-match reply, still nothing run
        assert reply == "No command you can use here starts with `!mood_`. Send `!` alone for the full list."
    else:
        assert _listed(reply) == ["mood"]
        assert "- `!mood` — Set a mood" in reply.splitlines() and reply.endswith(LISTING_FOOTER)
    assert wired.ran == [] and adapter.sent == []
    _assert_no_turn(runner)


async def test_a_single_prefix_of_newroom_lists_it_and_creates_no_room(wired):
    runner, adapter = _runner()
    reply = await bounded(runner._handle_message(_event("!newr")))

    assert _listed(reply) == ["newroom"]
    assert "- `!newroom <name>` — Create a new private encrypted room" in reply.splitlines()
    assert wired.ran == [] and adapter.sent == []
    _assert_no_turn(runner)


# ── 4. unauthorized senders get nothing at all ────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("chat_type", ["dm", "group"])
@pytest.mark.parametrize("body", ["/", "/m", "!", "!m", "/commands-matching", "/commands-matching m", "/mo"])
async def test_an_unauthorized_sender_gets_no_reply_and_no_turn(wired, body, chat_type):
    runner, adapter = _runner()
    stranger = _source(user=GUEST, chat="!elsewhere:example.invalid", chat_type=chat_type)
    reply = await bounded(runner._handle_message(_event(body, source=stranger)))

    assert reply is None
    assert adapter.sent == []  # nothing to the sender (and, with no home channel, nothing anywhere)
    assert wired.ran == []
    assert wired.hooks.count("pre_gateway_dispatch") == 1  # the hook ran (before auth) and only rewrote
    result = wired.dispatch_results[0][1]
    assert result is None or result["action"] == "rewrite"
    _assert_no_turn(runner)
    # nothing about the stranger's session was created or claimed
    assert runner._peek_session_state(_key(runner, stranger)) is None


async def test_the_hook_runs_before_auth_but_auth_still_decides(wired):
    """Same text, same room: the owner gets the listing, the stranger nothing."""
    runner, adapter = _runner()
    stranger = _source(user=GUEST)
    assert await bounded(runner._handle_message(_event("!m", source=stranger))) is None
    assert (await bounded(runner._handle_message(_event("!m")))).startswith("Commands starting with `!m`")
    assert adapter.sent == [] and wired.ran == []
    _assert_no_turn(runner)


# ── permission filtering through the gateway's own policy ─────────────────────────────────────────────────────

async def test_newroom_is_listed_only_for_the_owner_in_an_owner_bot_dm(wired, monkeypatch):
    monkeypatch.setenv("MATRIX_ALLOWED_USERS", f"{OWNER},{GUEST}")  # gateway auth: both may talk
    runner, _adapter = _runner()

    owner_main = await bounded(runner._handle_message(_event("!n")))
    owner_other = await bounded(runner._handle_message(_event("!n", source=_source(chat="!other:example.invalid"))))
    assert "newroom" in _listed(owner_main) and "new" in _listed(owner_main)
    assert "newroom" in _listed(owner_other) and "new" in _listed(owner_other)
    # an authorized guest (even in a room the adapter calls a DM): Utils does not rewrite; the gateway decides
    assert await bounded(cd.pre_gateway_dispatch(event=_event("!n", source=_source(user=GUEST)), gateway=runner)) is None
    assert wired.ran == []
    _assert_no_turn(runner)


ADMIN = "@admin:example.invalid"


def _gated(runner, *, allowed=(), admins=(OWNER,)):
    from gateway.config import PlatformConfig

    runner.config.platforms[_platform()] = PlatformConfig(
        enabled=True, token="synthetic", extra={"allow_admin_from": list(admins), "user_allowed_commands": list(allowed)})


async def test_under_gating_the_admin_lists_everything(wired, monkeypatch):
    monkeypatch.setenv("MATRIX_ALLOWED_USERS", f"{OWNER},{GUEST}")
    runner, _adapter = _runner()
    _gated(runner, allowed=["mood", "status"])

    names = set(_listed(await bounded(runner._handle_message(_event("!")))))
    assert {"new", "approvals", "newroom", "mood", "meditate"} <= names
    _assert_no_turn(runner)


async def test_under_gating_a_non_admin_owner_who_may_list_sees_only_what_they_may_run(wired, monkeypatch):
    runner, _adapter = _runner()
    _gated(runner, allowed=["mood", "status", cd.LISTING], admins=[ADMIN])

    reply = await bounded(runner._handle_message(_event("!")))
    assert set(_listed(reply)) == {"help", "whoami", "mood", "status"}  # no skills, no /newroom, no listing itself
    assert wired.ran == []
    _assert_no_turn(runner)


async def test_under_gating_a_non_admin_owner_without_the_listing_permission_gets_their_help(wired, monkeypatch):
    """A gated non-admin owner whose ``user_allowed_commands`` lacks the listing gets the built-in ``/help`` (always
    allowed, filtered to what they may run) instead of a refusal naming a command they never typed."""
    runner, _adapter = _runner()
    _gated(runner, allowed=["mood", "status"], admins=[ADMIN])
    guest = _source()  # the owner, in their DM, as a gated non-admin

    reply = await bounded(runner._handle_message(_event("!", source=guest)))
    assert [result for _text, result in wired.dispatch_results] == [{"action": "rewrite", "text": "/help"}]
    assert reply.startswith("📖") and "`/status`" in reply and not reply.startswith("Commands")
    assert runner._check_slash_access(guest, cd.LISTING) is not None  # the gateway would have refused the listing
    assert wired.ran == []
    _assert_no_turn(runner)


# ── 5. busy: a turn is running ────────────────────────────────────────────────────────────────────────────────

MODES = ["interrupt", "queue", "steer"]


class Authority:
    """Stands in for the session authority the pinned bootstrap always installs (``initialize_gateway_runtime``):
    present, so the base adapter hands busy non-command input to the gateway (``_shared_runtime_owns_input``).
    ``route_epoch`` answers like a fresh authority (no /stop or /new yet); every other use (FIFO admission, busy
    preempt, fencing) is recorded, and a discovery request must make none. Recording instead of raising: the base
    adapter swallows a busy-handler exception and would hide it."""

    def __init__(self):
        object.__setattr__(self, "used", [])

    def route_epoch(self, route):
        return 0

    def __getattr__(self, name):
        self.used.append(name)
        raise AssertionError(f"the session authority was used ({name})")


def _busy(runner, adapter, mode, *, authority=True):
    """Put a running turn on the owner's session, as both the runner and the base adapter see it."""
    runner._busy_input_mode = mode
    runner._busy_text_mode = adapter._busy_text_mode = "queue" if mode == "queue" else "interrupt"
    adapter._busy_text_debounce_seconds = 0.05
    adapter._busy_text_hard_cap_seconds = 0.2
    runner.session_authority = Authority() if authority else None
    adapter.set_busy_session_handler(runner._handle_active_session_busy_message)
    agent = RunningAgent()
    state = runner._session_state(_key(runner))
    state.turn.agent, state.turn.started_ts = agent, time.time()
    adapter._active_sessions[adapter._source_session_key(_source())] = asyncio.Event()
    assert adapter._source_session_key(_source()) == _key(runner)  # one session, as both sides key it
    return agent


def _nothing_fed(agent, runner=None):
    assert agent.steered == [] and agent.redirected == [], "text reached the running turn"
    authority = getattr(runner, "session_authority", None)
    assert authority is None or authority.used == [], f"the FIFO lane was entered: {authority.used}"


def _queued(runner, adapter):
    key = _key(runner)
    head = adapter._pending_messages.get(key)
    rest = list(runner._session_state(key).conversation.queued_events)
    return ([head] if head is not None else []) + rest


async def _until(predicate, what):
    async def wait():
        while not predicate():
            await asyncio.sleep(0.01)
    try:
        await bounded(wait())
    except TimeoutError:
        pytest.fail(f"timed out waiting for {what}")


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("body", ["!m", "!", "/"])
async def test_busy_runner_answers_a_discovery_request_with_the_built_in_help(wired, mode, body):
    """The gateway entry the busy text lane uses (the authority's ``dispatch_shared_busy`` observer): the hook sees
    the running turn, rewrites to ``/help``, and the busy slash lane dispatches it. No steer, redirect, interrupt,
    queue or turn. (A busy ``/m`` never takes this entry: see the pinned-limit test below.)"""
    runner, adapter = _runner()
    agent = _busy(runner, adapter, mode)
    help_text = await _builtin(runner, "help")

    reply = await bounded(runner._handle_message(_event(body)))

    assert reply == help_text
    assert wired.dispatch_results == [(_event(body).text, {"action": "rewrite", "text": "/help"})]
    _nothing_fed(agent, runner)
    assert agent.interrupted == []
    assert _queued(runner, adapter) == []
    assert wired.ran == [] and adapter.sent == []
    _assert_no_turn(runner)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("body", ["!m", "!"])
async def test_busy_text_bang_through_the_base_adapter_gets_help_and_never_steers(wired, mode, body):
    """The production lane for busy TEXT: the base adapter (guard held, authority installed) hands ``!m`` to
    ``dispatch_busy_burst`` (queue mode: the text debounce burst first), whose observer calls the gateway; the
    hook rewrites it to ``/help`` before the authority's busy preempt could steer or redirect it, and the help
    reply is delivered to the room."""
    runner, adapter = _runner()
    agent = _busy(runner, adapter, mode)
    help_text = await _builtin(runner, "help")

    await bounded(adapter.handle_message(_event(body)))
    await _until(lambda: adapter.sent, "the help reply")
    await _until(lambda: not adapter._background_tasks, "the busy observer to finish")

    assert "".join(content for _chat, content in adapter.sent).replace("\n", "") == help_text.replace("\n", "")
    assert {chat for chat, _content in adapter.sent} == {MAIN}
    assert wired.dispatch_results == [(body, {"action": "rewrite", "text": "/help"})]
    _nothing_fed(agent, runner)
    assert agent.interrupted == []
    assert _queued(runner, adapter) == []
    assert wired.ran == []
    _assert_no_turn(runner)


async def test_busy_bare_slash_through_the_base_adapter_gets_help_like_a_bang(wired):
    """A bare ``/`` has no command word (``get_command()`` is empty), so the base adapter treats it as text and
    hands it to the gateway like ``!``: the hook rewrites it to ``/help`` (it is NOT queued)."""
    for mode in MODES:
        runner, adapter = _runner()
        agent = _busy(runner, adapter, mode)
        help_text = await _builtin(runner, "help")
        wired.dispatch_results.clear()

        await bounded(adapter.handle_message(_event("/")))
        await _until(lambda: adapter.sent, "the help reply")
        await _until(lambda: not adapter._background_tasks, "the busy observer to finish")

        assert "".join(content for _chat, content in adapter.sent).replace("\n", "") == help_text.replace("\n", "")
        assert wired.dispatch_results == [("/", {"action": "rewrite", "text": "/help"})], mode
        _nothing_fed(agent, runner)
        assert agent.interrupted == [] and _queued(runner, adapter) == []
        _assert_no_turn(runner)
    assert wired.ran == []


def _has_exact_miss_change():
    from gateway.run import GatewayRunner

    return hasattr(GatewayRunner, "_busy_exact_miss")


@pytest.mark.skipif(_has_exact_miss_change(), reason="documents the pinned gateway; the exact-miss change replaces it")
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("body", ["/m", "/mo", "/commands-matching"])
async def test_pinned_limit_a_busy_slash_word_interrupts_and_is_queued_then_only_vetoed(wired, mode, body):
    """PINNED GATEWAY LIMIT (not the requirement): no plugin hook runs on this lane. The base adapter does not call
    the gateway's ``_handle_message`` (so the hook does not run); the runner's busy handler queues it in-process
    as the next turn (a COMMAND is never steered or redirected). Interrupt mode also interrupts the running turn,
    as the gateway does for any unrecognized mid-run slash. The post-turn drain keeps it (only registry commands
    are discarded), the follow-up preparation hands its text to the next turn, and that turn's ``pre_llm_call``
    veto ends it before any inference."""
    from agent.turn_context import _collect_pre_llm_call_context

    runner, adapter = _runner()
    agent = _busy(runner, adapter, mode)
    event = _event(body)

    await bounded(adapter.handle_message(event))
    await _until(lambda: not adapter._background_tasks, "the busy handler")

    assert "pre_gateway_dispatch" not in wired.hooks  # never reached the hook
    _nothing_fed(agent, runner)
    assert agent.interrupted == ([body] if mode == "interrupt" else [])
    assert [queued.text for queued in _queued(runner, adapter)] == [body]
    assert adapter.sent == [] and wired.ran == []
    _assert_no_turn(runner)

    # the running turn ends; the gateway's own drain picks the queued event as the next turn's input
    pending_event, pending = await bounded(runner._run_agent_drain_pending(
        {"final_response": "done"}, adapter, _source(), _key(runner)))
    assert pending_event is event and pending == body  # not discarded by the drain's slash safety net
    next_message = await bounded(runner._prepare_profile_scoped_inbound_message_text(
        event=pending_event, source=pending_event.source, history=[], session_key=_key(runner)))
    assert isinstance(next_message, str) and next_message.rstrip().endswith(body)

    blocks: list[str] = []
    turn = SimpleNamespace(session_id="sess-synthetic", model="synthetic-model", platform="matrix",
                           _parent_session_id=None, _user_id=OWNER)
    context = _collect_pre_llm_call_context(turn, effective_task_id="task", turn_id="turn",
                                            original_user_message=next_message, messages=[],
                                            conversation_history=[], blocks=blocks)
    assert blocks == [cd.QUEUED] and context == ""  # the turn ends with this message, no inference
    assert wired.hooks.count("pre_llm_call") == 1
    _assert_no_turn(runner)


@pytest.mark.parametrize(("text", "veto"), [
    ("/m", cd.QUEUED), ("/", cd.QUEUED), ("/commands-matching m", cd.QUEUED), ("/newroom Trip", nr.QUEUED),
    ("!newroom Trip", nr.QUEUED), ("/m foo", None), ("hello", None), ("/help", None)])
def test_the_composed_pre_llm_call_veto_through_the_real_collector(wired, text, veto):
    from agent.turn_context import _collect_pre_llm_call_context

    blocks: list[str] = []
    turn = SimpleNamespace(session_id="sess-synthetic", model="synthetic-model", platform="matrix",
                           _parent_session_id=None, _user_id=OWNER)
    _collect_pre_llm_call_context(turn, effective_task_id="task", turn_id="turn", original_user_message=text,
                                  messages=[], conversation_history=[], blocks=blocks)
    assert blocks == ([veto] if veto else [])


async def test_without_the_hook_a_busy_bang_would_be_steered_into_the_running_turn(wired, monkeypatch):
    """Control for the test above: the same production lane with the hook unwired steers ``!m`` into the turn,
    so it is the rewrite that keeps discovery out of the running turn."""
    monkeypatch.setattr(wired, "pre_gateway_dispatch", lambda **kwargs: None)
    runner, adapter = _runner()
    agent = _busy(runner, adapter, "steer")

    await bounded(adapter.handle_message(_event("!m")))
    await _until(lambda: not adapter._background_tasks, "the busy observer")

    assert len(agent.steered) == 1 and agent.steered[0].endswith("!m")
    assert runner.session_authority.used == []  # steered by the busy preempt, so never admitted


@pytest.mark.xfail(strict=True, reason=(
    "Without a session authority the base adapter routes busy TEXT to its busy handler and never calls the "
    "gateway, so pre_gateway_dispatch cannot see it and steer mode feeds '!m' into the turn. The pinned bootstrap "
    "always installs the authority (gateway/run_bootstrap.py initialize_gateway_runtime), so this lane is not the "
    "production one; kept as a tripwire."))
async def test_legacy_lane_without_an_authority_does_not_steer_a_busy_bang(wired):
    runner, adapter = _runner()
    agent = _busy(runner, adapter, "steer", authority=False)

    await bounded(adapter.handle_message(_event("!m")))
    await _until(lambda: not adapter._background_tasks, "the busy handler")

    _nothing_fed(agent, runner)


# ── idle end to end: the base adapter, with the authority the pinned bootstrap installs ───────────────────────

@pytest.mark.parametrize("body", ["/", "/m", "!", "!m"])
async def test_idle_through_the_base_adapter_the_room_gets_the_listing_and_the_fifo_is_untouched(wired, body):
    runner, adapter = _runner()
    runner.session_authority = Authority()
    source = _source(chat_type="dm")
    expected = await bounded(runner._handle_message(_event(body, source=source)))  # the reply the gateway makes
    assert expected.startswith(("Commands you can use here (", "Commands starting with `!m`"))
    wired.dispatch_results.clear()

    await bounded(adapter.handle_message(_event(body, source=source)))
    await _until(lambda: adapter.sent, "the listing")
    await _until(lambda: not adapter._background_tasks and not adapter._active_sessions, "the session to settle")

    assert "".join(content for _chat, content in adapter.sent).replace("\n", "") == expected.replace("\n", "")
    assert {chat for chat, _content in adapter.sent} == {MAIN}
    assert runner.session_authority.used == []
    assert wired.ran == []
    _assert_no_turn(runner)


# ── unauthorized while busy: still nothing ────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("body", ["/", "/m", "!", "!m"])
async def test_an_unauthorized_sender_in_a_busy_session_gets_nothing(wired, mode, body):
    """A stranger whose own session is busy (a shared lane would look the same): the bang/bare path reaches the
    hook (rewrite to /help) and is then dropped by the gateway's auth; ``/m`` is dropped by the busy handler's
    auth. Nothing is sent, queued, steered, redirected, interrupted or run."""
    runner, adapter = _runner()
    stranger = _source(user=GUEST, chat="!elsewhere:example.invalid")
    owner_agent = _busy(runner, adapter, mode)
    agent = RunningAgent()
    state = runner._session_state(_key(runner, stranger))
    state.turn.agent, state.turn.started_ts = agent, time.time()
    adapter._active_sessions[adapter._source_session_key(stranger)] = asyncio.Event()

    await bounded(adapter.handle_message(_event(body, source=stranger)))
    await _until(lambda: not adapter._background_tasks, "the busy lane")

    assert adapter.sent == []
    for running in (agent, owner_agent):
        _nothing_fed(running, runner)
        assert running.interrupted == []
    assert adapter._pending_messages == {} and not state.conversation.queued_events
    assert wired.ran == []
    assert all(result is None or result["action"] == "rewrite" for _text, result in wired.dispatch_results)
    _assert_no_turn(runner)


# ── 6. /m with arguments and ordinary text: exactly the gateway's default ─────────────────────────────────────

async def _default_and_wired(wired, monkeypatch, body, *, running_mode=None):
    """(reply, agent calls, steered) with the discovery hook wired and with it unwired, for the same input."""
    outcomes = []
    for hooked in (True, False):
        if not hooked:
            monkeypatch.setattr(wired, "pre_gateway_dispatch", lambda **kwargs: None)
        runner, adapter = _runner()
        runner._handle_message_with_agent = AsyncMock(return_value="AGENT REPLY")
        # no authority: a busy queue-mode follow-up would otherwise need real durable FIFO admission (admit_native)
        agent = _busy(runner, adapter, running_mode, authority=False) if running_mode else None
        reply = await bounded(runner._handle_message(_event(body)))
        calls = [call.args[0].text for call in runner._handle_message_with_agent.await_args_list]
        outcomes.append((reply, calls, agent.steered if agent else None, agent.redirected if agent else None,
                         [queued.text for queued in _queued(runner, adapter)]))
    return outcomes


@pytest.mark.parametrize("body", ["/m foo", "!m foo", "/m  foo bar", "hello", "m", "! m", "!!", "/m/", "/é"])
async def test_idle_arguments_and_ordinary_text_are_the_gateway_default(wired, monkeypatch, body):
    with_hook, without_hook = await _default_and_wired(wired, monkeypatch, body)
    assert with_hook == without_hook
    assert all(result is None for _text, result in wired.dispatch_results)
    assert wired.ran == []


async def test_idle_slash_m_with_arguments_is_the_unknown_command_notice(wired, monkeypatch):
    (reply, calls, *_rest), _ = await _default_and_wired(wired, monkeypatch, "/m foo")
    assert "/m" in reply and not reply.startswith("Commands") and calls == []


async def test_idle_ordinary_text_is_one_agent_turn(wired, monkeypatch):
    (reply, calls, *_rest), _ = await _default_and_wired(wired, monkeypatch, "hello")
    assert reply == "AGENT REPLY" and calls == ["hello"]


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("body", ["!m foo", "hello"])
async def test_busy_arguments_and_ordinary_text_are_the_gateway_default(wired, monkeypatch, mode, body):
    with_hook, without_hook = await _default_and_wired(wired, monkeypatch, body, running_mode=mode)
    assert with_hook == without_hook
    assert all(result is None for _text, result in wired.dispatch_results)


# ── the listing command typed by its own name ─────────────────────────────────────────────────────────────────

async def test_the_listing_command_typed_by_name_after_a_discovery_request_lists(wired):
    runner, _adapter = _runner()
    await bounded(runner._handle_message(_event("!")))  # binds the gateway (cd._gateway)
    reply = await bounded(runner._handle_message(_event("!commands-matching mo")))
    assert reply.startswith("Commands starting with `!mo`") and "mood" in _listed(reply)
    assert wired.ran == []
    _assert_no_turn(runner)


async def test_the_listing_command_typed_by_name_in_a_fresh_process_lists(wired):
    """Was a defect (the gateway was bound only by a rewritten request): every message binds it now."""
    assert cd._gateway is None  # a fresh process: no discovery request yet
    runner, _adapter = _runner()
    reply = await bounded(runner._handle_message(_event("!commands-matching m")))
    assert reply != cd.UNAVAILABLE and reply.startswith("Commands starting with `!m`")


# ── with the narrow gateway change (logs/matrix-command-discovery-gateway-exact-miss.patch) ───────────────────

@pytest.mark.skipif(not _has_exact_miss_change(), reason="needs the gateway exact-miss change (pinned Hermes lacks it)")
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("body", ["/m", "/mo", "/zz", "/zz now", "/commands-matching", "/commands_matching",
                                  "/newroom Trip"])
async def test_with_the_gateway_change_a_busy_slash_word_never_interrupts_queues_or_reaches_a_turn(wired, mode, body):
    """The base adapter hands a busy ``/word`` to the busy handler. With the change, a plugin command is rejected
    like ``busy_policy="reject"``; any other unknown word is offered to ``pre_gateway_dispatch`` (the discovery hook
    rewrites ``/m`` to ``/help``, dispatched per its busy_policy) and otherwise gets the idle unknown-command reply.
    Nothing interrupts, steers, redirects or queues; no turn starts, so ``pre_llm_call`` never runs and the
    transcript is untouched; no plugin handler runs."""
    runner, adapter = _runner()
    agent = _busy(runner, adapter, mode)
    help_text = await _builtin(runner, "help")

    await bounded(adapter.handle_message(_event(body)))
    await _until(lambda: adapter.sent, "the busy reply")
    await _until(lambda: not adapter._background_tasks, "the busy handler")

    sent = "".join(content for _chat, content in adapter.sent)
    if body in ("/m", "/mo", "/zz"):  # discovery requests, even with no match
        assert sent.replace("\n", "") == help_text.replace("\n", "")
    elif body == "/zz now":  # an unknown command with arguments is not one
        assert sent.startswith("Unknown command")  # the idle exact-miss reply
    else:
        assert "can't run mid-turn" in sent  # gateway.busy.slash_rejected
    _nothing_fed(agent, runner)
    assert agent.interrupted == [] and _queued(runner, adapter) == []
    assert "pre_llm_call" not in wired.hooks and wired.ran == []
    _assert_no_turn(runner)


# ── review regressions: pending reply prompts, bundles, the underscore spelling ───────────────────────────────

@pytest.mark.parametrize("reply", ["!always", "!cancel", "!ok", "!nevermind"])
async def test_a_bang_reply_to_a_pending_slash_confirm_keeps_its_meaning(wired, reply):
    from tools import slash_confirm

    runner, _adapter = _runner()
    key = runner._session_key_for_source(_source())
    choices = []

    async def handler(choice):
        choices.append(choice)
        return f"CONFIRMED {choice}"

    slash_confirm.register(key, "cid", "reload-mcp", handler)
    try:
        out = await bounded(runner._handle_message(_event(reply)))
    finally:
        slash_confirm.clear(key)
    assert [result for _text, result in wired.dispatch_results] == [None]  # left alone: the prompt owns it
    assert not (out or "").startswith(("Commands", "No command"))
    _assert_no_turn(runner)


async def test_a_pending_update_prompt_keeps_bang_answers(wired):
    runner, _adapter = _runner()
    runner._session_state(_key(runner)).persistent.update_prompt_pending = True
    await bounded(runner._handle_message(_event("!y")))
    assert [result for _text, result in wired.dispatch_results] == [None]


async def test_an_exact_skill_bundle_is_never_shadowed_and_is_listed(wired, monkeypatch, isolated):
    (isolated / "skill-bundles").mkdir()
    (isolated / "skill-bundles" / "research.yaml").write_text("name: research\nskills: [meditate]\n")
    from agent.skill_bundles import resolve_bundle_command_key

    assert resolve_bundle_command_key("research") == "/research" and cd.is_exact_command("research")
    runner, _adapter = _runner()
    seen = []
    monkeypatch.setattr(runner, "_hm_bundle_slash_rewrite",
                        lambda event, *a: seen.append(event.text) or True, raising=False)
    runner._admit_command_turn = AsyncMock(return_value=(True, "BUNDLE TURN"))
    assert await bounded(runner._handle_message(_event("/research"))) == "BUNDLE TURN" and seen == ["/research"]
    listing = await bounded(runner._handle_message(_event("!res")))
    assert "research" in _listed(listing)


async def test_the_underscore_spelling_cannot_bypass_the_listing_permission(wired, monkeypatch):
    runner, _adapter = _runner()
    _gated(runner, allowed=["mood"], admins=[ADMIN])
    guest = _source()  # the owner as a gated non-admin, in their DM
    await bounded(runner._handle_message(_event("!", source=guest)))  # binds the gateway
    for spelling in ("/commands_matching", "/commands-matching"):
        reply = await bounded(runner._handle_message(_event(spelling, source=guest)))
        assert not (reply or "").startswith("Commands"), spelling


# ── fresh review: a pending prompt defers only what it would take (real pending state, real lanes) ──────────

@pytest.mark.parametrize("body", ["!m", "!", "/"])
async def test_idle_with_a_pending_confirm_a_discovery_request_still_lists_and_takes_no_turn(wired, body):
    from tools import slash_confirm

    runner, adapter = _runner()
    runner.session_authority = Authority()
    key = _key(runner)
    choices = []

    async def handler(choice):
        choices.append(choice)
        return f"CONFIRMED {choice}"

    slash_confirm.register(key, "cid", "reload-mcp", handler)
    try:
        reply = await bounded(runner._handle_message(_event(body)))
    finally:
        slash_confirm.clear(key)
    assert reply.startswith("Commands") and choices == []
    _nothing_fed(RunningAgent(), runner)  # the authority (FIFO admission) was never used
    _assert_no_turn(runner)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("body", ["!m", "!", "/"])
async def test_busy_with_a_pending_choice_clarify_a_discovery_request_gets_help_and_feeds_nothing(wired, mode, body):
    """The review's lane: a choice clarify is pending while a turn runs. ``!m`` is prose to it and ``/`` is
    ignored by it, so neither is its answer: the hook must still rewrite them (to ``/help`` while busy), so nothing
    is redirected, steered, interrupted or queued."""
    from tools import clarify_gateway

    runner, adapter = _runner()
    agent = _busy(runner, adapter, mode)
    key = _key(runner)
    help_text = await _builtin(runner, "help")
    clarify_gateway.register("clar-1", key, "Which one?", ["prod", "staging"])
    try:
        await bounded(adapter.handle_message(_event(body)))
        await _until(lambda: adapter.sent, "the help reply")
        await _until(lambda: not adapter._background_tasks, "the busy observer")
    finally:
        clarify_gateway.clear_session(key)
    assert "".join(content for _chat, content in adapter.sent).replace("\n", "") == help_text.replace("\n", "")
    _nothing_fed(agent, runner)
    assert agent.interrupted == [] and _queued(runner, adapter) == []
    _assert_no_turn(runner)


async def test_a_numeric_answer_to_a_pending_choice_clarify_is_left_to_it(wired):
    """``2`` is not a discovery request at all, and ``!`` + a label is prose; only real answers reach the prompt."""
    from tools import clarify_gateway

    runner, _adapter = _runner()
    key = _key(runner)
    clarify_gateway.register("clar-2", key, "Which one?", ["prod", "staging"])
    try:
        await bounded(runner._handle_message(_event("!m")))
    finally:
        clarify_gateway.clear_session(key)
    assert [result for _text, result in wired.dispatch_results] == [{"action": "rewrite",
                                                                     "text": "/commands-matching m"}]


# ── drift contract: the hook's prompt-acceptance mirror against the pinned intercepts themselves ──────────────
# (adopted from the second independent review's differential probe). The mirror reads the same state with the
# same rules as ``_hm_pending_reply_intercepts``; a Hermes upgrade that changes those rules fails here.

PROMPT_STATES = ["update", "clarify_choice", "clarify_multi", "clarify_open", "confirm", "confirm+approval",
                 "clarify_choice+confirm", "clarify_open+confirm"]
PROMPT_TEXTS = ["!", "!m", "/", "/m", "!always", "!cancel", "!ok", "!1", "!9", "!prod", "!skip", "/always", "/1"]


def _arm_prompt(runner, key, state):
    from tools import approval, clarify_gateway, slash_confirm

    async def handler(choice):
        return f"CONFIRMED {choice}"

    if state == "update":
        runner._session_state(key).persistent.update_prompt_pending = True
    if state.startswith("clarify_choice"):
        clarify_gateway.register("c1", key, "Q?", ["prod", "staging", "!prod"])
    if state == "clarify_multi":
        clarify_gateway.register("c1", key, "Q?", ["prod", "staging", "!prod"], multi_select=True)
    if state.startswith("clarify_open"):
        clarify_gateway.register("c1", key, "Q?", None)
    if "confirm" in state:
        slash_confirm.register(key, "cid", "new", handler)
    if "approval" in state:
        with approval._lock:
            approval._gateway_queues.setdefault(key, []).append(object())


def _disarm_prompts(runner, key):
    from tools import approval, clarify_gateway, slash_confirm

    runner._session_state(key).persistent.update_prompt_pending = False
    clarify_gateway.clear_session(key)
    slash_confirm.clear(key)
    with approval._lock:
        approval._gateway_queues.pop(key, None)


@pytest.mark.parametrize("state", PROMPT_STATES)
@pytest.mark.parametrize("text", PROMPT_TEXTS)
async def test_the_prompt_acceptance_mirror_agrees_with_the_pinned_intercepts(wired, state, text):
    runner, _adapter = _runner()
    runner._hm_write_update_response = staticmethod(lambda response: None)  # never a real update file
    key = _key(runner)
    _arm_prompt(runner, key, state)
    try:
        mirror = cd._reply_prompt_takes(runner, key, _event(text))
    finally:
        _disarm_prompts(runner, key)
    _arm_prompt(runner, key, state)
    try:
        real = await bounded(runner._hm_pending_reply_intercepts(_event(text), _source(), key))
    finally:
        _disarm_prompts(runner, key)
    assert mirror == (real is not None), (state, text, mirror, real)


# ── DM-only and Shared Chat coexistence through the real runner (hook order cannot matter) ──────────────────

@pytest.mark.parametrize("body", ["/", "/m", "!", "!m", "!n"])
@pytest.mark.parametrize("chat_type", ["group", "dm"])  # "dm": a stale adapter classification of the shared room
async def test_an_owner_discovery_request_in_a_shared_group_room_is_never_rewritten(wired, monkeypatch, body,
                                                                                  chat_type):
    """Shared Chat consumes every message in its rooms in ``pre_gateway_dispatch``. Whichever plugin's hook runs
    first, Utils returns None there, so it can never turn the owner's ``!``/``/m`` into a listing in a group.
    (Superseded: a ``dm``-classified Shared Chat room used to be decided by the live roster; the explicit Shared
    Chat opt-in now decides first, with no request, so a guest-empty one cannot pass the pair check.)"""
    monkeypatch.setattr(nr, "_load_config", lambda: SHARED_CHAT_CONFIG, raising=False)
    runner, _adapter = _runner()
    source = _source(chat=SHARED, chat_type=chat_type)
    result = await bounded(wired.pre_gateway_dispatch(event=_event(body, source=source), gateway=runner))
    assert result is None
    assert wired.roster_requests == []  # the opt-in alone ends it: no request in either classification
    for spelling in ("/commands-matching", "/commands_matching m"):  # typed by name: the listing says nothing
        assert await bounded(runner._handle_message(_event(spelling, source=source))) is None
    assert wired.ran == []
    _assert_no_turn(runner)


# ── correction pass (F1/F2/F3): ineligible rooms through the real runner, the real turn veto, Shared Chat ─────
# A room Utils does not act in must get no Utils post, no model turn for a Utils request, no side effect, and (when
# the adapter itself calls it a group) no room API call. The model turn below is the pinned turn up to inference:
# the REAL ``pre_llm_call`` collector runs over the turn's text and a veto ends the turn with its message as the
# delivered reply (``agent/conversation_loop.py`` ``_turn_without_loop``); otherwise the model is called.

GROUP = "!group:example.invalid"  # an admitted (allowlisted) group: owner, bot and a guest
STALE = "!stale:example.invalid"  # the adapter still calls it a DM (stale cache), but a guest has joined
SKIP = "skip"
SHARED_CHAT_CONFIG = {"plugins": {"entries": {"matrix-shared-chat": {"settings": {"policy": {
    "owner": OWNER,
    "rooms": {SHARED: {"guests": [],  # every guest has gone: the guest list is empty, the opt-in stays
                       "projection": {"label": "Owner", "timezone": "UTC", "entries": []}}}}}}}}}


def _turn(runner):
    """Replace the model turn with the pinned turn up to inference (see above); record what reached the model."""
    seen = SimpleNamespace(model=[], vetoed=[])

    async def turn(event, source, _quick_key, _generation):
        from agent.turn_context import _collect_pre_llm_call_context

        blocks: list[str] = []
        agent = SimpleNamespace(session_id="sess-synthetic", model="synthetic-model", platform="matrix",
                                _parent_session_id=None, _user_id=source.user_id)
        _collect_pre_llm_call_context(agent, effective_task_id="task", turn_id="turn", original_user_message=event.text,
                                      messages=[], conversation_history=[], blocks=blocks)
        if blocks:
            seen.vetoed.append(event.text)
            return blocks[0]
        seen.model.append(event.text)
        return "MODEL REPLY"

    runner._handle_message_with_agent = turn
    return seen


def _actions(wired):
    return [None if result is None else result["action"] for _text, result in wired.dispatch_results]


def _busy_on(runner, adapter, mode, source, *, authority=False, adapter_busy=False):
    """A running turn on ``source``'s session as the runner sees it; the base adapter's guard only if asked."""
    runner._busy_input_mode = mode
    runner._busy_text_mode = adapter._busy_text_mode = "queue" if mode == "queue" else "interrupt"
    adapter._busy_text_debounce_seconds, adapter._busy_text_hard_cap_seconds = 0.05, 0.2
    runner.session_authority = Authority() if authority else None
    adapter.set_busy_session_handler(runner._handle_active_session_busy_message)
    agent = RunningAgent()
    state = runner._session_state(_key(runner, source))
    state.turn.agent, state.turn.started_ts = agent, time.time()
    if adapter_busy:
        adapter._active_sessions[adapter._source_session_key(source)] = asyncio.Event()
    return agent


def _queued_on(runner, adapter, source):
    key = _key(runner, source)
    head = adapter._pending_messages.get(key)
    return ([head] if head is not None else []) + list(runner._session_state(key).conversation.queued_events)


@pytest.mark.parametrize("body", ["/", " / "])
async def test_f1_idle_bare_slash_in_an_admitted_group_posts_nothing_and_takes_no_turn(wired, body):
    wired.rosters[GROUP] = [OWNER, BOT, GUEST]
    runner, adapter = _runner()
    seen = _turn(runner)

    reply = await bounded(runner._handle_message(_event(body, source=_source(chat=GROUP, chat_type="group"))))

    assert reply is None, f"posted in the group: {reply!r}"
    assert seen.vetoed == [] and seen.model == []
    assert adapter.sent == [] and wired.ran == []
    assert wired.roster_requests == []  # the adapter called it a group: no room API call
    assert _actions(wired) == [SKIP]


@pytest.mark.parametrize("body", ["/m", "/zz", "/newroom Trip", "/commands-matching m", "/commands_matching"])
async def test_f1_idle_reserved_slash_forms_in_a_group_are_dropped_with_no_room_call(wired, body):
    """Idle, the gateway would answer these itself (an unknown-command notice, or Utils' own handler, silent in a
    group); Utils drops them at ingress instead, so nothing at all is posted and no handler runs."""
    wired.rosters[GROUP] = [OWNER, BOT, GUEST]
    runner, adapter = _runner()
    seen = _turn(runner)

    reply = await bounded(runner._handle_message(_event(body, source=_source(chat=GROUP, chat_type="group"))))

    assert reply is None and adapter.sent == [] and wired.ran == []
    assert seen.vetoed == [] and seen.model == []
    assert wired.roster_requests == [] and _actions(wired) == [SKIP]


@pytest.mark.parametrize("body", ["/", "!", "!m", "/m"])
async def test_f1_idle_stale_dm_rejected_by_the_live_roster_posts_nothing_and_takes_no_turn(wired, body):
    wired.rosters[STALE] = [OWNER, BOT, GUEST]
    runner, adapter = _runner()
    seen = _turn(runner)

    reply = await bounded(runner._handle_message(_event(body, source=_source(chat=STALE, chat_type="dm"))))

    assert reply is None, f"posted in the stale DM: {reply!r}"
    assert seen.vetoed == [] and seen.model == []
    assert adapter.sent == [] and wired.ran == []
    assert f"/_matrix/client/v3/rooms/{STALE}/members" in wired.roster_requests  # the live roster decided
    assert _actions(wired) == [SKIP]


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("chat", [GROUP, STALE])
@pytest.mark.parametrize("body", ["/", "/m", "/newroom Trip", "/commands-matching", "/commands-matching m"])
async def test_f2_gateway_busy_reserved_forms_outside_the_dm_are_dropped_not_queued_interrupted_or_vetoed(
        wired, mode, chat, body):
    """The gateway-busy lane (the runner's turn is running, the base adapter's guard is not held, so the message
    reaches ``_handle_message`` and the ingress hook): nothing is interrupted, steered or queued, so no later turn
    can veto it visibly or hand it to the model."""
    wired.rosters[GROUP] = wired.rosters[STALE] = [OWNER, BOT, GUEST]
    runner, adapter = _runner()
    seen = _turn(runner)
    source = _source(chat=chat, chat_type="group" if chat == GROUP else "dm")
    agent = _busy_on(runner, adapter, mode, source)

    reply = await bounded(runner._handle_message(_event(body, source=source)))

    assert reply is None and adapter.sent == []
    _nothing_fed(agent, runner)
    assert agent.interrupted == [], "the running turn was interrupted"
    assert _queued_on(runner, adapter, source) == [], "queued for a later (vetoed or modelled) turn"
    assert seen.vetoed == [] and seen.model == [] and wired.ran == []
    assert _actions(wired) == [SKIP]
    if chat == GROUP:
        assert wired.roster_requests == []


@pytest.mark.xfail(strict=True, reason=(
    "BLOCKED SEAM (pinned gateway): on the ADAPTER-busy lane the base adapter hands a busy /word to "
    "GatewayRunner._handle_active_session_busy_message (gateway/run_busy.py), which interrupts/queues it with no "
    "plugin hook; its replay (_run_agent_drain_pending -> _run_agent_queued_followup) reaches only pre_llm_call, "
    "whose veto must carry a non-empty message that is delivered (_turn_without_loop). No supported plugin "
    "interface can make that replay both silent and model-free in a group (see README under Queued commands)."))
@pytest.mark.parametrize("body", ["/m", "/newroom Trip"])
async def test_f2_blocked_adapter_busy_slash_word_in_a_group_is_neither_posted_nor_modelled(wired, body):
    runner, adapter = _runner()
    source = _source(chat=GROUP, chat_type="group")
    _busy_on(runner, adapter, "queue", source, authority=True, adapter_busy=True)

    await bounded(adapter.handle_message(_event(body, source=source)))
    await _until(lambda: not adapter._background_tasks, "the busy handler")
    queued = _queued_on(runner, adapter, source)
    vetoed: list[str] = []
    if queued:  # the replay: the gateway's own drain, then the next turn's pre_llm_call
        from agent.turn_context import _collect_pre_llm_call_context

        pending_event, pending = await bounded(runner._run_agent_drain_pending(
            {"final_response": "done"}, adapter, source, _key(runner, source)))
        turn = SimpleNamespace(session_id="sess-synthetic", model="synthetic-model", platform="matrix",
                               _parent_session_id=None, _user_id=OWNER)
        _collect_pre_llm_call_context(turn, effective_task_id="task", turn_id="turn", original_user_message=pending,
                                      messages=[], conversation_history=[], blocks=vetoed)
    assert queued == [] and vetoed == [] and adapter.sent == []


@pytest.mark.parametrize("body", ["/m", "/newroom Trip", "/commands-matching"])
async def test_f2_pinned_seam_fallback_the_group_replay_is_vetoed_and_never_reaches_the_model(wired, body):
    """What the pinned gateway does on that lane today, with this plugin (the BLOCKED residual, pinned so a change is
    seen): no hook runs, the word is queued as the next turn, and that turn's ``pre_llm_call`` veto ends it before
    inference with the fixed notice. Fail closed: the raw command never reaches a model; the notice is posted."""
    from agent.turn_context import _collect_pre_llm_call_context

    runner, adapter = _runner()
    source = _source(chat=GROUP, chat_type="group")
    _busy_on(runner, adapter, "queue", source, authority=True, adapter_busy=True)

    await bounded(adapter.handle_message(_event(body, source=source)))
    await _until(lambda: not adapter._background_tasks, "the busy handler")

    assert "pre_gateway_dispatch" not in wired.hooks  # the seam: no plugin hook on this lane
    assert [queued.text for queued in _queued_on(runner, adapter, source)] == [body]
    pending_event, pending = await bounded(runner._run_agent_drain_pending(
        {"final_response": "done"}, adapter, source, _key(runner, source)))
    next_message = await bounded(runner._prepare_profile_scoped_inbound_message_text(
        event=pending_event, source=source, history=[], session_key=_key(runner, source)))
    blocks: list[str] = []
    turn = SimpleNamespace(session_id="sess-synthetic", model="synthetic-model", platform="matrix",
                           _parent_session_id=None, _user_id=OWNER)
    context = _collect_pre_llm_call_context(turn, effective_task_id="task", turn_id="turn",
                                            original_user_message=next_message, messages=[], conversation_history=[],
                                            blocks=blocks)
    assert blocks in ([cd.QUEUED], [nr.QUEUED]) and context == ""  # vetoed: no inference request is made
    assert wired.ran == [] and wired.roster_requests == []
    _assert_no_turn(runner)


async def test_f1_the_genuine_owner_bot_dm_still_works_on_every_lane(wired, monkeypatch):
    """The allowlisted owner+bot DM (MAIN is on MATRIX_ALLOWED_ROOMS) with a Shared Chat policy naming another room:
    idle listing, an exact plugin command, the gateway-busy /help, and a busy /newroom queued for its DM notice."""
    monkeypatch.setattr(nr, "_load_config", lambda: SHARED_CHAT_CONFIG, raising=False)
    runner, adapter = _runner()
    seen = _turn(runner)

    assert (await bounded(runner._handle_message(_event("/")))).startswith("Commands you can use here (")
    assert (await bounded(runner._handle_message(_event("!m")))).startswith("Commands starting with `!m`")
    assert await bounded(runner._handle_message(_event("/newroom Trip"))) == "RAN newroom Trip"
    assert wired.ran == [("newroom", "Trip")] and seen.model == [] and seen.vetoed == []

    help_text = await _builtin(runner, "help")
    agent = _busy_on(runner, adapter, "queue", _source())
    assert await bounded(runner._handle_message(_event("/m"))) == help_text
    await bounded(runner._handle_message(_event("/newroom Later")))
    assert [queued.text for queued in _queued_on(runner, adapter, _source())] == ["/newroom Later"]  # unchanged
    _nothing_fed(agent, runner)
    assert SKIP not in _actions(wired)


async def _group_outcome(wired, monkeypatch, body, *, hooked, mode=None):
    if not hooked:
        monkeypatch.setattr(wired, "pre_gateway_dispatch", lambda **kwargs: None)
    runner, adapter = _runner()
    seen = _turn(runner)
    source = _source(chat=GROUP, chat_type="group")
    agent = _busy_on(runner, adapter, mode, source) if mode else None
    reply = await bounded(runner._handle_message(_event(body, source=source)))
    return (reply, seen.model, seen.vetoed, list(wired.ran), [q.text for q in _queued_on(runner, adapter, source)],
            agent.steered if agent else None, agent.interrupted if agent else None)


GROUP_TRAFFIC = [(None, body) for body in ("hello", "/help", "!help", "/mood", "!mood", "/m foo", "!m", "!",
                                            "!m foo", "!wow", "what about /m?", "/version")] + [
    (mode, body) for mode in MODES for body in ("hello", "!m", "!", "!m foo", "/m foo", "/help", "/mood")]


@pytest.mark.parametrize(("mode", "body"), GROUP_TRAFFIC)
async def test_f1_ordinary_group_chat_and_valid_commands_are_exactly_the_gateway_default(wired, monkeypatch, mode,
                                                                                        body):
    """Utils' early hook changes nothing for ordinary group traffic: plain text, ``!`` words (chat text in a group,
    as the adapter itself treats unknown ``!`` words), built-ins and other plugins' commands, idle and busy (the
    gateway-busy lane, where the hook runs)."""
    wired.rosters[GROUP] = [OWNER, BOT, GUEST]
    with_hook = await _group_outcome(wired, monkeypatch, body, hooked=True, mode=mode)
    results = list(wired.dispatch_results)
    wired.ran.clear()
    without_hook = await _group_outcome(wired, monkeypatch, body, hooked=False, mode=mode)
    assert with_hook == without_hook
    assert all(result is None for _text, result in results)
    assert wired.roster_requests == []


class SharedChat:
    """Matrix Shared Chat's documented hook contract (inputs/shared-chat/README.md): in a configured room every
    message is consumed in ``pre_gateway_dispatch`` (its own notices go out through the adapter); elsewhere the
    event is returned untouched. Recorded, never real."""

    def __init__(self, rooms):
        self.rooms, self.handled = set(rooms), []

    async def __call__(self, event=None, gateway=None, **_kwargs):
        if event.source.chat_id in self.rooms:
            self.handled.append(event.text)
            return {"action": "skip", "reason": "matrix-shared-chat"}
        return None


def _two_hooks(wired, monkeypatch, order, shared):
    """Both plugins' ``pre_gateway_dispatch`` in registration ``order``: the gateway takes the first skip/rewrite."""
    import hermes_cli.lifecycle as lifecycle
    import hermes_cli.plugins as plugins

    async def ainvoke(name, **kwargs):
        if name != "pre_gateway_dispatch":
            return wired.invoke(name, **kwargs)
        wired.hooks.append(name)
        results = []
        for plugin in order:
            result = await (wired.pre_gateway_dispatch(**kwargs) if plugin == "utils" else shared(**kwargs))
            if result is not None:
                results.append(result)
        return results

    monkeypatch.setattr(plugins, "ainvoke_hook", ainvoke)
    monkeypatch.setattr(lifecycle, "ainvoke_hook", ainvoke)


@pytest.mark.parametrize("order", [("utils", "shared"), ("shared", "utils")])
@pytest.mark.parametrize("chat_type", ["dm", "group"])  # "dm": the guests left, so the adapter now calls it a DM
@pytest.mark.parametrize("body", ["!", "/", "!m", "/m", "/newroom Trip", "/commands-matching", "/freebusy", "hello"])
async def test_f3_a_guest_empty_shared_chat_room_is_shared_chats_in_either_hook_order(wired, monkeypatch, order,
                                                                                      chat_type, body):
    monkeypatch.setattr(nr, "_load_config", lambda: SHARED_CHAT_CONFIG, raising=False)
    wired.rosters[SHARED] = [OWNER, BOT]  # the live roster is exactly owner + bot now: it would pass the pair check
    shared = SharedChat([SHARED])
    _two_hooks(wired, monkeypatch, order, shared)
    runner, adapter = _runner()
    seen = _turn(runner)

    reply = await bounded(runner._handle_message(_event(body, source=_source(chat=SHARED, chat_type=chat_type))))

    assert reply is None and adapter.sent == []
    assert shared.handled == [_event(body).text], "Shared Chat's own handling was pre-empted"
    assert all(result is None for _text, result in wired.dispatch_results)  # Utils never rewrote or dropped it
    assert wired.roster_requests == [] and wired.ran == []  # Utils made no room call and ran nothing
    assert seen.model == [] and seen.vetoed == []


async def test_f3_the_listing_typed_by_name_in_a_guest_empty_shared_chat_room_says_nothing(wired, monkeypatch):
    monkeypatch.setattr(nr, "_load_config", lambda: SHARED_CHAT_CONFIG, raising=False)
    wired.rosters[SHARED] = [OWNER, BOT]
    runner, _adapter = _runner()
    await bounded(runner._handle_message(_event("!")))  # binds the gateway (a listing in the owner's real DM)
    wired.roster_requests.clear()
    for spelling in ("/commands-matching", "/commands_matching m"):
        assert await bounded(runner._handle_message(_event(spelling, source=_source(chat=SHARED)))) is None
    assert wired.roster_requests == []
    _assert_no_turn(runner)


# ── release review, reviewer A (nuisance): an attachment whose caption is a literal slash ───────────────────────
# Reproduced through the pinned pieces: the Matrix adapter puts a media event's caption in ``event.text``; Utils'
# ingress hook leaves media events alone (never a drop, never a rewrite); the gateway dispatches the caption only if
# its command word is known, so an empty command word (``/``) becomes a model turn; ``_prepare_inbound_message_text``
# builds that turn's text (document note + caption, or the bare caption when images go natively to a vision model);
# and ``pre_llm_call`` sees only that text, with no media, room or lane field.

def _media_event(tmp_path, caption, kind, source):
    from gateway.platforms.event import MessageEvent, MessageType

    name, mime, mtype = {"document": ("notes.pdf", "application/pdf", MessageType.DOCUMENT),
                         "image": ("photo.png", "image/png", MessageType.PHOTO)}[kind]
    path = tmp_path / name
    path.write_bytes(b"%PDF-1.4 synthetic" if kind == "document" else b"\x89PNG\r\n\x1a\nsynthetic")
    return MessageEvent(text=caption, message_type=mtype, source=source, message_id="$media",
                        media_urls=[str(path)], media_types=[mime], media_filenames=[name])


def _prepared_turn(runner):
    """The model turn as the pinned gateway prepares it (attachment notes included), up to inference."""
    seen = SimpleNamespace(model=[], vetoed=[])

    async def turn(event, source, quick_key, _generation):
        from agent.turn_context import _collect_pre_llm_call_context

        text = await runner._prepare_inbound_message_text(event=event, source=source, history=[],
                                                          session_key=quick_key)
        blocks: list[str] = []
        agent = SimpleNamespace(session_id="sess-synthetic", model="synthetic-model", platform="matrix",
                                _parent_session_id=None, _user_id=source.user_id)
        _collect_pre_llm_call_context(agent, effective_task_id="task", turn_id="turn", original_user_message=text,
                                      messages=[], conversation_history=[], blocks=blocks)
        (seen.vetoed if blocks else seen.model).append(text)
        return blocks[0] if blocks else "MODEL REPLY"

    runner._handle_message_with_agent = turn
    return seen


def _media_runner(monkeypatch):
    runner, adapter = _runner()
    monkeypatch.setattr(runner, "_decide_image_input_mode", lambda **_kw: "native", raising=False)
    return runner, adapter, _prepared_turn(runner)


@pytest.mark.parametrize("kind", ["document", "image"])
@pytest.mark.parametrize("where", ["dm", "group"])
@pytest.mark.parametrize("caption", ["", "look at this", "what about /m?", "see a/b and /tmp", "!m", "/ is a slash"])
async def test_reviewer_a_ordinary_attachment_chat_reaches_the_model_untouched(wired, monkeypatch, tmp_path, kind,
                                                                               where, caption):
    wired.rosters[GROUP] = [OWNER, BOT, GUEST]
    runner, adapter, seen = _media_runner(monkeypatch)
    source = _source() if where == "dm" else _source(chat=GROUP, chat_type="group")
    reply = await bounded(runner._handle_message(_media_event(tmp_path, caption, kind, source)))
    assert reply == "MODEL REPLY" and seen.vetoed == [] and len(seen.model) == 1
    assert seen.model[0].endswith(caption)  # the caption reaches the model as written, after any attachment note
    assert wired.ran == [] and adapter.sent == []
    assert all(result is None for _text, result in wired.dispatch_results)  # the hook never touches media
    assert wired.roster_requests == []  # and makes no room call for it


@pytest.mark.parametrize("kind", ["document", "image"])
@pytest.mark.parametrize("where", ["dm", "group"])
@pytest.mark.parametrize("caption", ["/", " / ", "[x] /"])  # "[x] " has the shape of a sender attribution prefix
async def test_reviewer_a_known_limit_a_bare_slash_caption_is_withheld_by_the_room_blind_veto(
        wired, monkeypatch, tmp_path, kind, where, caption):
    """KNOWN LIMIT (documented, README "Queued commands"): the turn's text is exactly what a busy-queued ``/`` turn
    carries (the bare caption for a natively routed image; a bracketed note then ``/`` for a file, which is also
    the shape of a reply-context prefix), and ``pre_llm_call`` has no media field to tell them apart. Telling them
    apart elsewhere (an ingress allowance) could let a merged busy-queued command through to the model, so the
    fail-closed veto stays: the fixed notice, no model, nothing run, the caption never echoed."""
    wired.rosters[GROUP] = [OWNER, BOT, GUEST]
    runner, adapter, seen = _media_runner(monkeypatch)
    source = _source() if where == "dm" else _source(chat=GROUP, chat_type="group")
    reply = await bounded(runner._handle_message(_media_event(tmp_path, caption, kind, source)))
    assert reply == cd.QUEUED and seen.model == [] and len(seen.vetoed) == 1
    assert wired.ran == [] and adapter.sent == []
    assert all(result is None for _text, result in wired.dispatch_results)



@pytest.mark.parametrize(("queued", "outcome"), [("/newroom Trip", nr.QUEUED), ("!newroom Trip", nr.QUEUED),
                                                 ("/", "MODEL REPLY"), ("/m", "MODEL REPLY")])
async def test_reviewer_a_why_media_cannot_be_exempted_a_queued_command_and_a_later_attachment_merge(
        wired, monkeypatch, tmp_path, queued, outcome):
    """The pinned merge (``merge_pending_message_event``): an attachment arriving while a busy-queued command waits
    is absorbed into it, and the one turn that follows is a PHOTO event with media whose text starts with the
    command. An exemption for attachment turns would therefore hand a queued ``/newroom`` to the model; the veto
    withholds it. (A merged discovery word is "the word plus a caption", i.e. text with arguments, which Utils has
    never treated as its own; it reaches the model as text, nothing is listed or run. Pinned here, not changed.)"""
    from gateway.platforms.base import merge_pending_message_event
    from gateway.platforms.event import MessageType

    runner, adapter, seen = _media_runner(monkeypatch)
    pending = {"k": _event(queued)}
    merge_pending_message_event(pending, "k", _media_event(tmp_path, "holiday", "image", _source()))
    merged = pending["k"]
    assert merged.message_type == MessageType.PHOTO and merged.media_urls
    assert merged.text.startswith(queued.replace("!", "/", 1).strip() or "/")
    reply = await bounded(runner._handle_message_with_agent(merged, _source(), _key(runner), 0))
    assert reply == outcome and wired.ran == []
    assert (seen.model == []) == (outcome != "MODEL REPLY")


# ── release review, reviewer B: an unknown Shared Chat opt-in, or a configured Shared Chat that is not loaded ──────
# Fail-closed exclusion stays: Utils stands aside (no rewrite, no drop, no room request, no Utils reply). What the
# owner then sees is the pinned gateway's stock routing, plus Utils' fixed turn veto; pinned here so it is exact.

_SC_SETTINGS = SHARED_CHAT_CONFIG["plugins"]["entries"]["matrix-shared-chat"]["settings"]
OPT_IN_CASES = {
    # the opt-in cannot be told: Utils is unavailable everywhere, even in the owner's genuine DM
    "unknown-unreadable": (lambda: (_ for _ in ()).throw(OSError("synthetic")), MAIN, "dm"),
    "unknown-policy-not-a-mapping": (lambda: {"plugins": {"entries": {"matrix-shared-chat": {
        "settings": {"policy": ["synthetic"]}}}}}, MAIN, "dm"),
    "unknown-rooms-not-a-mapping": (lambda: {"plugins": {"entries": {"matrix-shared-chat": {
        "settings": {"policy": {"rooms": "synthetic"}}}}}}, MAIN, "dm"),
    # configured but not loaded (disabled): its room is still Shared Chat's, whatever the adapter calls it
    "disabled-group": (lambda: {"plugins": {"enabled": [], "entries": {"matrix-shared-chat": {
        "enabled": False, "settings": _SC_SETTINGS}}}}, SHARED, "group"),
    "disabled-guest-empty-dm": (lambda: {"plugins": {"enabled": [], "entries": {"matrix-shared-chat": {
        "enabled": False, "settings": _SC_SETTINGS}}}}, SHARED, "dm"),
}
SECRET = "Secret Title"
IDLE_ROUTING = {
    "/": "veto",  # a model turn the fixed veto withholds: the generic notice (cd.QUEUED), no inference
    "/m": "unknown",  # the gateway's stock unknown-command reply (it names the typed word only)
    "!": "model", "!m": "model", "hello": "model",  # plain text, as anywhere Utils is not active
    f"/newroom {SECRET}": "silent", f"!newroom {SECRET}": "silent",  # Utils' own handler: silent, no request
    "/commands-matching m": "silent",  # the listing: silent, no request
}


def _opt_in(wired, monkeypatch, tmp_path, case):
    load, room, chat_type = OPT_IN_CASES[case]
    monkeypatch.setattr(nr, "_load_config", load, raising=False)
    wired.rosters[SHARED] = [OWNER, BOT]  # a live roster that would pass the owner+bot check: never asked
    wired.table[nr.COMMAND]["handler"] = nr.NewRoomCommand(lambda: tmp_path / "newroom.db")  # the real handler
    return _source(chat=room, chat_type=chat_type)


def _nothing_of_utils(wired, adapter, tmp_path, reply):
    assert all(result is None for _text, result in wired.dispatch_results)  # no rewrite, no drop
    assert wired.roster_requests == [] and wired.ran == []  # no homeserver request at all, no other handler
    assert not (tmp_path / "newroom.db").exists()  # no /newroom ledger row: nothing claimed or created
    assert adapter.sent == [] and SECRET not in repr(reply)  # nothing of the owner's text is echoed back


@pytest.mark.parametrize("body", list(IDLE_ROUTING))
@pytest.mark.parametrize("case", list(OPT_IN_CASES))
async def test_reviewer_b_idle_routing_with_an_unknown_or_unloaded_shared_chat_opt_in(wired, monkeypatch, tmp_path,
                                                                                      case, body):
    source = _opt_in(wired, monkeypatch, tmp_path, case)
    runner, adapter = _runner()
    seen = _turn(runner)
    reply = await bounded(runner._handle_message(_event(body, source=source)))
    route = IDLE_ROUTING[body]
    if route == "veto":
        assert reply == cd.QUEUED and seen.vetoed == [body] and seen.model == []
    elif route == "unknown":
        assert reply.startswith("Unknown command `/m`") and seen.model == seen.vetoed == []
    elif route == "model":
        assert reply == "MODEL REPLY" and seen.model == [body] and seen.vetoed == []
    else:
        assert reply is None and seen.model == seen.vetoed == []
    _nothing_of_utils(wired, adapter, tmp_path, reply)


@pytest.mark.parametrize("body", list(IDLE_ROUTING))
@pytest.mark.parametrize("case", list(OPT_IN_CASES))
async def test_reviewer_b_busy_routing_is_the_stock_interrupt_and_its_replay_is_vetoed(wired, monkeypatch, tmp_path,
                                                                                       case, body):
    """Gateway-busy lane, default (interrupt) mode: slash words get the stock interrupt, whose message the gateway
    re-queues as the next turn, which the fixed veto withholds (``/newroom`` and discovery forms); text is
    redirected into the running turn as ordinary text. Nothing of Utils runs or is requested."""
    source = _opt_in(wired, monkeypatch, tmp_path, case)
    runner, adapter = _runner()
    seen = _turn(runner)
    agent = _busy_on(runner, adapter, "interrupt", source)
    reply = await bounded(runner._handle_message(_event(body, source=source)))
    text = _event(body).text
    assert reply is None and seen.model == seen.vetoed == []
    if text.startswith("/"):
        assert agent.interrupted == [text] and agent.redirected == agent.steered == []
        replay = nr.queued_command_block(text, "matrix") or cd.queued_discovery_block(text, "matrix")
        assert replay is not None and replay["message"] in {nr.QUEUED, cd.QUEUED}  # the re-queued turn: withheld
    else:
        assert agent.interrupted == [] and len(agent.redirected) == 1 and agent.redirected[0].endswith("\n\n" + text)
    _nothing_of_utils(wired, adapter, tmp_path, reply)
