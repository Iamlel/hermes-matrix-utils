"""Matrix command discovery (``/``, ``/m``, ``!``, ``!m``): lists permitted commands, never runs one, never takes a
model turn. Offline: pinned Hermes objects with synthetic ids; no live host, no Matrix traffic."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace


import pytest

from matrix_utils import command_discovery as cd
from matrix_utils import newroom as nr

OWNER = "@owner:example.invalid"
OTHER = "@guest:example.invalid"
BOT = "@bot:example.invalid"
MAIN = "!main:example.invalid"  # in these tests: the owner's DM with the bot (and an allowed room)
DM = "!dm:example.invalid"  # another owner+bot DM, not allowlisted
SHARED = "!shared:example.invalid"  # a Shared Chat group room, allowlisted


class Roster:
    """A fake homeserver for the read-only DM check: whoami and ``/rooms/{id}/members``. Synthetic ids only."""

    def __init__(self):
        self.rooms = {MAIN: [OWNER, BOT], DM: [OWNER, BOT], "!other:example.invalid": [OWNER, BOT],
                      SHARED: [OWNER, BOT, OTHER]}
        self.requests: list[str] = []
        self.fail = None

    def handler(self, request):
        import httpx
        from urllib.parse import unquote

        path = unquote(request.url.path)
        self.requests.append(path)
        if self.fail is not None:
            return self.fail
        if path == "/_matrix/client/v3/account/whoami":
            return httpx.Response(200, json={"user_id": BOT})
        for room, joined in self.rooms.items():
            if path == f"/_matrix/client/v3/rooms/{room}/members":
                return httpx.Response(200, json={"chunk": [
                    {"type": "m.room.member", "state_key": user, "content": {"membership": "join"}} for user in joined]})
        return httpx.Response(404, json={"errcode": "M_NOT_FOUND"})


@pytest.fixture
def roster(monkeypatch):
    import httpx

    fake = Roster()
    monkeypatch.setattr(cd, "_matrix_rooms", lambda scope: nr.MatrixRooms(scope, httpx.AsyncClient(
        base_url=scope.homeserver, transport=httpx.MockTransport(fake.handler))))
    return fake


def _matrix_platform():
    from gateway.config import Platform

    return Platform.MATRIX


def _source(user=OWNER, chat=MAIN, thread=None, platform=None, chat_type="dm"):
    from gateway.session import SessionSource

    return SessionSource(platform=platform or _matrix_platform(), chat_id=chat, chat_type=chat_type, user_id=user,
                         user_name="Owner", thread_id=thread)


def _event(text, source=None, **over):
    from gateway.platforms.base import MessageEvent, MessageType

    kind = MessageType.COMMAND if text.startswith("/") else MessageType.TEXT
    return MessageEvent(text=text, source=source or _source(), message_type=over.pop("message_type", kind),
                        message_id="$e", **over)


class Gateway:
    """The parts of GatewayRunner the hook and the listing use, around a real GatewayConfig."""

    def __init__(self, *, admins=None, allowed=(), quick=None, running=False, authorized=(OWNER, OTHER)):
        from gateway.config import GatewayConfig, PlatformConfig

        extra = {} if admins is None else {"allow_admin_from": list(admins), "user_allowed_commands": list(allowed)}
        self.config = GatewayConfig(platforms={_matrix_platform(): PlatformConfig(enabled=True, extra=extra)})
        self.quick = quick or {}
        self.running = running
        self.authorized = set(authorized)
        self.update_prompt_pending = False

    def _is_user_authorized_for_source(self, source):
        return source.user_id in self.authorized

    @property
    def _SLASH_CONFIRM_CMD_CHOICES(self):  # the runner's own confirm vocabulary, not a copy
        from gateway.run import GatewayRunner

        return GatewayRunner._SLASH_CONFIRM_CMD_CHOICES

    def _slash_confirm_text_choices(self):
        from gateway.run import GatewayRunner

        return GatewayRunner._slash_confirm_text_choices(self)

    @property
    def _SLASH_CONFIRM_TEXT_INPUT_KEYS(self):
        from gateway.run import GatewayRunner

        return GatewayRunner._SLASH_CONFIRM_TEXT_INPUT_KEYS

    def _peek_session_state(self, key):
        return SimpleNamespace(persistent=SimpleNamespace(update_prompt_pending=self.update_prompt_pending))

    def _hm_quick_commands(self):
        return self.quick

    def _session_key_for_source(self, source):
        return f"agent:main:matrix:{source.chat_id}"

    def _is_session_running(self, key):
        return self.running


@pytest.fixture
def commands(monkeypatch, roster):
    """A plugin table with /newroom and another plugin command, and two skills; nothing may be invoked."""
    import agent.skill_commands as skill_commands
    import hermes_cli.plugins as hermes_plugins

    def never(*args, **kwargs):
        pytest.fail("a listing must never run a command")

    table = {"newroom": {"handler": never, "description": "Create a new private encrypted room", "args_hint": "<name>"},
             "mood": {"handler": never, "description": "Set a mood", "args_hint": ""},
             cd.LISTING: {"handler": never, "description": "List commands", "args_hint": "[letters]"}}
    monkeypatch.setattr(hermes_plugins, "get_plugin_commands", lambda: table)
    skills = {"/meditate": {"description": "Guided breathing"}, "/summarise-day": {"description": "Summary"}}
    monkeypatch.setattr(skill_commands, "get_skill_commands", lambda: skills)
    import agent.secret_scope as secret_scope
    secrets = {"MATRIX_ALLOWED_USERS": OWNER, "MATRIX_ALLOWED_ROOMS": f"{MAIN},{SHARED}", "MATRIX_E2EE_MODE": "required",
               "MATRIX_HOMESERVER": "https://matrix.example.invalid", "MATRIX_ACCESS_TOKEN": "synthetic"}
    monkeypatch.setattr(secret_scope, "get_secret", secrets.get)
    monkeypatch.setattr(cd, "_gateway", None)
    return table


def _hook(event, gateway):
    return asyncio.run(cd.pre_gateway_dispatch(event=event, gateway=gateway, session_store=None))


def _bound(gateway, monkeypatch):
    import weakref

    monkeypatch.setattr(cd, "_gateway", weakref.ref(gateway))
    return gateway


# ── what counts as a discovery request ────────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize(("text", "token"), [("/", ""), ("!", ""), ("/m", "m"), ("!m", "m"), ("  /M  ", "m"),
                                             ("!new_r-1", "new_r-1")])
def test_bare_slash_or_bang_and_a_single_word_are_discovery_requests(text, token):
    assert cd.discovery_token(text) == token


@pytest.mark.parametrize("text", ["/m foo", "! m", "hello", "//", "/m/", "/é", "!m\nmore", "", None, 3,
                                  "x" * 3 + "/m", "/" + "a" * 65])
def test_anything_else_is_ordinary_input(text):
    assert cd.discovery_token(text) is None


@pytest.mark.parametrize("name", ["help", "new", "reset", "commands", "newroom", "mood", "meditate", "summarise_day"])
def test_exact_commands_keep_their_meaning(commands, name):
    assert cd.is_exact_command(name, Gateway())


def test_a_quick_command_keeps_its_meaning_too(commands):
    assert cd.is_exact_command("deploy", Gateway(quick={"deploy": {"type": "exec", "command": "true"}}))


@pytest.mark.parametrize("name", ["m", "ne", "x", "newroo"])
def test_prefixes_and_unknown_words_are_not_exact(commands, name):
    assert not cd.is_exact_command(name, Gateway())


def test_when_the_gateway_cannot_say_the_word_is_left_to_it(commands, monkeypatch):
    import hermes_cli.commands as hermes_commands

    monkeypatch.setattr(hermes_commands, "resolve_command", lambda name: 1 / 0)
    assert cd.is_exact_command("m", Gateway())  # unsure -> the gateway's own handling, unchanged


# ── the pre_gateway_dispatch rewrite ──────────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize(("text", "rewritten"), [("/", "/commands-matching"), ("!", "/commands-matching"),
                                                 ("/m", "/commands-matching m"), ("!m", "/commands-matching m"),
                                                 ("/NE", "/commands-matching ne")])
def test_an_idle_discovery_request_becomes_the_listing_command(commands, text, rewritten):
    assert _hook(_event(text), Gateway()) == {
        "action": "rewrite", "text": rewritten}


@pytest.mark.parametrize("text", ["!", "!m", "/", "/m"])
def test_a_busy_discovery_request_becomes_the_built_in_help(commands, text):
    assert _hook(_event(text), Gateway(running=True)) == {
        "action": "rewrite", "text": "/help"}


@pytest.mark.parametrize("text", ["/help", "!help", "/new", "!newroom", "/newroom Trip", "!mood", "/meditate",
                                  "/m foo", "hello", "!m please", "/commands-matching m"])
def test_exact_commands_and_ordinary_text_are_left_alone(commands, text):
    assert _hook(_event(text), Gateway()) is None


def test_other_platforms_internal_events_and_attachments_are_left_alone(commands):
    from gateway.config import Platform

    assert _hook(_event("/m", source=_source(platform=Platform.TELEGRAM)), Gateway()) is None
    assert _hook(_event("/m", internal=True), Gateway()) is None
    assert _hook(_event("/m", allow_gateway_control=False), Gateway()) is None
    assert _hook(_event("/m", media_urls=["/tmp/x.png"], media_types=["image/png"]), Gateway()) is None


def test_the_hook_never_replies_and_never_drops(commands):
    """In the owner's verified DM the hook may only rewrite: a skip there would silently eat the owner's input, and it
    has no way to reply. (Outside that DM it drops Utils' reserved forms: see the correction-pass tests.)"""
    for text in ["/", "/m", "!", "!m", "/help", "hello", "/m foo"]:
        for running in (False, True):
            result = _hook(_event(text), Gateway(running=running))
            assert result is None or set(result) == {"action", "text"} and result["action"] == "rewrite"


def test_a_failing_hook_leaves_the_message_alone(commands):
    class Broken(Gateway):
        def _is_session_running(self, key):
            raise RuntimeError("boom")

    assert _hook(_event("/m"), Broken()) is None


# ── the listing ───────────────────────────────────────────────────────────────────────────────────────────────

def _list(gateway, args="", source=None, monkeypatch=None):
    _bound(gateway, monkeypatch)
    return asyncio.run(cd.ListingCommand()(args, source=source or _source(), session_id="s", platform="matrix"))


def _names(reply):
    """Every ``!name`` the reply lists (the compact list or the per-line one)."""
    import re

    return set(re.findall(r"`(![a-z0-9_-]+)", reply.split("\nSend `")[0].split("\nType them")[0]))


def test_the_owner_sees_every_permitted_name_and_nothing_runs(commands, monkeypatch):
    from hermes_cli.commands import COMMAND_REGISTRY, _is_gateway_available

    reply = _list(Gateway(), monkeypatch=monkeypatch)
    names = _names(reply)
    builtins = {f"!{cmd.name}" for cmd in COMMAND_REGISTRY if _is_gateway_available(cmd)}
    assert builtins <= names and {"!newroom", "!mood", "!meditate", "!summarise-day"} <= names
    assert f"!{cd.LISTING}" not in names
    assert reply.splitlines()[0].startswith(f"Commands you can use here ({len(names)}): ")
    assert reply.endswith("Type them with `!` (your client may also accept `/`). Nothing here was run.")
    assert len(reply.encode()) < 15000  # the Matrix adapter's message ceiling


def test_a_prefix_shows_what_each_command_does(commands, monkeypatch):
    reply = _list(Gateway(), "ne", monkeypatch=monkeypatch)
    assert "- `!newroom <name>` — Create a new private encrypted room" in reply
    assert "- `!meditate` — Guided breathing (skill)" in _list(Gateway(), "med", monkeypatch=monkeypatch)


def test_a_prefix_lists_only_the_matching_commands(commands, monkeypatch):
    reply = _list(Gateway(), "m", monkeypatch=monkeypatch)
    assert reply.splitlines()[0] == "Commands starting with `!m` that you can use here:"
    names = [line.split("`")[1].split()[0] for line in reply.splitlines() if line.startswith("- `")]
    assert names and all(name.startswith("!m") for name in names)
    assert {"!mood", "!meditate"} <= set(names) and "!newroom" not in names


def test_a_single_match_is_listed_not_run(commands, monkeypatch):
    reply = _list(Gateway(), "mo", monkeypatch=monkeypatch)
    assert "`!mood`" in reply and "Nothing here was run." in reply  # the fixture's handlers fail if called


def test_no_match_says_so(commands, monkeypatch):
    assert _list(Gateway(), "zz", monkeypatch=monkeypatch) == (
        "No command you can use here starts with `!zz`. Send `!` alone for the full list.")


def test_newroom_is_listed_only_for_the_owner_in_an_owner_bot_dm(commands, monkeypatch):
    assert "!newroom" in _list(Gateway(), "new", monkeypatch=monkeypatch)
    assert "!newroom" in _list(Gateway(), "new", source=_source(chat="!other:example.invalid"),
                               monkeypatch=monkeypatch)
    assert "!newroom" in _list(Gateway(), "new", source=_source(thread="$root"), monkeypatch=monkeypatch)
    # anyone else, or a malformed source: no listing at all (DM-only), let alone /newroom
    assert _list(Gateway(), "new", source=_source(user=OTHER), monkeypatch=monkeypatch) is None
    assert _list(Gateway(), "new", source=_source(chat="#alias:example.invalid"), monkeypatch=monkeypatch) is None
    assert _list(Gateway(), "new", source=_source(thread="not-an-event"), monkeypatch=monkeypatch) is None


ADMIN = "@admin:example.invalid"  # gating where the owner is not an admin: the gateway's policy still filters


def test_a_gated_non_admin_owner_sees_only_what_the_gateway_lets_them_run(commands, monkeypatch):
    reply = _list(Gateway(admins=[ADMIN], allowed=["mood", "status", cd.LISTING]), monkeypatch=monkeypatch)
    assert _names(reply) == {"!help", "!whoami", "!mood", "!status"}  # the floor, plus what the admin allowed; no skills


def test_a_gated_non_admin_owner_does_not_see_plugin_commands_they_may_not_run(commands, monkeypatch):
    reply = _list(Gateway(admins=[ADMIN], allowed=["status", cd.LISTING]), monkeypatch=monkeypatch)
    assert _names(reply) == {"!help", "!whoami", "!status"} and "!mood" not in reply


def test_an_owner_not_allowed_the_listing_is_pointed_to_help_whatever_the_spelling(commands, monkeypatch):
    reply = _list(Gateway(admins=[ADMIN], allowed=["mood"]), monkeypatch=monkeypatch)
    assert reply == cd.NOT_PERMITTED.format(sign="!")


def test_a_gated_non_owner_gets_no_utils_listing_at_all(commands, monkeypatch):
    for allowed in (["mood", "status", cd.LISTING], ["mood"]):
        assert _list(Gateway(admins=[OWNER], allowed=allowed), source=_source(user=OTHER), monkeypatch=monkeypatch) is None


def test_an_admin_under_gating_sees_everything(commands, monkeypatch):
    reply = _list(Gateway(admins=[OWNER]), monkeypatch=monkeypatch)
    assert {"!new", "!approvals", "!meditate", "!newroom"} <= _names(reply)


def test_without_the_gateway_nothing_is_listed(commands):
    assert asyncio.run(cd.ListingCommand()("", source=_source())) == cd.UNAVAILABLE  # no policy, no list


@pytest.mark.parametrize("args", ["m n", "m!", "é", "a" * 65])
def test_bad_letters_get_usage(commands, monkeypatch, args):
    assert _list(Gateway(), args, monkeypatch=monkeypatch) == cd.USAGE


def test_a_failing_listing_is_a_reply(commands, monkeypatch):
    def broken(gateway, source):
        raise RuntimeError("synthetic")
    monkeypatch.setattr(cd, "permitted_commands", broken)
    assert _list(Gateway(), monkeypatch=monkeypatch) == cd.UNAVAILABLE


def test_a_long_list_is_capped_with_a_hint(commands, monkeypatch):
    import agent.skill_commands as skill_commands

    many = {f"/skill{n:03d}": {"description": "x"} for n in range(cd.MAX_ENTRIES + 20)}
    monkeypatch.setattr(skill_commands, "get_skill_commands", lambda: many)
    reply = _list(Gateway(), "skill", monkeypatch=monkeypatch)
    assert sum(line.startswith("- `") for line in reply.splitlines()) == cd.MAX_ENTRIES
    assert "…and 20 more; add letters to narrow it." in reply
    assert len(reply.encode()) < 15000  # the Matrix adapter's message ceiling


def test_descriptions_are_one_safe_short_line(commands, monkeypatch):
    commands["mood"]["description"] = "line one\nline `two` " + "x" * 200
    line = next(line for line in _list(Gateway(), "mo", monkeypatch=monkeypatch).splitlines() if "!mood" in line)
    assert "\n" not in line and "`two`" not in line and line.endswith("…")


# ── the busy-queued turn veto ─────────────────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("text", ["/", "/m", "/commands-matching m", "!commands-matching m", '[Replying to: "earlier"]\n\n/m',
                                  "[Owner] /", "[The user sent a document: 'a.pdf']\n\n/m"])
def test_a_queued_discovery_turn_is_vetoed(commands, text):
    assert cd.queued_discovery_block(text, "matrix") == {"action": "block", "message": cd.QUEUED}


@pytest.mark.parametrize(("text", "platform"), [("/help", "matrix"), ("/newroom Trip", "matrix"), ("hello", "matrix"),
                                                ("/m foo", "matrix"), ("/m", "telegram"), (["/m"], "matrix")])
def test_other_turns_are_not_vetoed_here(commands, text, platform):
    assert cd.queued_discovery_block(text, platform) is None


# ── review regressions ────────────────────────────────────────────────────────────────────────────────────────

def test_a_pending_reply_prompt_leaves_bang_answers_alone(commands, monkeypatch):
    from tools import clarify_gateway, slash_confirm

    gateway = Gateway()
    gateway.update_prompt_pending = True
    assert _hook(_event("!y"), gateway) is None
    gateway.update_prompt_pending = False
    monkeypatch.setattr(slash_confirm, "get_pending", lambda key: {"command": "reload-mcp"})
    assert _hook(_event("!always"), gateway) is None
    monkeypatch.setattr(slash_confirm, "get_pending", lambda key: None)
    monkeypatch.setattr(clarify_gateway, "get_pending_for_session", lambda key, **kw: object())
    assert _hook(_event("!2"), gateway) is None
    monkeypatch.setattr(clarify_gateway, "get_pending_for_session", lambda key, **kw: None)
    assert _hook(_event("!always"), gateway) == {"action": "rewrite", "text": "/commands-matching always"}


def test_an_unauthorized_sender_is_left_for_the_gateway_to_drop(commands):
    assert _hook(_event("/m", source=_source(user="@stranger:example.invalid")), Gateway()) is None


def test_a_bundle_is_exact_and_listed(commands, monkeypatch):
    import agent.skill_bundles as skill_bundles

    bundles = {"/research": {"description": "Research set"}}
    monkeypatch.setattr(skill_bundles, "get_skill_bundles", lambda: bundles)
    assert cd.is_exact_command("research", Gateway())
    assert _hook(_event("/research"), Gateway()) is None
    assert "- `!research` — Research set (skill bundle)" in _list(Gateway(), "res", monkeypatch=monkeypatch)


def test_platform_disabled_skills_are_not_listed(commands, monkeypatch):
    import agent.skill_utils as skill_utils

    monkeypatch.setattr(skill_utils, "get_disabled_skill_names", lambda platform=None: {"meditate"})
    assert "!meditate" not in _list(Gateway(), "med", monkeypatch=monkeypatch)


def test_newroom_also_needs_the_gateway_policy(commands, monkeypatch):
    reply = _list(Gateway(admins=["@someone-else:example.invalid"], allowed=[cd.LISTING]), "new",
                  monkeypatch=monkeypatch)
    assert "!newroom" not in reply  # the owner is in scope, but the gated policy would refuse it


def test_the_veto_leaves_ordinary_text_alone_and_still_sees_through_gateway_prefixes(commands):
    for text in ["Done [x]\n\n!wow", "see ] /m", "note: \"a\"]\n\n/m"]:
        assert cd.queued_discovery_block(text, "matrix") is None, text
    for text in ["[Owner] /m", '[Replying to: "x"]\n\n/m', "[The user sent a document: 'a.pdf']\n\n/"]:
        assert cd.queued_discovery_block(text, "matrix") is not None, text


def test_the_veto_fails_closed_and_knows_the_underscore_spelling(commands, monkeypatch):
    import hermes_cli.commands as hermes_commands

    assert cd.queued_discovery_block("/commands_matching m", "matrix") is not None
    monkeypatch.setattr(hermes_commands, "resolve_command", lambda name: 1 / 0)
    assert cd.queued_discovery_block("/m", "matrix") is not None  # unsure -> withheld, never a model turn
    assert cd.is_exact_command("m", Gateway())  # while the rewrite, unsure, leaves it to the gateway


def test_the_hook_scans_skills_off_the_event_loop(commands, monkeypatch):
    import threading

    seen = []
    real = cd.is_exact_command
    monkeypatch.setattr(cd, "is_exact_command", lambda *a, **k: (seen.append(threading.current_thread()), real(*a, **k))[1])
    _hook(_event("/m"), Gateway())
    assert seen and all(thread is not threading.main_thread() for thread in seen)


# ── fresh review: a pending prompt defers only what it would take; Matrix-only listing; captions ─────────────

def _clarify(monkeypatch, choices=None, multi=False):
    from tools import clarify_gateway

    entry = SimpleNamespace(choices=choices, multi_select=multi, awaiting_text=False, clarify_id="c1")
    monkeypatch.setattr(clarify_gateway, "get_pending_for_session", lambda key, **kw: entry)


@pytest.mark.parametrize(("text", "rewritten"), [("!m", "/commands-matching m"), ("!", "/commands-matching"),
                                                 ("/", "/commands-matching"), ("!always", None), ("!ok", None),
                                                 ("!cancel", None)])
def test_a_pending_slash_confirm_takes_only_its_own_words(commands, monkeypatch, text, rewritten):
    from tools import slash_confirm

    monkeypatch.setattr(slash_confirm, "get_pending", lambda key: {"confirm_id": "x"})
    result = _hook(_event(text), Gateway())
    assert result == (None if rewritten is None else {"action": "rewrite", "text": rewritten})


@pytest.mark.parametrize(("text", "taken"), [("!m", False), ("!", False), ("/", False), ("2", None),
                                             ("staging", None), ("!9", False)])
def test_a_pending_choice_clarify_takes_answers_not_discovery_requests(commands, monkeypatch, text, taken):
    _clarify(monkeypatch, choices=["prod", "staging"])
    result = _hook(_event(text), Gateway())
    if taken is None:
        assert result is None  # not a discovery request at all
    else:
        assert result is not None and result["text"].startswith("/commands-matching")


def test_a_pending_open_clarify_takes_any_text_but_never_a_slash(commands, monkeypatch):
    _clarify(monkeypatch, choices=None)
    assert _hook(_event("!m"), Gateway()) is None  # the open prompt's answer
    assert _hook(_event("/"), Gateway()) == {"action": "rewrite", "text": "/commands-matching"}  # clarify ignores /


def test_a_blocking_approval_means_the_confirm_prompt_takes_nothing(commands, monkeypatch):
    from tools import approval, slash_confirm

    monkeypatch.setattr(slash_confirm, "get_pending", lambda key: {"confirm_id": "x"})
    monkeypatch.setattr(approval, "has_blocking_approval", lambda key: True)
    assert _hook(_event("!always"), Gateway()) == {"action": "rewrite", "text": "/commands-matching always"}


def test_the_listing_is_matrix_only(commands, monkeypatch):
    from gateway.config import Platform

    for platform in (Platform.TELEGRAM, Platform.LOCAL):
        reply = _list(Gateway(), "", source=_source(platform=platform), monkeypatch=monkeypatch)
        assert reply == cd.NOT_HERE, platform


def test_a_disabled_skill_is_hidden_by_its_declared_name_too(commands, monkeypatch):
    import agent.skill_commands as skill_commands
    import agent.skill_utils as skill_utils

    monkeypatch.setattr(skill_commands, "get_skill_commands",
                        lambda: {"/foo-bar": {"name": "Foo Bar", "description": "x"}, "/meditate": {"name": "meditate"}})
    monkeypatch.setattr(skill_utils, "get_disabled_skill_names", lambda platform=None: {"Foo Bar"})
    names = _names(_list(Gateway(), "", monkeypatch=monkeypatch))
    assert "!foo-bar" not in names and "!meditate" in names


@pytest.mark.parametrize("text", ["!m", "[The user sent an image~ a cat]\n[If you need a closer look ~]\n\n!m",
                                  '[Replying to: "x"]\n\n!m', "[Owner] !"])
def test_a_bang_in_a_turn_is_a_caption_or_a_sentence_not_a_request(commands, text):
    assert cd.queued_discovery_block(text, "matrix") is None


def test_outside_matrix_the_listing_says_so_even_before_any_gateway_is_known(commands):
    """The CLI never runs pre_gateway_dispatch, so no gateway is bound there: still the Matrix-only reply."""
    from gateway.config import Platform

    assert cd._gateway is None
    assert asyncio.run(cd.ListingCommand()("m", source=_source(platform=Platform.LOCAL))) == cd.NOT_HERE


# ── DM-only: discovery exists only in the owner's verified DM with this bot ──────────────────────────────────

@pytest.mark.parametrize("text", ["!", "!m", "/", "/m"])
def test_the_owner_in_a_verified_dm_that_is_not_allowlisted_gets_the_rewrite(commands, roster, text):
    result = _hook(_event(text, source=_source(chat=DM)), Gateway())
    assert result is not None and result["text"].startswith("/commands-matching")
    assert f"/_matrix/client/v3/rooms/{DM}/members" in roster.requests


SKIP = {"action": "skip", "reason": "matrix-utils: not the owner's verified DM"}


@pytest.mark.parametrize("text", ["!", "!m", "/", "/m", "!n"])
@pytest.mark.parametrize("chat_type", ["group", "channel", "thread"])
def test_in_a_group_the_hook_never_rewrites_and_makes_zero_room_calls(commands, roster, text, chat_type):
    """(Superseded: "a no-op" there.) Outside the owner's verified DM nothing is ever rewritten and, for a room the
    adapter calls a group, no homeserver request is made. ``!`` words stay chat text; a ``/`` form (Utils' reserved
    slash syntax) is dropped silently, so it can neither reach a model turn nor its visible veto."""
    for chat in (SHARED, MAIN):  # no Shared Chat policy here: both are ordinary groups
        result = _hook(_event(text, source=_source(chat=chat, chat_type=chat_type)), Gateway())
        assert result == (SKIP if text.startswith("/") else None)
    assert roster.requests == []


SHARED_CHAT_CONFIG = {"plugins": {"entries": {"matrix-shared-chat": {"settings": {"policy": {
    "owner": OWNER, "rooms": {SHARED: {"guests": []}}}}}}}}


@pytest.mark.parametrize("text", ["!", "!m", "/", "/m", "!n", "/newroom Trip", "/commands-matching", "/freebusy"])
@pytest.mark.parametrize("chat_type", ["dm", "group"])
@pytest.mark.parametrize("running", [False, True])
def test_f3_in_a_shared_chat_room_utils_stands_aside_with_zero_calls_even_once_its_guests_left(
        commands, roster, monkeypatch, text, chat_type, running):
    monkeypatch.setattr(nr, "_load_config", lambda: SHARED_CHAT_CONFIG, raising=False)
    roster.rooms[SHARED] = [OWNER, BOT]  # guest-empty: the live roster alone would say "owner+bot DM"
    assert _hook(_event(text, source=_source(chat=SHARED, chat_type=chat_type)), Gateway(running=running)) is None
    assert roster.requests == []


def test_f3_the_listing_and_its_newroom_entry_are_never_offered_in_a_guest_empty_shared_chat_room(
        commands, roster, monkeypatch):
    monkeypatch.setattr(nr, "_load_config", lambda: SHARED_CHAT_CONFIG, raising=False)
    roster.rooms[SHARED] = [OWNER, BOT]
    assert asyncio.run(cd.owner_dm_verified(_source(chat=SHARED))) is False
    assert _list(Gateway(), "", source=_source(chat=SHARED), monkeypatch=monkeypatch) is None
    assert not cd._newroom_allowed(_source(chat=SHARED))
    assert roster.requests == []
    assert asyncio.run(cd.owner_dm_verified(_source(chat=DM))) is True  # another DM is unaffected


def test_f3_while_the_shared_chat_opt_in_is_unknown_utils_stands_aside_everywhere(commands, roster, monkeypatch):
    """Utils cannot tell a Shared Chat room then, so it neither acts nor drops anything (Shared Chat, or the
    gateway, decides); its own turn veto stays the fail-closed backstop."""
    monkeypatch.setattr(nr, "_load_config", lambda: {"plugins": {"entries": {"matrix-shared-chat": {
        "settings": {"policy": "broken"}}}}}, raising=False)
    for chat, chat_type in ((DM, "dm"), (MAIN, "group")):
        for text in ("!", "/", "/m"):
            assert _hook(_event(text, source=_source(chat=chat, chat_type=chat_type)), Gateway()) is None
    assert asyncio.run(cd.owner_dm_verified(_source(chat=DM))) is False
    assert roster.requests == []


@pytest.mark.parametrize("membership", ["joined", "JOIN", "foo", ""])
def test_f4_an_unknown_membership_value_on_the_roster_is_not_a_dm(commands, roster, monkeypatch, membership):
    import httpx

    def handler(request):
        from urllib.parse import unquote

        if unquote(request.url.path) == f"/_matrix/client/v3/rooms/{DM}/members":
            return httpx.Response(200, json={"chunk": [
                {"type": "m.room.member", "state_key": OWNER, "content": {"membership": "join"}},
                {"type": "m.room.member", "state_key": BOT, "content": {"membership": "join"}},
                {"type": "m.room.member", "state_key": OTHER, "content": {"membership": membership}}]})
        return Roster.handler(roster, request)

    monkeypatch.setattr(cd, "_matrix_rooms", lambda scope: nr.MatrixRooms(scope, httpx.AsyncClient(
        base_url=scope.homeserver, transport=httpx.MockTransport(handler))))
    assert asyncio.run(cd.owner_dm_verified(_source(chat=DM))) is False
    assert _hook(_event("!m", source=_source(chat=DM)), Gateway()) == SKIP  # refused, and dropped, not rewritten


@pytest.mark.parametrize("text", ["/", "/m", "/newroom Trip", "/commands-matching"])
def test_a_non_owner_authorized_sender_s_reserved_slash_forms_are_dropped_too(commands, roster, text):
    """The turn veto is sender-agnostic, so the ingress drop is too: whoever is authorized, a reserved ``/`` form
    outside the owner's DM never becomes a turn (an unauthorized sender is still left to the gateway's auth)."""
    assert _hook(_event(text, source=_source(user=OTHER, chat=MAIN, chat_type="group")), Gateway()) == SKIP
    assert _hook(_event(text, source=_source(user="@stranger:example.invalid", chat=MAIN, chat_type="group")),
                 Gateway()) is None
    assert roster.requests == []


@pytest.mark.parametrize("text", ["/m foo", "/help", "/mood", "!help", "!mood", "hello", "!m", "!"])
@pytest.mark.parametrize("running", [False, True])
def test_ordinary_group_traffic_and_valid_commands_are_left_alone(commands, roster, text, running):
    assert _hook(_event(text, source=_source(chat=MAIN, chat_type="group")), Gateway(running=running)) is None
    assert roster.requests == []


@pytest.mark.parametrize("joined", [[OWNER, BOT, OTHER], [OWNER, BOT, "@peer-bot:example.invalid"], [BOT], [OWNER]])
def test_a_stale_dm_classification_is_caught_by_the_live_roster(commands, roster, joined):
    """(Superseded: "left alone".) Refuted by the live roster, the owner's discovery request is dropped silently:
    in a room the adapter calls a DM it is Utils' request, so it must not become a model turn there."""
    roster.rooms[DM] = joined
    for text in ("!m", "!", "/", "/m"):
        assert _hook(_event(text, source=_source(chat=DM)), Gateway()) == SKIP
    assert asyncio.run(cd.ListingCommand()("m", source=_source(chat=DM))) is None


def test_a_roster_lookup_failure_is_a_no_op(commands, roster, monkeypatch):
    import httpx

    roster.fail = httpx.Response(500)
    assert _hook(_event("!m", source=_source(chat=DM)), Gateway()) == SKIP  # (superseded: None) unknown: dropped
    assert _list(Gateway(), "m", source=_source(chat=DM), monkeypatch=monkeypatch) is None


@pytest.mark.parametrize("source", [
    dict(user=OTHER), dict(user=BOT), dict(chat_type="group"),
])
def test_anyone_but_the_owner_or_outside_a_dm_gets_no_rewrite_and_no_listing(commands, roster, monkeypatch, source):
    gateway = Gateway()
    assert _hook(_event("!", source=_source(**source)), gateway) is None
    assert _list(gateway, "", source=_source(**source), monkeypatch=monkeypatch) is None  # typed by name: silent
    assert roster.requests == []


def test_a_relay_delivered_source_is_not_native_and_gets_nothing(commands, roster, monkeypatch):
    source = _source()
    source.delivered_via_upstream_relay = True
    assert _hook(_event("!", source=source), Gateway()) is None
    assert _list(Gateway(), "", source=source, monkeypatch=monkeypatch) is None
    assert roster.requests == []


def test_a_typed_listing_in_a_shared_group_room_says_nothing(commands, roster, monkeypatch):
    assert _list(Gateway(), "", source=_source(chat=SHARED, chat_type="group"), monkeypatch=monkeypatch) is None
    # and even if the adapter's cached classification still said "dm", the live roster has a guest
    assert _list(Gateway(), "", source=_source(chat=SHARED), monkeypatch=monkeypatch) is None


def test_newroom_is_listed_in_any_verified_owner_dm_with_a_multi_room_allowlist(commands, roster, monkeypatch):
    for chat in (MAIN, DM):
        assert "!newroom" in _names(_list(Gateway(), "", source=_source(chat=chat), monkeypatch=monkeypatch))
    assert not cd._newroom_allowed(_source(chat=SHARED, chat_type="group"))


def test_in_a_group_the_hook_does_no_work_and_never_consults_the_gateway(commands, roster):
    """Outside the owner's DM Utils stays out entirely: no session key, no prompt state, no skill scan."""
    consulted = []

    class Watching(Gateway):
        def __getattribute__(self, name):
            if name.startswith("_") and not name.startswith("__"):
                consulted.append(name)
            return object.__getattribute__(self, name)

    for chat_type, user in (("group", OWNER), ("dm", OTHER)):
        assert _hook(_event("!m", source=_source(chat=SHARED, chat_type=chat_type, user=user)), Watching()) is None
    assert consulted == [] and roster.requests == []


@pytest.mark.parametrize("chat", [DM, "!stale:example.invalid"])
@pytest.mark.parametrize("text", ["/newroom Trip", "/newroom", "/commands-matching m"])
def test_idle_utils_own_commands_in_an_owner_dm_are_left_to_their_handler_with_no_hook_request(
        commands, roster, chat, text):
    """Idle, the gateway dispatches Utils' own command to Utils' handler, which verifies the DM itself (silent when
    it is not one): the hook neither drops it nor spends a roster request on it."""
    roster.rooms["!stale:example.invalid"] = [OWNER, BOT, OTHER]
    assert _hook(_event(text, source=_source(chat=chat)), Gateway()) is None
    assert roster.requests == []
