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
MAIN = "!main:example.invalid"


def _matrix_platform():
    from gateway.config import Platform

    return Platform.MATRIX


def _source(user=OWNER, chat=MAIN, thread=None, platform=None):
    from gateway.session import SessionSource

    return SessionSource(platform=platform or _matrix_platform(), chat_id=chat, chat_type="dm", user_id=user,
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
def commands(monkeypatch):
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
    secrets = {"MATRIX_ALLOWED_USERS": OWNER, "MATRIX_ALLOWED_ROOMS": MAIN, "MATRIX_E2EE_MODE": "required",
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
    """Before auth the hook may only rewrite: a skip would silently eat input, and it has no way to reply."""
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
    return cd.ListingCommand()(args, source=source or _source(), session_id="s", platform="matrix")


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


def test_newroom_is_listed_only_for_the_owner_in_the_main_room(commands, monkeypatch):
    assert "!newroom" in _list(Gateway(), "new", monkeypatch=monkeypatch)
    assert "!newroom" not in _list(Gateway(), "new", source=_source(chat="!other:example.invalid"),
                                   monkeypatch=monkeypatch)
    assert "!newroom" not in _list(Gateway(), "new", source=_source(user=OTHER), monkeypatch=monkeypatch)
    assert "!newroom" not in _list(Gateway(), "new", source=_source(thread="$root"), monkeypatch=monkeypatch)


def test_a_gated_non_admin_sees_only_what_the_gateway_lets_them_run(commands, monkeypatch):
    reply = _list(Gateway(admins=[OWNER], allowed=["mood", "status", cd.LISTING]), source=_source(user=OTHER),
                  monkeypatch=monkeypatch)
    assert _names(reply) == {"!help", "!whoami", "!mood", "!status"}  # the floor, plus what the admin allowed; no skills


def test_a_gated_non_admin_does_not_see_plugin_commands_they_may_not_run(commands, monkeypatch):
    reply = _list(Gateway(admins=[OWNER], allowed=["status", cd.LISTING]), source=_source(user=OTHER),
                  monkeypatch=monkeypatch)
    assert _names(reply) == {"!help", "!whoami", "!status"} and "!mood" not in reply


def test_a_sender_not_allowed_the_listing_is_pointed_to_help_whatever_the_spelling(commands, monkeypatch):
    reply = _list(Gateway(admins=[OWNER], allowed=["mood"]), source=_source(user=OTHER), monkeypatch=monkeypatch)
    assert reply == cd.NOT_PERMITTED.format(sign="!")


def test_an_admin_under_gating_sees_everything(commands, monkeypatch):
    reply = _list(Gateway(admins=[OWNER]), monkeypatch=monkeypatch)
    assert {"!new", "!approvals", "!meditate", "!newroom"} <= _names(reply)


def test_without_the_gateway_nothing_is_listed(commands):
    assert cd.ListingCommand()("", source=_source()) == cd.UNAVAILABLE  # fail closed: no policy, no list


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
    assert cd.ListingCommand()("m", source=_source(platform=Platform.LOCAL)) == cd.NOT_HERE
