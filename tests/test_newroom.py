"""``/newroom <name>`` and ``!newroom``: scope, creation shape, idempotence and discovery, offline.

A fake homeserver behind ``httpx.MockTransport`` plays a Matrix homeserver. Synthetic ids only; no live host, no real
invite, no production credential.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import time
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import unquote

import httpx
import pytest

from matrix_utils import newroom as nr
from matrix_utils.newroom import ROOM_ENCRYPTION

HOMESERVER = "https://matrix.example.invalid"

OWNER = "@owner:example.invalid"
BOT = "@bot:example.invalid"
MAIN = "!main:example.invalid"
EVENT = "$native-event-1"
SECRETS = {"MATRIX_ALLOWED_USERS": OWNER, "MATRIX_ALLOWED_ROOMS": MAIN, "MATRIX_E2EE_MODE": "required",
           "MATRIX_HOMESERVER": HOMESERVER, "MATRIX_ACCESS_TOKEN": "synthetic-bot-token"}


class Homeserver:
    """Enough Client-Server API for the command: whoami, the main room's state and members, joined rooms, room
    create events, and createRoom. ``create_fail`` scripts a failure mode for the next createRoom."""

    def __init__(self, *, main_private=True, colonless=False):
        self.colonless = colonless
        self.hold: asyncio.Event | None = None  # when set, createRoom waits for it (overlapping dispatch)
        self.created: list[dict] = []
        self.rooms: dict[str, dict] = {MAIN: {"create": {}, "encryption": {"algorithm": ROOM_ENCRYPTION},
                                              "join_rule": "invite" if main_private else "public",
                                              "joined": [OWNER, BOT]}}
        self.create_fail: str | None = None
        self.overrides: dict = {}  # path -> request -> response: one-off scripted answers
        self.events: dict[str, dict] = {}  # event id -> event, when not the default (a fresh message from the owner)
        self.after_create = None  # "refuse": the server creates the room, then refuses (an invite check failed)
        self.requests: list[tuple[str, str]] = []

    async def handler(self, request: httpx.Request) -> httpx.Response:
        path = unquote(request.url.path)
        self.requests.append((request.method, path))
        assert request.headers["Authorization"] == "Bearer synthetic-bot-token"
        if path in self.overrides:
            return self.overrides[path](request)
        if path == "/_matrix/client/v3/account/whoami":
            return httpx.Response(200, json={"user_id": BOT})
        if path == "/_matrix/client/v3/joined_rooms":
            return httpx.Response(200, json={"joined_rooms": list(self.rooms)})
        if path == "/_matrix/client/v3/createRoom":
            body = json.loads(request.content)
            if self.hold is not None:
                await self.hold.wait()
            n = len(self.created) + 1
            room_id = f"!{'A' * 42}{n}" if self.colonless else f"!new{n}:example.invalid"  # v12: no server part
            fail, self.create_fail = self.create_fail, None
            if fail == "5xx-before-acting":
                return httpx.Response(503)
            if fail == "refused":
                return httpx.Response(403, json={"errcode": "M_FORBIDDEN"})
            self.created.append(body)  # the server acted, whatever the client then sees
            refuse_after = self.after_create == "refuse"
            self.rooms[room_id] = {"create": body["creation_content"], "encryption": {"algorithm": ROOM_ENCRYPTION},
                                   "joined": [BOT], "invited": [] if refuse_after else list(body["invite"])}
            if refuse_after:  # Synapse persists the room before its invite checks, then answers 403
                return httpx.Response(403, json={"errcode": "M_INVITE_BLOCKED"})
            if fail == "timeout":
                raise httpx.ReadTimeout("synthetic")
            if fail == "5xx":
                return httpx.Response(502)
            return httpx.Response(200, json={"room_id": room_id})
        for room_id, room in self.rooms.items():
            base = f"/_matrix/client/v3/rooms/{room_id}"
            if path.startswith(f"{base}/event/"):
                event_id = path.removeprefix(f"{base}/event/")
                event = self.events.get(event_id, {"type": "m.room.encrypted", "sender": OWNER, "room_id": room_id,
                                                   "origin_server_ts": int(nr.time.time() * 1000)})
                return httpx.Response(200, json=event) if event else httpx.Response(404)
            if path.startswith(f"{base}/state/m.room.member/"):
                user = path.removeprefix(f"{base}/state/m.room.member/")
                membership = ("join" if user in room["joined"] else "invite" if user in room.get("invited", [])
                              else None)
                return httpx.Response(200, json={"membership": membership}) if membership else httpx.Response(404)
            if path == f"{base}/state/m.room.encryption/":
                return httpx.Response(200, json=room["encryption"]) if "encryption" in room else httpx.Response(404)
            if path == f"{base}/state/m.room.join_rules/":
                return httpx.Response(200, json={"join_rule": room.get("join_rule", "invite")})
            if path == f"{base}/joined_members":
                return httpx.Response(200, json={"joined": {user: {} for user in room["joined"]}})
            if path == f"{base}/members":  # the live roster: every member's current m.room.member state
                roster = {user: "join" for user in room["joined"]} | {user: "invite" for user in room.get("invited", [])}
                roster |= room.get("roster", {})  # scripted extra states (knock, leave, ban)
                return httpx.Response(200, json={"chunk": [
                    {"type": "m.room.member", "room_id": room_id, "state_key": user, "sender": user,
                     "event_id": f"$member-{n}", "content": {"membership": membership}}
                    for n, (user, membership) in enumerate(roster.items())]})
            if path == f"{base}/state/m.room.create/":
                return httpx.Response(200, json=room["create"])
        return httpx.Response(404, json={"errcode": "M_NOT_FOUND"})


def _command(hs, tmp_path, secrets=SECRETS):
    def rooms(scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver,
                                                       transport=httpx.MockTransport(hs.handler)))
    return nr.NewRoomCommand(lambda: tmp_path / "newroom.db", get_secret=secrets.get, rooms=rooms)


def _rows(path):
    db_path = path / "newroom.db"
    if not db_path.exists():
        return []
    with closing(sqlite3.connect(db_path)) as db, db:
        return db.execute("SELECT * FROM newroom").fetchall()


def _stale_sending(tmp_path, key):
    """The ledger as a run left it that died after it started sending."""
    ledger = nr.Ledger(tmp_path / "newroom.db")
    stale = time.time() - nr.CLAIM_LEASE_S - 1
    state, token = ledger.claim(key, now=stale)
    assert state == "claimed" and ledger.sending(key, token, now=stale)


def _stamped(key):
    return {"create": {"m.federate": False, nr.REQUEST_KEY: key}, "encryption": {"algorithm": ROOM_ENCRYPTION},
            "joined": [BOT], "invited": [OWNER]}


def _source(**over):
    base = dict(platform=SimpleNamespace(value="matrix"), user_id=OWNER, chat_id=MAIN, message_id=EVENT,
                is_bot=False, thread_id=None, chat_type="dm")  # the adapter's classification of a <=2 member room
    base.update(over)
    return SimpleNamespace(**base)


def _run(command, args="Work notes", **source):
    return asyncio.run(command(args, source=_source(**source), session_id="s", platform="matrix"))


def test_the_owner_creates_one_private_encrypted_room_and_gets_its_link(tmp_path):
    hs = Homeserver()
    reply = _run(_command(hs, tmp_path))
    assert reply == "Room ready: https://matrix.to/#/!new1%3Aexample.invalid?via=example.invalid"
    body = hs.created[0]
    key = nr.request_key(EVENT)
    assert body == nr.creation_request("Work notes", OWNER, key)
    assert body["invite"] == [OWNER] and body["preset"] == "private_chat" and body["visibility"] == "private"
    assert body["creation_content"] == {"m.federate": False, nr.REQUEST_KEY: key}
    assert {e["type"]: e["content"] for e in body["initial_state"]} == {
        "m.room.encryption": {"algorithm": ROOM_ENCRYPTION},
        "m.room.history_visibility": {"history_visibility": "joined"},
        "m.room.guest_access": {"guest_access": "forbidden"}}
    assert body["power_level_content_override"] == {
        "invite": 50,
        "events": {"org.matrix.msc3401.call.member": 0},
    }
    assert EVENT not in json.dumps(body)  # only a hash of the event id is stamped


def test_newroom_allows_call_member_state_events_at_level_zero():
    body = nr.creation_request("Voice room", OWNER, nr.request_key(EVENT))
    override = body["power_level_content_override"]
    assert override["invite"] == 50
    assert override["events"] == {"org.matrix.msc3401.call.member": 0}
    assert "users" not in override and "state_default" not in override


@pytest.mark.parametrize("source", [
    {"user_id": "@someone:example.invalid"}, {"user_id": BOT}, {"user_id": None}, {"is_bot": True},
    {"platform": SimpleNamespace(value="telegram")}, {"platform": SimpleNamespace(value="cli")},
    {"message_id": None}, {"message_id": "not-an-event"}, {"chat_id": None}, {"chat_id": "#alias:example.invalid"},
    {"chat_id": "!has space"}, {"thread_id": "not-an-event"}, {"thread_id": 7}, {"chat_type": "group"},
])
def test_anyone_else_or_a_malformed_source_is_a_silent_no_op_with_zero_calls_and_no_ledger(tmp_path, source):
    hs = Homeserver()
    assert _run(_command(hs, tmp_path), **source) is None  # DM-only: nothing is said outside a verified DM
    assert hs.requests == [] and hs.created == [] and not (tmp_path / "newroom.db").exists()


OTHER = "!other:example.invalid"


@pytest.mark.parametrize("room", [
    {"joined": [OWNER, BOT]},  # a /newroom-made pair (the adapter treats it as a DM)
    {"joined": [OWNER, BOT], "join_rule": "public"},  # a public owner+bot pair is still exactly their DM
    {"joined": [OWNER, BOT]} | {"no_encryption": True},  # an unencrypted owner+bot DM
])
def test_the_owner_creates_the_same_private_room_from_any_owner_bot_dm(tmp_path, room):
    hs = Homeserver()
    room = dict(room)
    shape = {"create": {}, "joined": room["joined"], "join_rule": room.get("join_rule", "invite")}
    if not room.get("no_encryption"):
        shape["encryption"] = {"algorithm": ROOM_ENCRYPTION}
    hs.rooms[OTHER] = shape
    reply = _run(_command(hs, tmp_path), chat_id=OTHER)
    assert reply == "Room ready: https://matrix.to/#/!new1%3Aexample.invalid?via=example.invalid"
    assert hs.created == [nr.creation_request("Work notes", OWNER, nr.request_key(EVENT))]  # same private shape
    assert ("GET", f"/_matrix/client/v3/rooms/{OTHER}/event/{EVENT}") in hs.requests  # verified where it was sent
    assert not any(path.startswith(f"/_matrix/client/v3/rooms/{MAIN}/") for _, path in hs.requests)


@pytest.mark.parametrize("thread_id", ["$thread-root", EVENT])  # a real thread root, or the adapter's synthetic one
@pytest.mark.parametrize("chat_id", [MAIN, OTHER])
def test_a_threaded_owner_command_creates_the_room(tmp_path, thread_id, chat_id):
    hs = Homeserver()
    hs.rooms[OTHER] = {"create": {}, "encryption": {"algorithm": ROOM_ENCRYPTION}, "joined": [OWNER, BOT]}
    reply = _run(_command(hs, tmp_path), chat_id=chat_id, thread_id=thread_id)
    assert reply.startswith("Room ready:") and len(hs.created) == 1
    assert hs.created[0] == nr.creation_request("Work notes", OWNER, nr.request_key(EVENT))


@pytest.mark.parametrize("joined", [[BOT], [OWNER], [BOT, "@third:example.invalid"], []])
def test_a_room_the_owner_or_bot_is_not_joined_to_is_a_silent_no_op_and_claims_nothing(tmp_path, joined):
    hs = Homeserver()
    hs.rooms[OTHER] = {"create": {}, "encryption": {"algorithm": ROOM_ENCRYPTION}, "joined": joined}
    assert _run(_command(hs, tmp_path), chat_id=OTHER) is None
    assert hs.created == [] and _rows(tmp_path) == []
    assert all(method == "GET" for method, _ in hs.requests)  # read-only checks, never a write


def test_a_room_the_bot_cannot_read_is_a_silent_no_op(tmp_path):
    hs = Homeserver()  # OTHER is unknown to the homeserver: every read is a 404
    assert _run(_command(hs, tmp_path), chat_id=OTHER) is None
    assert hs.created == [] and _rows(tmp_path) == []


def test_an_event_sent_in_another_room_cannot_trigger_from_this_one(tmp_path):
    hs = Homeserver()
    hs.rooms[OTHER] = {"create": {}, "encryption": {"algorithm": ROOM_ENCRYPTION}, "joined": [OWNER, BOT]}
    hs.events[EVENT] = {"type": "m.room.encrypted", "sender": OWNER, "room_id": MAIN,
                        "origin_server_ts": int(time.time() * 1000)}
    assert _run(_command(hs, tmp_path), chat_id=OTHER) is None
    assert hs.created == [] and _rows(tmp_path) == []


@pytest.mark.parametrize("change", [
    {"MATRIX_ALLOWED_USERS": f"{OWNER},@second:example.invalid"}, {"MATRIX_ALLOWED_USERS": ""},
    {"MATRIX_E2EE_MODE": "optional"},
    {"MATRIX_HOMESERVER": ""}, {"MATRIX_HOMESERVER": "http://matrix.example.invalid"},
    {"MATRIX_HOMESERVER": "https://user:pass@matrix.example.invalid"},
    {"MATRIX_HOMESERVER": "https://matrix.example.invalid/path"},
    {"MATRIX_HOMESERVER": "https://matrix.example.invalid?q=1"},
    {"MATRIX_ACCESS_TOKEN": ""},
    {"MATRIX_ALLOWED_USERS": "owner"}, {"MATRIX_ALLOWED_USERS": "@Owner:example.invalid"},
    {"MATRIX_ALLOWED_ROOMS": "#main:example.invalid"}, {"MATRIX_ALLOWED_ROOMS": "!main room"},
])
def test_without_the_exact_owner_and_https_scope_the_command_is_a_silent_no_op(tmp_path, change):
    hs = Homeserver()
    assert _run(_command(hs, tmp_path, SECRETS | change)) is None
    assert hs.requests == [] and not (tmp_path / "newroom.db").exists()


def test_the_main_room_counts_only_while_it_is_itself_exactly_the_owner_bot_dm(tmp_path):
    for n, mutate in enumerate((lambda r: r.pop("encryption"), lambda r: r.update(join_rule="public"))):
        hs = Homeserver()
        mutate(hs.rooms[MAIN])
        assert _run(_command(hs, tmp_path / str(n))).startswith("Room ready:")
        assert hs.created == [nr.creation_request("Work notes", OWNER, nr.request_key(EVENT))]
    hs = Homeserver()
    hs.rooms[MAIN]["joined"] = [OWNER, BOT, "@third:example.invalid"]  # the allowed main room is a group
    assert _run(_command(hs, tmp_path / "group")) is None and hs.created == []
    assert all(method == "GET" for method, _ in hs.requests) and _rows(tmp_path / "group") == []
    hs = Homeserver()
    hs.rooms[MAIN]["joined"] = [BOT, "@third:example.invalid"]  # the owner left the main room
    assert _run(_command(hs, tmp_path / "left")) is None
    assert hs.requests and all(method == "GET" for method, _ in hs.requests)  # read-only checks, never a write
    assert _rows(tmp_path / "left") == []  # nothing claimed stays behind


@pytest.mark.parametrize("args", ["", "   ", "x" * (nr.TITLE_MAX + 1), "two\nlines", "tab\there", "nul\x00", "rlo\u202e",
                                  "zero\u200bwidth", "cr\rhere"])
def test_bad_titles_get_usage_in_the_verified_dm_with_read_only_calls_and_no_ledger_row(tmp_path, args):
    hs = Homeserver()
    assert _run(_command(hs, tmp_path), args) == nr.USAGE
    assert hs.requests == [("GET", WHOAMI), ("GET", f"/_matrix/client/v3/rooms/{MAIN}/members")]
    assert _rows(tmp_path) == []


def test_titles_are_bounded_and_collapsed():
    assert nr.validate_title("  Trip   to  Lisbon ") == "Trip to Lisbon"
    assert len(nr.validate_title("é" * nr.TITLE_MAX)) == nr.TITLE_MAX


def test_a_redelivered_native_event_returns_the_same_room_and_creates_nothing(tmp_path):
    hs = Homeserver()
    command = _command(hs, tmp_path)
    first = _run(command)
    second = _run(command)
    assert first == second and len(hs.created) == 1
    third = _run(command, message_id="$native-event-2")  # a new native event is a new request
    assert third != first and len(hs.created) == 2


@pytest.mark.parametrize("fail", ["timeout", "5xx"])
def test_an_ambiguous_create_is_recovered_by_its_stamp_and_never_duplicated(tmp_path, fail):
    hs = Homeserver()
    hs.create_fail = fail
    command = _command(hs, tmp_path)
    reply = _run(command)  # the server created it; the client didn't see the answer
    assert reply == "Room ready: https://matrix.to/#/!new1%3Aexample.invalid?via=example.invalid"
    assert len(hs.created) == 1
    assert _run(command) == reply and len(hs.created) == 1  # and a re-delivery stays idempotent


def test_a_stale_claim_from_an_interrupted_run_is_recovered_on_redelivery(tmp_path):
    hs = Homeserver()
    key = nr.request_key(EVENT)
    _stale_sending(tmp_path, key)  # it died after sending
    hs.rooms["!earlier:example.invalid"] = _stamped(key)
    reply = _run(_command(hs, tmp_path))
    assert reply == "Room ready: https://matrix.to/#/!earlier%3Aexample.invalid?via=example.invalid"
    assert hs.created == []


def test_a_refused_create_reports_failure_and_a_retry_may_create(tmp_path):
    hs = Homeserver()
    hs.create_fail = "refused"
    command = _command(hs, tmp_path)
    assert _run(command) == nr.FAILED and hs.created == [] and _rows(tmp_path) == []
    assert _run(command).startswith("Room ready:") and len(hs.created) == 1


def test_the_ledger_stores_only_a_hash_state_and_room_id(tmp_path):
    hs = Homeserver()
    _run(_command(hs, tmp_path), "Secret project name")
    rows = _rows(tmp_path)
    dumped = json.dumps(rows)
    assert len(rows) == 1 and "Secret project name" not in dumped and EVENT not in dumped and OWNER not in dumped


# ── registration, !alias and /help discovery through the pinned Hermes code ────────────────────────────

class RecordingContext:
    def __init__(self):
        self.commands = {}
        self.hooks = {}

    def get_config(self, key):
        return None

    def register_tool(self, **kwargs):
        pass

    def register_hook(self, name, callback):
        self.hooks[name] = callback

    def register_command(self, name, handler, description="", args_hint="", argument_mode=None):
        self.commands[name] = {"handler": handler, "description": description, "args_hint": args_hint,
                               "plugin": "matrix-utils"}


@pytest.fixture
def registered(monkeypatch):
    import matrix_utils as plugin

    ctx = RecordingContext()
    plugin.register(ctx)
    import hermes_cli.plugins as hermes_plugins
    monkeypatch.setattr(hermes_plugins, "get_plugin_commands", lambda: ctx.commands)
    return ctx


def test_the_plugin_registers_newroom_as_a_slash_command_with_a_name_hint(registered):
    entry = registered.commands["newroom"]
    assert entry["args_hint"] == "<name>" and isinstance(entry["handler"], nr.NewRoomCommand)


def test_matrix_bang_newroom_resolves_through_the_known_command_path(registered):
    from plugins.platforms.matrix.adapter import _normalize_matrix_bang_command

    assert _normalize_matrix_bang_command("!newroom Trip to Lisbon") == "/newroom Trip to Lisbon"
    assert _normalize_matrix_bang_command("!newroomz Trip") == "!newroomz Trip"  # unknown words stay chat text


def test_help_keeps_the_builtin_catalog_and_does_not_list_plugin_commands_on_the_pinned_revision(registered):
    """Pinned Hermes: ``/help`` and ``/commands`` render ``gateway_help_lines`` (built-ins) plus skills, not plugin
    commands. So ``/newroom`` is reachable (``!newroom``) but not listed there; documented in the handoff. Built-in
    discovery stays intact, and ``!help`` still resolves."""
    from hermes_cli.commands import gateway_help_lines
    from plugins.platforms.matrix.adapter import _normalize_matrix_bang_command

    lines = gateway_help_lines()
    assert any(line.startswith("`/help") for line in lines) and not any("newroom" in line for line in lines)
    assert _normalize_matrix_bang_command("!help") == "/help"


# ── room-v12 ids and overlapping dispatch ────────────────────────────────────────────────────────────────

def test_colonless_room_v12_ids_get_a_link_via_the_bots_server(tmp_path):
    hs = Homeserver(colonless=True)
    reply = _run(_command(hs, tmp_path))
    room_id = "!" + "A" * 42 + "1"
    assert reply == f"Room ready: https://matrix.to/#/!{'A' * 42}1?via=example.invalid"
    assert nr.room_link(room_id, "example.invalid").endswith("?via=example.invalid")


def test_a_colonless_main_room_is_accepted_by_scope(tmp_path):
    main = "!" + "B" * 43
    hs = Homeserver()
    hs.rooms[main] = hs.rooms.pop(MAIN)
    reply = asyncio.run(_command(hs, tmp_path, SECRETS | {"MATRIX_ALLOWED_ROOMS": main})(
        "Work", source=_source(chat_id=main)))
    assert reply.startswith("Room ready:") and len(hs.created) == 1


def test_overlapping_dispatch_of_one_event_creates_one_room_and_the_other_makes_no_call(tmp_path):
    hs = Homeserver()
    hs.hold = asyncio.Event()

    async def scenario():
        first_command, second_command = _command(hs, tmp_path), _command(hs, tmp_path)  # separate instances
        first = asyncio.create_task(first_command("Work", source=_source()))
        for _ in range(5000):
            if any(path.endswith("/createRoom") for _, path in hs.requests):
                break  # the first dispatch has claimed and sent
            await asyncio.sleep(0.001)
        else:
            raise AssertionError("the first dispatch never sent its create")
        before = len(hs.requests)
        second = await asyncio.wait_for(second_command("Work", source=_source()), 5)  # never waits on the first
        assert second == nr.BUSY  # the overlapping dispatch only re-verified the DM: reads, never a create
        assert all(method == "GET" and not path.endswith("/event/" + EVENT) for method, path in hs.requests[before:])
        hs.hold.set()
        assert (await first).startswith("Room ready:")
        third = await _command(hs, tmp_path)("Work", source=_source())
        assert third == "Room ready: https://matrix.to/#/!new1%3Aexample.invalid?via=example.invalid"
        return len(hs.created)

    assert asyncio.run(scenario()) == 1  # a later re-delivery returned the same room


def test_an_ambiguous_create_that_is_not_found_keeps_the_claim_so_a_quick_redelivery_cannot_duplicate(tmp_path):
    hs = Homeserver()

    def lost(request_handler):
        async def handler(request):
            if unquote(request.url.path).endswith("/createRoom"):
                hs.requests.append((request.method, unquote(request.url.path)))
                raise httpx.ReadError("synthetic: sent, then the connection dropped")
            return await request_handler(request)
        return handler

    def rooms(scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver,
                                                       transport=httpx.MockTransport(lost(hs.handler))))
    command = nr.NewRoomCommand(lambda: tmp_path / "newroom.db", get_secret=SECRETS.get, rooms=rooms)
    assert asyncio.run(command("Work", source=_source())) == nr.UNSURE
    before = len(hs.requests)
    assert asyncio.run(command("Work", source=_source())) == nr.BUSY
    assert all(method == "GET" for method, _ in hs.requests[before:])  # the DM re-verified; nothing sent
    assert hs.created == []


def test_a_failed_lookup_after_an_ambiguous_create_keeps_the_claim_even_on_a_4xx(tmp_path):
    hs = Homeserver()
    hs.create_fail = "timeout"  # the server created it, the client did not see the answer

    def forbidden_lookup(request_handler):
        async def handler(request):
            if unquote(request.url.path) == "/_matrix/client/v3/joined_rooms":
                hs.requests.append((request.method, "/_matrix/client/v3/joined_rooms"))
                return httpx.Response(403, json={"errcode": "M_FORBIDDEN"})
            return await request_handler(request)
        return handler

    def rooms(scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver,
                                                       transport=httpx.MockTransport(forbidden_lookup(hs.handler))))
    command = nr.NewRoomCommand(lambda: tmp_path / "newroom.db", get_secret=SECRETS.get, rooms=rooms)
    assert asyncio.run(command("Work", source=_source())) == nr.UNSURE
    assert [row[1] for row in _rows(tmp_path)] == ["sending"]  # not released: the room may exist
    assert asyncio.run(command("Work", source=_source())) == nr.BUSY and len(hs.created) == 1


def test_an_owner_on_another_server_is_refused_before_create(tmp_path):
    owner = "@owner:elsewhere.invalid"  # the room does not federate, so they could never join it
    hs = Homeserver()
    hs.rooms[MAIN]["joined"] = [owner, BOT]
    reply = asyncio.run(_command(hs, tmp_path, SECRETS | {"MATRIX_ALLOWED_USERS": owner})(
        "Work", source=_source(user_id=owner)))
    assert reply is None and all(method == "GET" for method, _ in hs.requests)
    assert hs.created == [] and _rows(tmp_path) == []


def test_the_ledger_claim_is_atomic_across_connections_racing_on_one_key(tmp_path):
    """Overlapping dispatch in separate threads: each claim is its own sqlite connection, and exactly one wins;
    every other one sees the fresh claim and is told busy (never a second claim, never an error)."""
    import threading

    path = tmp_path / "newroom.db"
    nr.Ledger(path)
    for round_ in range(5):
        key = nr.request_key(f"$race-{round_}")
        barrier, outcomes = threading.Barrier(16), []

        def claim():
            barrier.wait()
            try:
                outcomes.append(nr.Ledger(path).claim(key, now=time.time())[0])
            except Exception as exc:  # noqa: BLE001 - recorded, then asserted absent
                outcomes.append(type(exc).__name__)

        threads = [threading.Thread(target=claim) for _ in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert sorted(outcomes) == ["busy"] * 15 + ["claimed"]


# ── a request whose room may exist is never forgotten; malformed answers are replies, not exceptions ─────────

WHOAMI = "/_matrix/client/v3/account/whoami"
JOINED = "/_matrix/client/v3/joined_rooms"


def _dead_run_room(hs, tmp_path):
    """A stale claim whose run died after its create reached the server."""
    key = nr.request_key(EVENT)
    _stale_sending(tmp_path, key)
    hs.rooms["!dead:example.invalid"] = _stamped(key)


def _expire_claims(tmp_path):
    with closing(sqlite3.connect(tmp_path / "newroom.db")) as db, db:
        db.execute("UPDATE newroom SET updated_at = ?", (time.time() - nr.CLAIM_LEASE_S - 1,))


@pytest.mark.parametrize(("trouble", "reply"), [("whoami-502", None), ("lookup-500", nr.UNSURE),
                                               ("source-room-owner-not-joined", None), ("lookup-not-json", nr.UNSURE)])
def test_a_stale_claim_survives_any_failure_so_the_dead_runs_room_is_found_not_duplicated(tmp_path, trouble, reply):
    hs = Homeserver()
    _dead_run_room(hs, tmp_path)
    if trouble == "whoami-502":
        hs.overrides[WHOAMI] = lambda request: httpx.Response(502)
    elif trouble == "lookup-500":
        hs.overrides[JOINED] = lambda request: httpx.Response(500)
    elif trouble == "lookup-not-json":
        hs.overrides[JOINED] = lambda request: httpx.Response(200, content=b"<html>")
    else:
        hs.rooms[MAIN]["joined"] = [BOT, "@third:example.invalid"]
    first = _run(_command(hs, tmp_path))
    assert first == reply and [row[1] for row in _rows(tmp_path)] == ["sending"]
    hs.overrides.clear()
    hs.rooms[MAIN]["joined"] = [OWNER, BOT]
    _expire_claims(tmp_path)
    assert _run(_command(hs, tmp_path)) == "Room ready: https://matrix.to/#/!dead%3Aexample.invalid?via=example.invalid"
    assert hs.created == []  # never a second room for the event


def test_a_lookup_over_too_many_joined_rooms_is_inconclusive_and_never_creates(tmp_path):
    hs = Homeserver()
    for n in range(nr.MAX_ROOMS_SCANNED):
        hs.rooms[f"!other{n}:example.invalid"] = {"create": {}, "joined": [BOT]}
    _dead_run_room(hs, tmp_path)  # 202 joined rooms
    assert _run(_command(hs, tmp_path)) == nr.UNSURE
    assert hs.created == [] and [row[1] for row in _rows(tmp_path)] == ["sending"]


def test_a_bot_session_that_is_the_owner_is_refused(tmp_path):
    hs = Homeserver()
    hs.overrides[WHOAMI] = lambda request: httpx.Response(200, json={"user_id": OWNER})
    hs.rooms[MAIN]["joined"] = [OWNER]
    assert _run(_command(hs, tmp_path)) is None
    assert hs.created == [] and _rows(tmp_path) == []


@pytest.mark.parametrize("body", [b"not json", b"[1, 2]", b'"text"', b"null"])
def test_a_malformed_identity_answer_is_a_silent_no_op_and_claims_nothing(tmp_path, body):
    hs = Homeserver()
    hs.overrides[WHOAMI] = lambda request: httpx.Response(200, content=body)
    assert _run(_command(hs, tmp_path)) is None
    assert hs.created == [] and _rows(tmp_path) == []
    hs.overrides.clear()
    assert _run(_command(hs, tmp_path)).startswith("Room ready:") and len(hs.created) == 1


@pytest.mark.parametrize("body", [b"[1, 2]", b'"text"', b"{}", b'{"room_id": 7}'])
def test_a_create_answer_without_a_room_id_is_ambiguous_and_recovered_by_its_stamp(tmp_path, body):
    hs = Homeserver()
    real = hs.handler

    async def handler(request):
        response = await real(request)
        if unquote(request.url.path).endswith("/createRoom"):
            return httpx.Response(200, content=body)  # the room was created; the answer is unusable
        return response

    def rooms(scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver, transport=httpx.MockTransport(handler)))
    command = nr.NewRoomCommand(lambda: tmp_path / "newroom.db", get_secret=SECRETS.get, rooms=rooms)
    assert asyncio.run(command("Work", source=_source())).startswith("Room ready:") and len(hs.created) == 1


def test_a_locked_ledger_is_a_reply_with_zero_calls(tmp_path, monkeypatch):
    hs = Homeserver()
    nr.Ledger(tmp_path / "newroom.db")
    monkeypatch.setattr(nr.Ledger, "_db", lambda self: sqlite3.connect(self.path, timeout=0.05, isolation_level=None))
    holder = sqlite3.connect(tmp_path / "newroom.db", isolation_level=None)
    holder.execute("BEGIN IMMEDIATE")  # another writer holds the lock
    try:
        assert _run(_command(hs, tmp_path)) == nr.FAILED
        assert all(method == "GET" for method, _ in hs.requests) and hs.created == []
    finally:
        holder.execute("ROLLBACK")
        holder.close()


# ── a run that outlived its lease, the run budget, recovered-room checks, logs ───────────────────────────────

_REAL_TIME = time.time


class Clock:
    """Stands in for the ``time`` module in ``newroom``: wall-clock time, shifted on demand."""

    def __init__(self):
        self.offset = 0.0

    def time(self):
        return _REAL_TIME() + self.offset


def test_a_run_that_outlived_its_lease_cannot_create_alongside_the_one_that_took_over(tmp_path, monkeypatch):
    """The first run stalls before sending, past its lease. A re-delivery takes the claim over and is inside its own
    create when the first run wakes up: the first run must not send at all."""
    hs = Homeserver()
    clock = Clock()
    monkeypatch.setattr(nr, "time", clock)
    stalled, wake = asyncio.Event(), asyncio.Event()
    real = hs.handler

    async def handler(request):
        if unquote(request.url.path) == WHOAMI and not stalled.is_set():
            stalled.set()
            await wake.wait()  # the first run stalls here
        return await real(request)

    def rooms(scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver, transport=httpx.MockTransport(handler)))

    def creates():
        return sum(path.endswith("/createRoom") for _, path in hs.requests)

    async def scenario():
        command = nr.NewRoomCommand(lambda: tmp_path / "newroom.db", get_secret=SECRETS.get, rooms=rooms)
        first = asyncio.create_task(command("Work", source=_source()))
        await asyncio.wait_for(stalled.wait(), 5)
        clock.offset = nr.CLAIM_LEASE_S + 1
        hs.hold = asyncio.Event()  # the takeover's create is in flight while the first run wakes up
        second = asyncio.create_task(command("Work", source=_source()))
        for _ in range(5000):
            if creates():
                break
            await asyncio.sleep(0.001)
        wake.set()
        first_reply = await asyncio.wait_for(first, 5)  # it must not wait on (or send) a create of its own
        assert first_reply == nr.BUSY and creates() == 1
        hs.hold.set()
        return await asyncio.wait_for(second, 5)

    assert asyncio.run(scenario()).startswith("Room ready:")
    assert len(hs.created) == 1


def test_a_run_never_outlives_its_budget_so_a_later_takeover_cannot_race_its_create(tmp_path, monkeypatch):
    hs = Homeserver()
    hs.hold = asyncio.Event()  # createRoom never answers
    monkeypatch.setattr(nr, "RUN_BUDGET_S", 0.2)
    command = _command(hs, tmp_path)
    assert asyncio.run(asyncio.wait_for(command("Work", source=_source()), 5)) == nr.UNSURE
    assert [row[1] for row in _rows(tmp_path)] == ["sending"]  # kept: the create may have been sent
    assert nr.RUN_BUDGET_S < nr.CLAIM_LEASE_S


def test_the_real_run_budget_is_well_inside_the_lease():
    assert nr.RUN_BUDGET_S * 2 <= nr.CLAIM_LEASE_S


@pytest.mark.parametrize("change", [{"join_rule": "public"}, {"encryption": None}, {"joined": [BOT, "@x:example.invalid"]},
                                    {"joined": [OWNER]}, {"federate": True}])
def test_a_stamped_room_without_the_created_shape_is_never_linked_nor_duplicated(tmp_path, change):
    hs = Homeserver()
    key = nr.request_key(EVENT)
    _stale_sending(tmp_path, key)
    room = _stamped(key)
    if "federate" in change:
        room["create"]["m.federate"] = True
    elif change.get("encryption", "x") is None:
        room.pop("encryption")
    else:
        room.update(change)
    hs.rooms["!lookalike:example.invalid"] = room
    assert _run(_command(hs, tmp_path)) == nr.UNSURE
    assert hs.created == [] and [row[1] for row in _rows(tmp_path)] == ["sending"]


def test_logs_carry_no_title_ids_or_token(tmp_path, caplog):
    import logging

    caplog.set_level(logging.DEBUG)
    for fail in (None, "timeout", "refused"):
        hs = Homeserver()
        hs.create_fail = fail
        _run(_command(hs, tmp_path / str(fail)), "Secret project name")
    from urllib.parse import quote

    ours = "\n".join(record.getMessage() for record in caplog.records if record.name == nr.__name__)
    assert "matrix-utils newroom outcome=" in ours
    for value in ("Secret project name", EVENT, nr.request_key(EVENT), OWNER, BOT, MAIN, "synthetic-bot-token", "!new1"):
        assert value not in ours and quote(value, safe="") not in ours
    assert "synthetic-bot-token" not in caplog.text  # nor in any other record (httpx logs URLs, never headers)


def test_the_ledger_never_deletes_a_claim_that_may_have_sent(tmp_path):
    ledger = nr.Ledger(tmp_path / "newroom.db")
    state, token = ledger.claim("k", now=time.time())
    assert ledger.sending("k", token, now=time.time())
    ledger.release("k", token)
    assert [row[1] for row in _rows(tmp_path)] == ["sending"]
    ledger.release("k", "someone-else", refused=True)
    assert [row[1] for row in _rows(tmp_path)] == ["sending"]  # only the claim's own run may free it


# ── re-review: refusal after creation, never a second send, the triggering event, failures as replies ──────────

def test_a_create_refused_after_the_server_made_the_room_is_never_repeated(tmp_path):
    hs = Homeserver()
    hs.after_create = "refuse"  # the room exists, but the owner was never invited
    command = _command(hs, tmp_path)
    assert _run(command) == nr.UNSURE  # not "couldn't create": a stamped room exists, without the owner's invite
    assert [row[1] for row in _rows(tmp_path)] == ["sending"]
    _expire_claims(tmp_path)
    assert _run(command) == nr.UNSURE and len(hs.created) == 1  # looked up again, never re-sent


def test_a_refused_create_with_no_stamped_room_frees_the_request(tmp_path):
    hs = Homeserver()
    hs.create_fail = "refused"
    assert _run(_command(hs, tmp_path)) == nr.FAILED and _rows(tmp_path) == []
    assert sum(path == JOINED for _, path in hs.requests) == 1  # it looked before it let go


def test_a_redelivery_after_a_sent_create_only_looks_it_up_and_never_sends_again(tmp_path):
    hs = Homeserver()
    _stale_sending(tmp_path, nr.request_key(EVENT))  # sent, but the server has no such room (yet)
    assert _run(_command(hs, tmp_path)) == nr.UNSURE
    assert not any(path.endswith("/createRoom") for _, path in hs.requests)
    assert [row[1] for row in _rows(tmp_path)] == ["sending"]


def test_a_create_the_server_finishes_after_the_client_gave_up_is_found_later_not_duplicated(tmp_path, monkeypatch):
    hs = Homeserver()
    hs.hold = asyncio.Event()  # the server keeps working after the client's budget ends
    monkeypatch.setattr(nr, "RUN_BUDGET_S", 0.2)
    command = _command(hs, tmp_path)
    assert asyncio.run(asyncio.wait_for(command("Work", source=_source()), 5)) == nr.UNSURE
    _expire_claims(tmp_path)
    assert _run(command) == nr.UNSURE  # the server has not finished: still no second create
    key = nr.request_key(EVENT)
    hs.rooms["!late:example.invalid"] = _stamped(key)  # now the server finishes the first create
    _expire_claims(tmp_path)
    assert _run(command) == "Room ready: https://matrix.to/#/!late%3Aexample.invalid?via=example.invalid"
    assert sum(path.endswith("/createRoom") for _, path in hs.requests) == 1


@pytest.mark.parametrize("event", [
    None, {"type": "m.room.encrypted", "sender": "@someone:example.invalid"},
    {"type": "m.room.member", "sender": OWNER}, {"type": "m.room.encrypted", "sender": OWNER, "room_id": "!other:example.invalid"},
])
def test_the_triggering_event_must_be_a_recent_owner_message_in_the_dm(tmp_path, event):
    hs = Homeserver()
    if event is not None:
        event = dict(event)
        age = nr.EVENT_MAX_AGE_S + 5 if event.pop("old", False) else 0
        event.setdefault("room_id", MAIN)
        event["origin_server_ts"] = int((time.time() - age) * 1000)
    hs.events[EVENT] = event or {}
    assert _run(_command(hs, tmp_path)) is None
    assert hs.created == [] and _rows(tmp_path) == []
    assert all(method == "GET" for method, _ in hs.requests)


def test_a_recovered_room_must_have_the_owner_invited(tmp_path):
    hs = Homeserver()
    key = nr.request_key(EVENT)
    _stale_sending(tmp_path, key)
    room = _stamped(key)
    room["invited"] = []
    hs.rooms["!orphan:example.invalid"] = room
    assert _run(_command(hs, tmp_path)) == nr.UNSURE and hs.created == []


def test_any_unexpected_failure_is_a_reply_never_an_exception(tmp_path):
    hs = Homeserver()
    blocked = tmp_path / "blocked"
    blocked.mkdir(mode=0o500)
    try:
        command = _command(hs, tmp_path)
        command._ledger_path = lambda: blocked / "sub" / "newroom.db"
        assert asyncio.run(command("Work", source=_source())) == nr.FAILED  # verified DM: told, never a turn
        assert hs.created == [] and all(method == "GET" for method, _ in hs.requests)
    finally:
        blocked.chmod(0o700)

    def unscoped(name):
        raise RuntimeError("no secret scope bound")
    hs.requests.clear()
    assert asyncio.run(nr.NewRoomCommand(lambda: tmp_path / "x.db", get_secret=unscoped)(
        "Work", source=_source())) is None  # nothing is known about the room: silent
    assert hs.requests == []


def test_the_ledger_file_is_private_even_if_it_already_existed(tmp_path):
    _run(_command(Homeserver(), tmp_path / "new"))
    assert (tmp_path / "new" / "newroom.db").stat().st_mode & 0o777 == 0o600
    (tmp_path / "old").mkdir()
    (tmp_path / "old" / "newroom.db").touch(mode=0o644)
    (tmp_path / "old" / "newroom.db").chmod(0o644)
    _run(_command(Homeserver(), tmp_path / "old"))
    assert (tmp_path / "old" / "newroom.db").stat().st_mode & 0o777 == 0o600


def test_a_5xx_with_no_stamped_room_is_unsure_and_keeps_the_claim(tmp_path):
    hs = Homeserver()
    hs.create_fail = "5xx-before-acting"  # a 5xx proves nothing: the server may still act
    assert _run(_command(hs, tmp_path)) == nr.UNSURE
    assert hs.created == [] and [row[1] for row in _rows(tmp_path)] == ["sending"]


def test_a_refusal_with_an_inconclusive_lookup_does_not_free_the_request(tmp_path):
    hs = Homeserver()
    for n in range(nr.MAX_ROOMS_SCANNED + 1):
        hs.rooms[f"!other{n}:example.invalid"] = {"create": {}, "joined": [BOT]}
    hs.create_fail = "refused"
    assert _run(_command(hs, tmp_path)) == nr.UNSURE  # it could not look through every room
    assert [row[1] for row in _rows(tmp_path)] == ["sending"]


def test_every_claim_decides_inside_one_immediate_write_transaction(tmp_path, monkeypatch):
    """Deterministic companion to the thread race: the claim takes the write lock before it reads, so no other
    connection can insert between its read and its write."""
    statements: list[str] = []
    real_db = nr.Ledger._db

    def traced(self):
        db = real_db(self)
        db.set_trace_callback(statements.append)
        return db

    monkeypatch.setattr(nr.Ledger, "_db", traced)
    ledger = nr.Ledger(tmp_path / "newroom.db")
    for now in (time.time(), time.time(), time.time() + nr.CLAIM_LEASE_S + 1):  # claimed, busy, taken over
        statements.clear()
        ledger.claim("k", now=now)
        assert statements[0] == "BEGIN IMMEDIATE" and statements[-1] == "COMMIT"
        assert statements[1].startswith("SELECT")


# ── final review: truthful replies, provably unsent requests, late commands, the unrecorded-but-created room ───

def _transport_failing_create(hs, exc):
    async def handler(request):
        if unquote(request.url.path).endswith("/createRoom"):
            hs.requests.append((request.method, unquote(request.url.path)))
            raise exc
        return await hs.handler(request)

    def rooms(scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver, transport=httpx.MockTransport(handler)))
    return rooms


@pytest.mark.parametrize("exc", [httpx.ConnectError("refused"), httpx.ConnectTimeout("syn"), httpx.PoolTimeout("pool")])
def test_a_create_that_provably_never_left_frees_the_request_for_a_retry(tmp_path, exc):
    hs = Homeserver()
    command = nr.NewRoomCommand(lambda: tmp_path / "newroom.db", get_secret=SECRETS.get,
                                rooms=_transport_failing_create(hs, exc))
    assert asyncio.run(command("Work", source=_source())) == nr.FAILED and _rows(tmp_path) == []
    assert _run(_command(hs, tmp_path)).startswith("Room ready:") and len(hs.created) == 1


@pytest.mark.parametrize("exc", [httpx.ReadTimeout("read"), httpx.WriteError("write"), httpx.RemoteProtocolError("eof")])
def test_a_create_that_may_have_left_is_unsure_and_never_resent(tmp_path, exc):
    hs = Homeserver()
    command = nr.NewRoomCommand(lambda: tmp_path / "newroom.db", get_secret=SECRETS.get,
                                rooms=_transport_failing_create(hs, exc))
    assert asyncio.run(command("Work", source=_source())) == nr.UNSURE
    assert [row[1] for row in _rows(tmp_path)] == ["sending"]


@pytest.mark.parametrize("age", [nr.EVENT_MAX_AGE_S + 5, 3600.0])
def test_a_late_owner_command_is_told_it_is_too_old_and_frees_its_claim(tmp_path, age):
    hs = Homeserver()
    hs.events[EVENT] = {"type": "m.room.encrypted", "sender": OWNER, "room_id": MAIN,
                        "origin_server_ts": int((time.time() - age) * 1000)}
    assert _run(_command(hs, tmp_path)) == nr.TOO_OLD and hs.created == [] and _rows(tmp_path) == []


def test_an_event_from_the_future_is_refused(tmp_path):
    hs = Homeserver()
    hs.events[EVENT] = {"type": "m.room.encrypted", "sender": OWNER, "room_id": MAIN,
                        "origin_server_ts": int((time.time() + 300) * 1000)}
    assert _run(_command(hs, tmp_path)) is None and hs.created == []


@pytest.mark.parametrize("trouble", ["whoami-empty", "event-not-owner", "event-late"])
def test_a_takeover_never_claims_nothing_exists_when_an_earlier_room_may(tmp_path, trouble):
    hs = Homeserver()
    _dead_run_room(hs, tmp_path)
    if trouble == "whoami-empty":
        hs.overrides[WHOAMI] = lambda request: httpx.Response(404)
    else:
        hs.events[EVENT] = {"type": "m.room.encrypted", "room_id": MAIN,
                            "sender": OWNER if trouble == "event-late" else "@x:example.invalid",
                            "origin_server_ts": int((time.time() - (3600 if trouble == "event-late" else 0)) * 1000)}
    assert _run(_command(hs, tmp_path)) == (None if trouble == "whoami-empty" else nr.UNSURE)
    assert [row[1] for row in _rows(tmp_path)] == ["sending"] and hs.created == []


def test_a_created_room_whose_record_fails_still_gets_its_link_and_is_found_later(tmp_path, monkeypatch):
    hs = Homeserver()

    def broken(self, key, room_id):
        raise sqlite3.OperationalError("disk I/O error")
    monkeypatch.setattr(nr.Ledger, "created", broken)
    link = "Room ready: https://matrix.to/#/!new1%3Aexample.invalid?via=example.invalid"
    assert _run(_command(hs, tmp_path)) == link and [row[1] for row in _rows(tmp_path)] == ["sending"]
    monkeypatch.undo()
    _expire_claims(tmp_path)
    assert _run(_command(hs, tmp_path)) == link and len(hs.created) == 1


def test_a_cancelled_run_propagates_the_cancellation_and_keeps_a_sent_claim(tmp_path):
    hs = Homeserver()
    hs.hold = asyncio.Event()

    async def scenario():
        task = asyncio.create_task(_command(hs, tmp_path)("Work", source=_source()))
        for _ in range(5000):
            if any(path.endswith("/createRoom") for _, path in hs.requests):
                break
            await asyncio.sleep(0.001)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(scenario())
    assert [row[1] for row in _rows(tmp_path)] == ["sending"]


def test_the_triggering_event_id_is_quoted_in_its_path(tmp_path):
    hs = Homeserver()
    seen = []
    real = hs.handler

    async def handler(request):
        seen.append(request.url.raw_path.decode())
        return await real(request)

    def rooms(scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver, transport=httpx.MockTransport(handler)))
    event = "$abc/def+ghi"
    command = nr.NewRoomCommand(lambda: tmp_path / "newroom.db", get_secret=SECRETS.get, rooms=rooms)
    assert asyncio.run(command("Work", source=_source(message_id=event))).startswith("Room ready:")
    assert any(path.endswith("/event/%24abc%2Fdef%2Bghi") for path in seen)


def test_separate_processes_racing_on_one_key_give_exactly_one_claim(tmp_path):
    import subprocess
    import sys

    nr.Ledger(tmp_path / "newroom.db")
    script = ("import importlib.util, pathlib, sys, time; "
              "root = pathlib.Path(sys.argv[2]); "
              "spec = importlib.util.spec_from_file_location('matrix_utils', root / '__init__.py', submodule_search_locations=[str(root)]); "
              "mod = importlib.util.module_from_spec(spec); sys.modules['matrix_utils'] = mod; spec.loader.exec_module(mod); "
              "from matrix_utils import newroom as nr; "
              "time.sleep(max(0.0, float(sys.argv[3]) - time.time())); "
              "print(nr.Ledger(pathlib.Path(sys.argv[1])).claim('k', now=time.time())[0])")
    start = time.time() + 1.0
    procs = [subprocess.Popen([sys.executable, "-c", script, str(tmp_path / "newroom.db"), str(Path(nr.__file__).parent),
                               str(start)], stdout=subprocess.PIPE, text=True) for _ in range(8)]
    outcomes = sorted(proc.communicate(timeout=30)[0].strip() for proc in procs)
    assert outcomes == ["busy"] * 7 + ["claimed"]


# ── final review B1: a /newroom queued by the busy lane is vetoed before any inference ───────────────────────

@pytest.mark.parametrize("text", ["/newroom Trip", "!newroom Trip", "/NewRoom Trip", "  /newroom Trip", "/newroom",
                                  "/newroom\tTrip"])
def test_a_queued_newroom_turn_is_vetoed_on_matrix(text):
    assert nr.queued_command_block(text, "matrix") == {"action": "block", "message": nr.QUEUED}
    assert nr.queued_command_block(text, SimpleNamespace(value="matrix")) is not None


@pytest.mark.parametrize(("text", "platform"), [
    ("/newroomz Trip", "matrix"), ("please /newroom Trip", "matrix"), ("newroom Trip", "matrix"),
    ("/new", "matrix"), ("/newroom Trip", "telegram"), ("/newroom Trip", "cli"), ("/newroom Trip", ""),
    ([{"type": "text", "text": "/newroom Trip"}], "matrix"), (None, "matrix"),
])
def test_anything_else_is_not_vetoed(text, platform):
    assert nr.queued_command_block(text, platform) is None


def test_the_plugins_pre_llm_call_vetoes_a_queued_newroom_without_touching_its_store(registered, monkeypatch):
    hook = registered.hooks["pre_llm_call"]
    import matrix_utils
    assert hook is matrix_utils.pre_llm_call  # a module-level function, no bound plugin object
    monkeypatch.setattr(matrix_utils, "_data_dir", lambda: pytest.fail("no store access for a veto"))
    assert hook(session_id="s", user_message="/newroom Trip", platform="matrix", sender_id=OWNER) == {
        "action": "block", "message": nr.QUEUED}
    assert set(registered.hooks) == {"pre_gateway_dispatch", "pre_llm_call"}
    assert len(registered.hooks) == 2


def test_pinned_hermes_treats_the_veto_as_a_block_with_no_context_injected(registered, monkeypatch):
    """Through the pinned collector (agent/turn_context.py): the veto lands in ``blocks``, which makes the turn end
    with that message and no inference request (``_turn_without_loop``)."""
    import hermes_cli.lifecycle as lifecycle
    from agent import turn_context

    hook = registered.hooks["pre_llm_call"]
    monkeypatch.setattr(lifecycle, "invoke_hook", lambda name, **kw: [hook(**kw)] if name == "pre_llm_call" else [])
    agent = SimpleNamespace(session_id="s", model="m", platform="matrix", _user_id=OWNER, _parent_session_id=None)
    blocks: list[str] = []
    context = turn_context._collect_pre_llm_call_context(
        agent, effective_task_id="t", turn_id="u", original_user_message="/newroom Trip", messages=[],
        conversation_history=[], blocks=blocks)
    assert blocks == [nr.QUEUED] and context == ""


def test_pinned_busy_lane_does_not_dispatch_plugin_commands_which_is_why_the_veto_exists(registered):
    """Documents the pinned behaviour the veto covers: only registry commands bypass a running turn, and the pending
    queue's safety net discards only registry commands."""
    from hermes_cli.commands import is_gateway_known_command, resolve_command, should_bypass_active_session

    assert is_gateway_known_command("newroom") and resolve_command("newroom") is None
    assert should_bypass_active_session("newroom") is False and should_bypass_active_session("model") is True


# ── re-review B1': the queued turn carries the gateway's prepared text, not the raw command ──────────────────

def _prepared_next_turn_text(body, *, per_user=True, user_name="Owner", channel_context=None, monkeypatch):
    """The text a drained busy-queued Matrix event reaches ``pre_llm_call`` with, built by the pinned gateway's own
    helpers: the adapter's reply-fallback handling and bang normalisation, then the sender attribution, channel
    context and reply-context prefixes (gateway/run_inbound.py)."""
    import hermes_cli.plugins as hermes_plugins
    from gateway.config import Platform
    from gateway.platforms.base import MessageEvent, MessageType
    from gateway.run_inbound import GatewayInboundMixin
    from gateway.session import SessionSource
    from plugins.platforms.matrix import adapter

    monkeypatch.setattr(hermes_plugins, "get_plugin_commands",
                        lambda: {"newroom": {"handler": None, "description": "", "args_hint": "<name>"}})
    source = SessionSource(platform=Platform.MATRIX, chat_id=MAIN, chat_type="group", user_id=OWNER,
                           user_name=user_name, message_id=EVENT)
    reply_to = reply_text = None
    if body.startswith("> "):
        reply_text, _author = adapter._extract_reply_fallback(body)
        body, reply_to = adapter._strip_reply_fallback(body), "$earlier"
    event = MessageEvent(text=adapter._normalize_matrix_bang_command(body), source=source,
                         message_type=MessageType.COMMAND, message_id=EVENT, reply_to_message_id=reply_to,
                         reply_to_text=reply_text)
    if channel_context:
        event.channel_context = channel_context
    stub = SimpleNamespace(config=SimpleNamespace(group_sessions_per_user=per_user, thread_sessions_per_user=False))
    text = GatewayInboundMixin._prefix_inbound_sender_context(stub, event, source, event.text)
    return event.get_command(), GatewayInboundMixin._prepend_inbound_reply_context(event, source, text)


@pytest.mark.parametrize(("body", "options"), [
    ("/newroom Trip", {}),
    ("!newroom Trip", {}),
    ("> <@owner:example.invalid> earlier text\n\n/newroom Trip", {}),
    ('> <@owner:example.invalid> it said "] and\n> more\n\n!newroom Trip', {}),
    ("/newroom Trip", {"per_user": False}),
    ("/newroom Trip", {"per_user": False, "user_name": "Da] niil"}),
    ("> <@owner:example.invalid> earlier\n\n/newroom Trip", {"per_user": False}),
    ("/newroom Trip", {"channel_context": "[Recent messages]\nsomeone: hi"}),
    ("/newroom Trip", {"per_user": False, "channel_context": "[Recent messages]\nsomeone: hi"}),
])
def test_a_queued_newroom_is_vetoed_whatever_prefixes_the_pinned_gateway_adds(body, options, monkeypatch):
    command, text = _prepared_next_turn_text(body, monkeypatch=monkeypatch, **options)
    assert command == "newroom"  # the gateway itself sees the command
    assert nr.queued_command_block(text, "matrix") == {"action": "block", "message": nr.QUEUED}, text


@pytest.mark.parametrize(("body", "options"), [
    ("> <@owner:example.invalid> /newroom Trip\n\nthanks for that", {}),  # replying to an earlier /newroom
    ("let's make a /newroom later", {"per_user": False}),
    ("two things\n[a] /newroom is the second", {"per_user": False}),  # only the first line can carry the name
    ("hello", {"channel_context": "[Recent messages]\nowner: /newroom Trip"}),
])
def test_ordinary_text_that_mentions_newroom_is_not_vetoed(body, options, monkeypatch):
    _command, text = _prepared_next_turn_text(body, monkeypatch=monkeypatch, **options)
    assert nr.queued_command_block(text, "matrix") is None, text


def test_a_takeover_that_finds_the_room_but_cannot_record_it_still_links_it(tmp_path, monkeypatch):
    hs = Homeserver()
    _dead_run_room(hs, tmp_path)

    def broken(self, key, room_id):
        raise sqlite3.OperationalError("disk I/O error")
    monkeypatch.setattr(nr.Ledger, "created", broken)
    assert _run(_command(hs, tmp_path)) == "Room ready: https://matrix.to/#/!dead%3Aexample.invalid?via=example.invalid"
    assert hs.created == []


# ── re-review: a /newroom caption on an attachment, queued while busy, gets a media note first ───────────────

def test_a_queued_newroom_caption_behind_any_pinned_media_note_is_vetoed(monkeypatch):
    import json as json_module

    import tools.vision_tools as vision_tools
    from gateway.config import Platform
    from gateway.platforms.base import MessageEvent, MessageType
    from gateway.run_inbound import GatewayInboundMixin
    from gateway.session import SessionSource

    source = SessionSource(platform=Platform.MATRIX, chat_id=MAIN, chat_type="group", user_id=OWNER, user_name="Owner")
    document = MessageEvent(text="/newroom Trip", source=source, message_type=MessageType.DOCUMENT,
                            media_urls=["/tmp/cache/doc_x_notes.pdf"], media_types=["application/pdf"])
    assert document.get_command() == "newroom"  # a caption is the event text: the gateway sees a command

    async def vision(**kwargs):
        return json_module.dumps({"success": True, "analysis": "a cat"})
    monkeypatch.setattr(vision_tools, "vision_analyze_tool", vision)
    texts = {
        "document": GatewayInboundMixin._prepend_inbound_document_notes(document, document.text),
        "video": GatewayInboundMixin._prepend_inbound_media_file_notes("/newroom Trip", [], ["/tmp/cache/a_b_clip.mp4"]),
        "image": asyncio.run(GatewayInboundMixin._enrich_message_with_vision(None, "/newroom Trip", ["/tmp/i.png"])),
        "voice": GatewayInboundMixin._prepend_media_prefix("[The user sent a voice message: /tmp/v.ogg]",
                                                           "/newroom Trip"),
    }
    for kind, text in texts.items():
        assert text != "/newroom Trip", kind  # the pinned helper really prefixed it
        assert nr.queued_command_block(text, "matrix") is not None, (kind, text)


@pytest.mark.parametrize("text", ["[draft] /newroom naming ideas", '[Replying to: "[x] /newroom Trip"]\n\nthanks, done',
                                  'quote: "a"]\n\n/newroom is the command, right?'])
def test_accepted_false_positives_only_withhold_a_turn(text):
    """The veto matches more places than strictly needed: such a turn is withheld and the owner told it was not run.
    The other way round, a command could reach a model."""
    assert nr.queued_command_block(text, "matrix") == {"action": "block", "message": nr.QUEUED}


# ── DM-only: the owner's DM with this bot, nothing else (Daniil's clarification) ─────────────────────────────

GUEST = "@guest:example.invalid"
PEER_BOT = "@peer-bot:example.invalid"
DM = "!dm:example.invalid"  # an owner+bot DM that is NOT in MATRIX_ALLOWED_ROOMS (the adapter exempts DMs)
SHARED = "!shared:example.invalid"  # a Shared Chat group room, also allowlisted
MULTI = SECRETS | {"MATRIX_ALLOWED_ROOMS": f"{MAIN},{SHARED}"}
LINK1 = "Room ready: https://matrix.to/#/!new1%3Aexample.invalid?via=example.invalid"


def _dm_homeserver():
    hs = Homeserver()
    hs.rooms[MAIN]["joined"] = [OWNER, BOT, GUEST]  # the primary allowed room is a group
    hs.rooms[SHARED] = {"create": {}, "encryption": {"algorithm": ROOM_ENCRYPTION}, "joined": [OWNER, BOT, GUEST]}
    hs.rooms[DM] = {"create": {}, "encryption": {"algorithm": ROOM_ENCRYPTION}, "joined": [OWNER, BOT]}
    return hs


def _writes(hs):
    return [(method, path) for method, path in hs.requests if method != "GET"]


@pytest.mark.parametrize("rooms", ["", MAIN, f"{MAIN},{SHARED}", f"{SHARED},{MAIN},!third:example.invalid"])
def test_any_number_of_well_formed_allowed_rooms_keeps_the_scope(rooms):
    scope = nr.scope_from((SECRETS | {"MATRIX_ALLOWED_ROOMS": rooms}).get)
    assert scope is not None and scope.owner == OWNER
    assert scope.allowed_rooms == frozenset(r for r in rooms.split(",") if r)


@pytest.mark.parametrize("rooms", [f"{MAIN},#alias:example.invalid", f"{MAIN},!has space", "main"])
def test_a_malformed_allowed_room_still_fails_closed(rooms):
    assert nr.scope_from((SECRETS | {"MATRIX_ALLOWED_ROOMS": rooms}).get) is None


@pytest.mark.parametrize("secrets", [SECRETS, MULTI, SECRETS | {"MATRIX_ALLOWED_ROOMS": ""}])
@pytest.mark.parametrize("thread_id", [None, "$thread-root"])
def test_newroom_works_from_an_owner_bot_dm_that_is_not_the_primary_room(tmp_path, secrets, thread_id):
    hs = _dm_homeserver()
    reply = asyncio.run(_command(hs, tmp_path, secrets)("Work notes", source=_source(chat_id=DM, thread_id=thread_id)))
    assert reply == LINK1
    assert hs.created == [nr.creation_request("Work notes", OWNER, nr.request_key(EVENT))]  # same private shape
    assert ("GET", f"/_matrix/client/v3/rooms/{DM}/members") in hs.requests  # the live roster was read
    assert _writes(hs) == [("POST", "/_matrix/client/v3/createRoom")]


def test_adding_a_shared_room_to_the_allowlist_neither_disables_newroom_nor_grants_it_there(tmp_path):
    hs = _dm_homeserver()
    assert asyncio.run(_command(hs, tmp_path / "a", MULTI)("Trip", source=_source(chat_id=DM))) == LINK1
    shared = _source(chat_id=SHARED, chat_type="group", message_id="$in-shared")
    assert asyncio.run(_command(hs, tmp_path / "b", MULTI)("Trip", source=shared)) is None
    assert len(hs.created) == 1 and _rows(tmp_path / "b") == []


@pytest.mark.parametrize("change", [
    {"chat_type": "group"}, {"chat_type": "channel"}, {"chat_type": None}, {"chat_type": "thread"},
    {"delivered_via_upstream_relay": True}, {"user_id": GUEST}, {"user_id": BOT}, {"is_bot": True},
])
def test_a_source_the_adapter_does_not_classify_as_the_owners_dm_is_a_silent_no_op_with_zero_calls(tmp_path, change):
    hs = _dm_homeserver()
    reply = asyncio.run(_command(hs, tmp_path, MULTI)("Trip", source=_source(chat_id=DM, **change)))
    assert reply is None and hs.requests == [] and not (tmp_path / "newroom.db").exists()


@pytest.mark.parametrize("roster", [
    {"joined": [OWNER, BOT, GUEST]},  # a stale DM classification: a third member joined
    {"joined": [OWNER, BOT, PEER_BOT]},  # another bot is a member, not the owner
    {"joined": [OWNER, BOT], "invited": [GUEST]},  # a pending invite
    {"joined": [OWNER, BOT], "roster": {GUEST: "knock"}},  # a knock
    {"joined": [BOT], "invited": [OWNER]},  # the owner is not joined
    {"joined": [BOT]}, {"joined": [OWNER]}, {"joined": []},  # owner absent / bot absent
    {"joined": [OWNER, GUEST]},  # the bot is not in it
])
def test_a_room_whose_live_roster_is_not_exactly_owner_and_bot_is_a_silent_no_op(tmp_path, roster):
    hs = _dm_homeserver()
    hs.rooms[DM] |= roster
    assert asyncio.run(_command(hs, tmp_path)("Trip", source=_source(chat_id=DM))) is None
    assert hs.created == [] and _writes(hs) == [] and _rows(tmp_path) == []


def test_former_members_who_left_or_were_banned_do_not_make_a_dm_a_group(tmp_path):
    hs = _dm_homeserver()
    hs.rooms[DM]["roster"] = {GUEST: "leave", PEER_BOT: "ban"}
    assert asyncio.run(_command(hs, tmp_path)("Trip", source=_source(chat_id=DM))) == LINK1


def _members_answer(hs, response):
    hs.overrides[f"/_matrix/client/v3/rooms/{DM}/members"] = lambda request: response


@pytest.mark.parametrize("response", [
    httpx.Response(403, json={"errcode": "M_FORBIDDEN"}), httpx.Response(500), httpx.Response(404),
    httpx.Response(200, content=b"<html>"), httpx.Response(200, json=[]), httpx.Response(200, json={}),
    httpx.Response(200, json={"chunk": "x"}), httpx.Response(200, json={"chunk": [7]}),
    httpx.Response(200, json={"chunk": [  # the owner listed twice: ambiguous
        {"type": "m.room.member", "state_key": OWNER, "content": {"membership": "join"}},
        {"type": "m.room.member", "state_key": BOT, "content": {"membership": "join"}},
        {"type": "m.room.member", "state_key": OWNER, "content": {"membership": "leave"}}]}),
    httpx.Response(200, json={"chunk": [  # a guest listed twice, the later entry "leave": still ambiguous
        {"type": "m.room.member", "state_key": OWNER, "content": {"membership": "join"}},
        {"type": "m.room.member", "state_key": BOT, "content": {"membership": "join"}},
        {"type": "m.room.member", "state_key": GUEST, "content": {"membership": "join"}},
        {"type": "m.room.member", "state_key": GUEST, "content": {"membership": "leave"}}]}),
    httpx.Response(200, json={"chunk": [  # a member entry for another room
        {"type": "m.room.member", "state_key": OWNER, "room_id": MAIN, "content": {"membership": "join"}},
        {"type": "m.room.member", "state_key": BOT, "content": {"membership": "join"}}]}),
    httpx.Response(200, json={"chunk": [  # a membership that is not a string
        {"type": "m.room.member", "state_key": OWNER, "content": {"membership": ["join"]}},
        {"type": "m.room.member", "state_key": BOT, "content": {"membership": "join"}}]}),
])
def test_a_roster_lookup_failure_or_malformed_roster_is_a_silent_no_op(tmp_path, response):
    hs = _dm_homeserver()
    _members_answer(hs, response)
    assert asyncio.run(_command(hs, tmp_path)("Trip", source=_source(chat_id=DM))) is None
    assert hs.created == [] and _writes(hs) == [] and _rows(tmp_path) == []


@pytest.mark.parametrize("whoami", [httpx.Response(502), httpx.Response(200, json={"user_id": OWNER}),
                                    httpx.Response(200, json={}), httpx.Response(200, content=b"x")])
def test_an_unknown_or_owner_bot_identity_is_a_silent_no_op(tmp_path, whoami):
    hs = _dm_homeserver()
    hs.overrides[WHOAMI] = lambda request: whoami
    assert asyncio.run(_command(hs, tmp_path)("Trip", source=_source(chat_id=DM))) is None
    assert hs.created == [] and _rows(tmp_path) == []


@pytest.mark.parametrize("event", [
    {"type": "m.room.encrypted", "sender": GUEST, "room_id": DM},  # a spoofed sender
    {"type": "m.room.encrypted", "sender": OWNER, "room_id": MAIN},  # an event from another room
    {"type": "m.room.member", "sender": OWNER, "room_id": DM},
    {},  # unknown to the homeserver
])
def test_a_spoofed_triggering_event_in_a_verified_dm_is_a_silent_no_op(tmp_path, event):
    hs = _dm_homeserver()
    hs.events[EVENT] = event and (event | {"origin_server_ts": int(time.time() * 1000)})
    assert asyncio.run(_command(hs, tmp_path)("Trip", source=_source(chat_id=DM))) is None
    assert hs.created == [] and _rows(tmp_path) == []


def test_usage_help_is_given_only_in_a_verified_dm(tmp_path):
    hs = _dm_homeserver()
    assert asyncio.run(_command(hs, tmp_path)("", source=_source(chat_id=DM))) == nr.USAGE
    assert asyncio.run(_command(hs, tmp_path)("", source=_source(chat_id=MAIN, chat_type="group"))) is None
    hs.rooms[DM]["joined"].append(GUEST)
    assert asyncio.run(_command(hs, tmp_path)("", source=_source(chat_id=DM))) is None
    assert _writes(hs) == [] and _rows(tmp_path) == []


def test_a_redelivery_after_the_dm_became_a_group_gets_no_link(tmp_path):
    hs = _dm_homeserver()
    command = _command(hs, tmp_path)
    assert asyncio.run(command("Trip", source=_source(chat_id=DM))) == LINK1
    hs.rooms[DM]["joined"].append(GUEST)
    assert asyncio.run(command("Trip", source=_source(chat_id=DM))) is None  # the link never reaches the group
    assert len(hs.created) == 1


def test_scope_problems_are_silent(tmp_path):
    hs = _dm_homeserver()
    for change in ({"MATRIX_ALLOWED_USERS": f"{OWNER},{GUEST}"}, {"MATRIX_E2EE_MODE": "optional"},
                   {"MATRIX_ACCESS_TOKEN": ""}):
        assert asyncio.run(_command(hs, tmp_path, SECRETS | change)("Trip", source=_source(chat_id=DM))) is None
    assert hs.requests == []


# ── correction pass: F3 (the explicit Shared Chat opt-in) and F4 (unknown membership values) ──────────────────

def _policy(rooms, *, legacy=False, policy=None):
    """``plugins.entries.matrix-shared-chat.settings.policy`` (or the legacy ``config`` subtree), as the pinned
    ``PluginContext.get_config("policy")`` reads it for Shared Chat."""
    body = {"owner": OWNER, "rooms": rooms} if policy is None else policy
    return {"plugins": {"entries": {"matrix-shared-chat": {"config" if legacy else "settings": {"policy": body}}}}}


EMPTIED = {"guests": [], "projection": {"label": "Owner", "timezone": "UTC", "entries": []}}


def _guest_empty_shared(hs):
    """Every guest has left the Shared Chat room: the live roster is exactly owner + bot, so it would pass the
    pair check, and the adapter (<= 2 members) now classifies it ``dm``."""
    hs.rooms[SHARED]["joined"] = [OWNER, BOT]


@pytest.mark.parametrize("config", [
    _policy({SHARED: EMPTIED}),  # its guest list emptied
    _policy({SHARED: {"guests": ["@friend:example.invalid"]}}),
    _policy({SHARED: EMPTIED}, legacy=True),  # the legacy ``config`` subtree the pinned get_config falls back to
    _policy({f"  {SHARED} ": EMPTIED}),  # a key Shared Chat would quarantine as invalid is still its room
    _policy({SHARED: "not-a-mapping"}),  # one invalid room: Shared Chat quarantines (consumes) it
])
def test_f3_a_guest_empty_shared_chat_room_is_never_utils_dm_with_zero_calls(tmp_path, monkeypatch, config):
    monkeypatch.setattr(nr, "_load_config", lambda: config, raising=False)
    hs = _dm_homeserver()
    _guest_empty_shared(hs)
    reply = asyncio.run(_command(hs, tmp_path, MULTI)("Trip", source=_source(chat_id=SHARED, message_id="$s")))
    assert reply is None and hs.requests == [] and hs.created == [] and not (tmp_path / "newroom.db").exists()


def test_f3_the_same_room_without_a_shared_chat_opt_in_is_an_ordinary_dm(tmp_path, monkeypatch):
    """Control: the exclusion is the explicit opt-in, not the room id or the allowlist."""
    monkeypatch.setattr(nr, "_load_config", lambda: _policy({"!another:example.invalid": EMPTIED}), raising=False)
    hs = _dm_homeserver()
    _guest_empty_shared(hs)
    assert asyncio.run(_command(hs, tmp_path, MULTI)("Trip", source=_source(chat_id=SHARED))) == LINK1


@pytest.mark.parametrize("secrets", [SECRETS, MULTI, SECRETS | {"MATRIX_ALLOWED_ROOMS": f"{MAIN},{DM}"}])
def test_f3_a_valid_dm_keeps_working_beside_a_shared_chat_policy_and_on_the_admission_allowlist(
        tmp_path, monkeypatch, secrets):
    monkeypatch.setattr(nr, "_load_config", lambda: _policy({SHARED: EMPTIED}), raising=False)
    hs = _dm_homeserver()
    assert asyncio.run(_command(hs, tmp_path, secrets)("Trip", source=_source(chat_id=DM))) == LINK1


@pytest.mark.parametrize("config", [
    _policy(None, policy="not-a-mapping"),  # present but unreadable: which rooms it names is unknown
    _policy(["!a-list:example.invalid"]),  # rooms that are not a mapping
    _policy(None, policy={"owner": OWNER, "rooms": 7}),
    "not-a-config",
])
def test_f3_an_unreadable_shared_chat_opt_in_makes_utils_unavailable_everywhere(tmp_path, monkeypatch, config):
    monkeypatch.setattr(nr, "_load_config", lambda: config, raising=False)
    hs = _dm_homeserver()
    assert asyncio.run(_command(hs, tmp_path)("Trip", source=_source(chat_id=DM))) is None
    assert hs.requests == [] and hs.created == []


def test_f3_a_config_read_failure_makes_utils_unavailable(tmp_path, monkeypatch):
    def broken():
        raise RuntimeError("config backend unavailable")
    monkeypatch.setattr(nr, "_load_config", broken, raising=False)
    hs = _dm_homeserver()
    assert asyncio.run(_command(hs, tmp_path)("Trip", source=_source(chat_id=DM))) is None and hs.requests == []


@pytest.mark.parametrize("absent", [{}, {"plugins": {}}, {"plugins": {"entries": {"other": {}}}},
                                    _policy(None, policy=None)])
def test_f3_no_shared_chat_policy_means_no_shared_rooms(tmp_path, monkeypatch, absent):
    monkeypatch.setattr(nr, "_load_config", lambda: absent, raising=False)
    hs = _dm_homeserver()
    assert asyncio.run(_command(hs, tmp_path)("Trip", source=_source(chat_id=DM))) == LINK1


def test_f3_a_room_once_named_stays_excluded_for_this_process_even_if_the_policy_drops_it(tmp_path, monkeypatch):
    """Shared Chat keeps quarantining its last good rooms when an edit makes the policy invalid, and Utils cannot
    judge that validity: a room named by any read in this process stays excluded until the gateway restarts."""
    configs = [_policy({SHARED: EMPTIED}), _policy({})]
    monkeypatch.setattr(nr, "_load_config", lambda: configs[0], raising=False)
    hs = _dm_homeserver()
    _guest_empty_shared(hs)
    assert asyncio.run(_command(hs, tmp_path)("Trip", source=_source(chat_id=SHARED))) is None
    configs.pop(0)
    assert asyncio.run(_command(hs, tmp_path)("Trip", source=_source(chat_id=SHARED))) is None
    assert hs.requests == [] and hs.created == []


def test_f3_the_opt_in_is_read_through_the_real_pinned_config_loader(tmp_path, monkeypatch):
    """The real ``hermes_cli.config.load_config_readonly`` in an isolated HERMES_HOME: a policy written to
    config.yaml is found; a config.yaml that no longer parses is unknown (Utils unavailable)."""
    import os
    import sys

    from conftest import REAL_LOAD_CONFIG

    for name in list(os.environ):
        if name.startswith(("HERMES_", "MATRIX_")):
            monkeypatch.delenv(name, raising=False)
    home = tmp_path / "hermes_home"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HOME", str(tmp_path / "user"))
    import hermes_constants

    monkeypatch.setattr(hermes_constants, "_PINNED_PROCESS_HERMES_HOME", None, raising=False)
    monkeypatch.setattr(nr, "_load_config", REAL_LOAD_CONFIG, raising=False)
    import hermes_cli.config as hermes_config

    assert str(hermes_config.get_config_path()).startswith(str(home))  # never the real Hermes home
    (home / "config.yaml").write_text(
        "plugins:\n  entries:\n    matrix-shared-chat:\n      settings:\n        policy:\n"
        f"          owner: '{OWNER}'\n          rooms:\n            '{SHARED}':\n              guests: []\n")
    assert nr.shared_chat_rooms() == frozenset({SHARED})
    nr._shared_chat_named.clear()
    (home / "config.yaml").write_text("plugins: [unclosed\n")
    assert nr.shared_chat_rooms() is None
    assert "hermes_cli.config" in sys.modules


@pytest.mark.parametrize("membership", ["joined", "JOIN", "Join", "foo", "", "knocked", "invited"])
def test_f4_a_third_member_with_an_unknown_membership_value_makes_the_roster_unknown(tmp_path, membership):
    hs = _dm_homeserver()
    hs.rooms[DM]["roster"] = {GUEST: membership}
    assert asyncio.run(_command(hs, tmp_path)("Trip", source=_source(chat_id=DM))) is None
    assert hs.created == [] and _writes(hs) == [] and _rows(tmp_path) == []


@pytest.mark.parametrize("who", [OWNER, BOT])
@pytest.mark.parametrize("membership", ["JOIN", "joined", "leave "])
def test_f4_an_unknown_membership_for_the_owner_or_the_bot_is_unknown_too(tmp_path, who, membership):
    hs = _dm_homeserver()
    hs.rooms[DM]["roster"] = {who: membership}
    assert asyncio.run(_command(hs, tmp_path)("Trip", source=_source(chat_id=DM))) is None and hs.created == []


@pytest.mark.parametrize("third", ["join", "invite", "knock"])
def test_f4_a_third_active_member_always_rejects(tmp_path, third):
    hs = _dm_homeserver()
    hs.rooms[DM]["roster"] = {GUEST: third}
    assert asyncio.run(_command(hs, tmp_path)("Trip", source=_source(chat_id=DM))) is None and hs.created == []


def test_f4_member_roster_knows_exactly_the_five_spec_memberships():
    def chunk(membership):
        return [{"type": "m.room.member", "state_key": OWNER, "content": {"membership": "join"}},
                {"type": "m.room.member", "state_key": GUEST, "content": {"membership": membership}}]
    for known in ("join", "invite", "knock", "leave", "ban"):
        assert nr.member_roster(chunk(known), DM) is not None, known
    for unknown in ("joined", "JOIN", "", "foo", " leave", "ban\n"):
        assert nr.member_roster(chunk(unknown), DM) is None, unknown
