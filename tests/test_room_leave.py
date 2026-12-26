"""The owner leaves their DM with the bot: that room's route bindings are released (Telegram deleted-topic parity),
and nothing stored is deleted, ended or relabelled.

Offline: a fake homeserver behind ``httpx.MockTransport`` (synthetic ids, example.invalid), the REAL pinned Hermes
``SessionStore`` and ``SessionDB`` in a per-test HERMES_HOME, and a stand-in adapter exposing only what the Matrix
adapter hands a ``register_platform_handler`` factory (``build_source``, ``gateway_runner``, ``config``).
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import os
import sqlite3
import time
from contextlib import closing
from types import SimpleNamespace
from typing import Any
from urllib.parse import unquote

import httpx
import pytest

from matrix_utils import newroom as nr
from matrix_utils import room_leave as rl

HOMESERVER = "https://matrix.example.invalid"
OWNER = "@owner:example.invalid"
BOT = "@bot:example.invalid"
GUEST = "@guest:example.invalid"
MAIN = "!main:example.invalid"
ROOM = "!work:example.invalid"
OTHER = "!other:example.invalid"
LEAVE = "$leave-1"
SECRETS = {"MATRIX_ALLOWED_USERS": OWNER, "MATRIX_ALLOWED_ROOMS": MAIN, "MATRIX_E2EE_MODE": "required",
           "MATRIX_HOMESERVER": HOMESERVER, "MATRIX_ACCESS_TOKEN": "synthetic-bot-token"}
_SECRETISH = ("TOKEN", "SECRET", "PASSWORD", "API_KEY", "ACCESS_KEY", "PRIVATE_KEY", "CREDENTIAL")


def _has_patched_core() -> bool:
    try:
        from gateway.session import SessionStore
    except ImportError:
        return False
    return hasattr(SessionStore, "unlink_route")


PATCHED_CORE = _has_patched_core()
NEEDS_PATCHED_CORE = pytest.mark.skipif(
    not PATCHED_CORE,
    reason="needs a Hermes core with SessionStore.unlink_route (see README)",
)


# ── isolation: never the live Hermes home, never a credential ─────────────────────────────────────────────────

@pytest.fixture
def home(tmp_path, monkeypatch):
    for name in list(os.environ):
        if (any(part in name.upper() for part in _SECRETISH) or name.startswith(("MATRIX_", "GATEWAY_"))
                or name.startswith("HERMES_")):
            monkeypatch.delenv(name, raising=False)
    home = tmp_path / "hermes_home"
    for sub in ("sessions", "cron"):
        (home / sub).mkdir(parents=True)
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HOME", str(tmp_path / "user"))
    import hermes_constants
    import hermes_state

    monkeypatch.setattr(hermes_constants, "get_hermes_home", lambda: home)
    monkeypatch.setattr(hermes_constants, "_PINNED_PROCESS_HERMES_HOME", None, raising=False)
    monkeypatch.setattr(hermes_state, "DEFAULT_DB_PATH", home / "state.db")
    return home


@pytest.fixture
def store(home):
    from gateway.config import GatewayConfig
    from gateway.session import SessionStore

    return SessionStore(sessions_dir=home / "sessions", config=GatewayConfig())


def _matrix():
    from gateway.config import Platform

    return Platform.MATRIX


def _source(chat=ROOM, user=OWNER, thread=None, chat_type="dm", platform=None, profile=None):
    from gateway.session import SessionSource

    return SessionSource(platform=platform or _matrix(), chat_id=chat, chat_type=chat_type, user_id=user,
                         user_name="Synthetic", thread_id=thread, profile=profile)


def _authority(store, runner):
    """The REAL pinned ``SessionAuthority`` over the store's real SessionDB, with a real runtime epoch: what the
    gateway bootstrap installs as ``runner.session_authority`` and what the canonical delete runs through."""
    import hermes_state_runtime as rt
    from gateway.session_authority import SessionAuthority

    db = store._db_for_key("agent:main:matrix:dm:" + ROOM)
    epoch = rt.begin_runtime_epoch(db, instance_id="leave-test")
    return SessionAuthority(runner, profile_id="default", instance_id="leave-test", db=db, epoch=epoch)


class Adapter:
    """What a ``register_platform_handler`` factory receives as ``adapter``: read-only use only. Its runner carries
    the real store and a real pinned session authority (as the gateway bootstrap installs one)."""

    def __init__(self, store, *, profile=None, home_room=None, authority=True):
        self.gateway_runner = SimpleNamespace(session_store=store, _running_agents={}, _draining=False)
        if authority:
            self.gateway_runner.session_authority = _authority(store, self.gateway_runner)
        self.config = SimpleNamespace(home_channel=SimpleNamespace(chat_id=home_room) if home_room else None)
        self.profile = profile

    def build_source(self, chat_id, chat_name=None, chat_type="dm", user_id=None, user_name=None, thread_id=None,
                     **_kw):
        return _source(chat=chat_id, user=user_id, thread=thread_id, chat_type=chat_type, profile=self.profile)


def _member(room, user, membership, event_id=None):
    return {"type": "m.room.member", "room_id": room, "state_key": user, "sender": user,
            "event_id": event_id or f"$member-{user}-{membership}", "content": {"membership": membership}}


class Homeserver:
    """whoami, one event by id, the room state at an event (``/context``), the current roster (``/members``),
    and the bot's own ``/leave`` and ``/forget`` POST endpoints.

    By default every room is a genuine owner+bot DM that the owner has just left with ``LEAVE``: before the leave
    exactly the owner and the bot were joined; now only the bot is, and the owner's current member event is LEAVE."""

    def __init__(self):
        self.events: dict[str, dict] = {}
        self.membership: dict[tuple[str, str], str] = {(ROOM, OWNER): "leave", (MAIN, OWNER): "leave",
                                                       (OTHER, OWNER): "leave"}
        self.owner_event: dict[str, str] = {}  # room -> the owner's current member event id (default: LEAVE)
        self.others_now: dict[str, dict[str, str]] = {}  # room -> other user -> current membership
        self.others_before: dict[str, dict[str, str]] = {}  # room -> other user -> membership at the leave
        self.bot_before = self.bot_now = "join"
        self.encryption: dict[str, str | None] = {}  # room -> m.room.encryption algorithm (default: ROOM_ENCRYPTION)
        self.join_rules: dict[str, str | None] = {}  # room -> m.room.join_rules join_rule (default: "invite")
        self.context_style = "before"  # whether /context's state is the state before or after the event
        self.overrides: dict[str, Any] = {}  # path -> request -> response
        self.requests: list[tuple[str, str]] = []
        self.whoami = BOT
        self.then: dict[tuple[str, str], list[str]] = {}  # memberships served after the first answer, in order

    def _owner_now(self, room):
        membership = self.membership.get((room, OWNER))
        if self.then.get((room, OWNER)):
            membership = self.membership[(room, OWNER)] = self.then[(room, OWNER)].pop(0)
        return membership

    async def handler(self, request: httpx.Request) -> httpx.Response:
        path = unquote(request.url.path)
        self.requests.append((request.method, path))
        assert request.headers["Authorization"] == "Bearer synthetic-bot-token"
        if path in self.overrides:
            return self.overrides[path](request)
        if request.method == "POST":
            assert path.startswith("/_matrix/client/v3/rooms/") and path.endswith(("/leave", "/forget")), (
                f"unexpected POST {path}"
            )
            assert json.loads(request.content) == {}
            return httpx.Response(200, json={})
        assert request.method == "GET", f"unexpected method {request.method} {path}"
        if path == "/_matrix/client/v3/account/whoami":
            return httpx.Response(200, json={"user_id": self.whoami})
        if path.startswith("/_matrix/client/v3/rooms/") and path.endswith("/state/m.room.encryption/"):
            room = path.removeprefix("/_matrix/client/v3/rooms/").removesuffix("/state/m.room.encryption/")
            alg = self.encryption.get(room, nr.ROOM_ENCRYPTION)
            return httpx.Response(200, json={"algorithm": alg}) if alg is not None else httpx.Response(404)
        if path.startswith("/_matrix/client/v3/rooms/") and path.endswith("/state/m.room.join_rules/"):
            room = path.removeprefix("/_matrix/client/v3/rooms/").removesuffix("/state/m.room.join_rules/")
            rule = self.join_rules.get(room, "invite")
            return httpx.Response(200, json={"join_rule": rule}) if rule is not None else httpx.Response(404)
        for (room, user), membership in self.membership.items():
            if path == f"/_matrix/client/v3/rooms/{room}/state/m.room.member/{user}":
                membership = self._owner_now(room)
                return httpx.Response(200, json={"membership": membership}) if membership else httpx.Response(404)
            if path == f"/_matrix/client/v3/rooms/{room}/members":
                membership = self._owner_now(room)
                chunk = [_member(room, BOT, self.bot_now)]
                if membership:
                    owner_event = self.owner_event.get(room, LEAVE if membership == "leave" else "$owner-back")
                    chunk.append(_member(room, OWNER, membership, owner_event))
                chunk += [_member(room, other, m) for other, m in self.others_now.get(room, {}).items()]
                return httpx.Response(200, json={"chunk": chunk})
        for event_id, event in self.events.items():
            room = path.removeprefix("/_matrix/client/v3/rooms/").split("/", 1)[0]
            if path.endswith(f"/event/{event_id}") and event.get("room_id") == room:
                return httpx.Response(200, json=event)
            if path.endswith(f"/context/{event_id}") and event.get("room_id") == room:
                assert request.url.params.get("limit") == "0"
                owner = (_member(room, OWNER, "leave", event_id) if self.context_style == "after"
                         else _member(room, OWNER, "join", "$owner-joined"))
                state = [{"type": "m.room.create", "state_key": "", "content": {}}, owner,
                         _member(room, BOT, self.bot_before)]
                state += [_member(room, other, m) for other, m in self.others_before.get(room, {}).items()]
                return httpx.Response(200, json={"event": event, "state": state, "events_before": [],
                                                 "events_after": []})
        return httpx.Response(404, json={"errcode": "M_NOT_FOUND"})


def _leave(event_id=LEAVE, room=ROOM, user=OWNER, sender=None, membership="leave", prev="join", age=1.0, **extra):
    event = {"type": "m.room.member", "room_id": room, "event_id": event_id, "sender": sender or user,
             "state_key": user, "content": {"membership": membership},
             "origin_server_ts": int((time.time() - age) * 1000)}
    if prev is not None:
        event["unsigned"] = {"prev_content": {"membership": prev}}
    event.update(extra)
    return event


def _watcher(hs, tmp_path, secrets=SECRETS):
    def rooms(scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver,
                                                       transport=httpx.MockTransport(hs.handler)))
    return rl.LeaveWatcher(lambda: tmp_path / "leave.db", get_secret=secrets.get, rooms=rooms, settle_s=0)


def _deliver(watcher, adapter, event, hs=None, *, wired_at=None, confirm=True):
    """Deliver one sync event; with ``confirm`` the homeserver serves the same event back."""
    if hs is not None and confirm:
        hs.events[event["event_id"]] = dict(event)
    wired = time.time() - 60 if wired_at is None else wired_at
    return asyncio.run(watcher.handle(event, adapter, wired_at=wired))


def _alive(store, entry):
    """Untouched: the conversation's row exists AND its route key still names it."""
    db = store._db_for_key(entry.session_key)
    current = store._entries.get(entry.session_key)
    return db.get_session(entry.session_id) is not None and current is not None and current.session_id == entry.session_id


def _unlinked(store, entry):
    """Unlinked, Telegram style: the old conversation's row is still there, open or ended exactly as before, with its
    messages; the route key names nothing, in memory and in the durable routing index; the store's own recovery for
    that key (exact key, then peer tuple) cannot bring the old conversation back; and no placeholder conversation was
    made for the key (no open row carries it without a message)."""
    db = store._db_for_key(entry.session_key)
    origin = entry.origin
    with closing(sqlite3.connect(db.db_path)) as conn:
        empty = conn.execute("SELECT 1 FROM sessions s WHERE s.session_key = ? AND s.ended_at IS NULL AND NOT EXISTS"
                             " (SELECT 1 FROM messages m WHERE m.session_id = s.id)", (entry.session_key,)).fetchone()
    recovered = db.find_latest_gateway_session_for_peer(
        source="matrix", session_key=entry.session_key, user_id=origin.user_id, chat_id=origin.chat_id,
        chat_type=origin.chat_type, thread_id=origin.thread_id)
    return (db.get_session(entry.session_id) is not None and bool(db.get_messages(entry.session_id))
            and entry.session_key not in store._entries
            and entry.session_key not in db.load_gateway_routing_entries(scope=store._routing_scope())
            and recovered is None and empty is None)


def _routed(store, entry):
    return any(e.session_id == entry.session_id for e in store.list_sessions())


def _rows(tmp_path):
    path = tmp_path / "leave.db"
    if not path.exists():
        return []
    with closing(sqlite3.connect(path)) as db:
        return db.execute("SELECT * FROM leave").fetchall()


@pytest.fixture
def sessions(store):
    """The owner's room conversation (and one of its threads) plus everything that must survive."""
    made = {
        "room": store.get_or_create_session(_source()),
        "thread": store.get_or_create_session(_source(thread="$thread-root")),
        "other_room": store.get_or_create_session(_source(chat=OTHER)),
        "main": store.get_or_create_session(_source(chat=MAIN)),
        "guest_here": store.get_or_create_session(_source(chat=OTHER, user=GUEST, chat_type="group")),
        "telegram_same_id": store.get_or_create_session(_source(platform=__import__(
            "gateway.config", fromlist=["Platform"]).Platform.TELEGRAM)),
    }
    for entry in made.values():
        db = store._db_for_key(entry.session_key)
        db.append_message(entry.session_id, "user", "synthetic text")
    return made


# ── what counts as the owner leaving ─────────────────────────────────────────────────────────────────────────

def test_only_a_voluntary_join_to_leave_by_the_owner_counts():
    assert rl.owner_self_leave(_leave(), OWNER)


@pytest.mark.parametrize("event", [
    _leave(membership="invite", prev=None),  # an invite
    _leave(membership="join", prev="invite"),  # a join
    _leave(membership="join", prev="join"),  # a profile change
    _leave(prev="invite"),  # a rejected invite
    _leave(prev="leave"),  # leave over leave
    _leave(prev="ban"),  # an unban
    _leave(prev=None),  # no previous membership: unconfirmable
    _leave(sender=BOT),  # a kick by the bot
    _leave(sender=GUEST),  # a kick by someone else
    _leave(membership="ban"),  # a ban
    _leave(user=GUEST),  # another member leaving
    _leave(user=BOT),  # the bot leaving
    _leave(type="m.room.message"),
    _leave(event_id="not-an-event"), _leave(room="#alias:example.invalid"),
    {"type": "m.room.member"}, {}, None, "text",
])
def test_anything_else_is_not_an_owner_departure(event):
    assert not rl.owner_self_leave(event, OWNER)


# ── the deletion ───────────────────────────────────────────────────────────────────────────────────────────────

@NEEDS_PATCHED_CORE
def test_the_owner_leaving_deletes_that_rooms_conversation_and_its_threads_only(tmp_path, store, sessions):
    hs = Homeserver()
    outcome = _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs)
    assert outcome == "unbound"
    for name in ("room", "thread"):
        assert _unlinked(store, sessions[name]) and not _routed(store, sessions[name]), name
    for name in ("other_room", "main", "guest_here", "telegram_same_id"):
        assert _alive(store, sessions[name]) and _routed(store, sessions[name]), name
    assert [(m, p) for m, p in hs.requests if m != "GET"] == [
        ("POST", f"/_matrix/client/v3/rooms/{ROOM}/leave"),
        ("POST", f"/_matrix/client/v3/rooms/{ROOM}/forget"),
    ]


@NEEDS_PATCHED_CORE
def test_the_next_message_in_the_room_starts_a_fresh_conversation(tmp_path, store, sessions):
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    again = store.get_or_create_session(_source())
    assert again.session_id != sessions["room"].session_id  # never the deleted conversation resurrected


@NEEDS_PATCHED_CORE
def test_a_replayed_departure_acts_once(tmp_path, store, sessions):
    hs = Homeserver()
    watcher, adapter = _watcher(hs, tmp_path), Adapter(store)
    assert _deliver(watcher, adapter, _leave(), hs) == "unbound"
    fresh = store.get_or_create_session(_source())  # the owner came back and talked again
    seen = len(hs.requests)
    assert _deliver(watcher, adapter, _leave(), hs) == "replayed"
    assert len(hs.requests) == seen and _alive(store, fresh)


@pytest.mark.parametrize("event", [
    _leave(membership="invite", prev=None), _leave(sender=GUEST), _leave(membership="ban"), _leave(user=GUEST),
    _leave(prev="invite"), _leave(user=BOT),
])
def test_invites_kicks_bans_and_other_members_touch_nothing_and_ask_nothing(tmp_path, store, sessions, event):
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), event, hs) == "ignored"
    assert hs.requests == [] and _rows(tmp_path) == []
    assert all(_alive(store, entry) for entry in sessions.values())


@pytest.mark.parametrize(("age", "wired_offset"), [
    (rl.LEAVE_MAX_AGE_S + 5, -3600),  # older than the window
    (120.0, -30.0),  # before this process started watching (a historical departure)
    (-rl.FUTURE_SKEW_S - 30, -60),  # from the future
])
def test_stale_or_historical_departures_are_never_acted_on(tmp_path, store, sessions, age, wired_offset):
    hs = Homeserver()
    outcome = _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(age=age), hs, wired_at=time.time() + wired_offset)
    assert outcome == "stale" and hs.requests == []
    assert all(_alive(store, entry) for entry in sessions.values())


@pytest.mark.parametrize("server", [
    None,  # the homeserver does not know the event
    _leave(sender=GUEST),  # the server says it was a kick
    _leave(membership="join"),  # the server says it was a join
    _leave(prev="invite"),  # the server says it was a rejected invite
    _leave(prev=None),  # no previous membership on the server copy
    _leave(user=GUEST),  # someone else's membership
])
def test_a_departure_the_homeserver_does_not_confirm_deletes_nothing(tmp_path, store, sessions, server):
    hs = Homeserver()
    if server is not None:
        hs.events[LEAVE] = server
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs, confirm=False) == "unconfirmed"
    assert all(_alive(store, entry) for entry in sessions.values())


@NEEDS_PATCHED_CORE
def test_a_previous_membership_is_confirmed_through_the_replaced_state_event(tmp_path, store, sessions):
    hs = Homeserver()
    server = _leave(prev=None)
    server["unsigned"] = {"replaces_state": "$joined-before"}
    hs.events[LEAVE] = server
    hs.events["$joined-before"] = _leave(event_id="$joined-before", membership="join", prev=None)
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs, confirm=False) == "unbound"
    assert _unlinked(store, sessions["room"])


@pytest.mark.parametrize(("current", "outcome"), [("join", "rejoined"), ("invite", "rejoined"),
                                                 (None, "unconfirmed")])  # no member state at all: unknown
def test_an_owner_who_is_back_in_the_room_keeps_the_conversation(tmp_path, store, sessions, current, outcome):
    hs = Homeserver()
    hs.membership[(ROOM, OWNER)] = current
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == outcome
    assert all(_alive(store, entry) for entry in sessions.values())


def test_a_rejoin_between_the_first_look_and_the_delete_keeps_the_conversation(tmp_path, store, sessions):
    hs = Homeserver()
    hs.then[(ROOM, OWNER)] = ["leave", "join"]  # first look: still gone; the look just before deleting: back
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "rejoined"
    assert all(_alive(store, entry) for entry in sessions.values())


def test_a_bot_session_that_is_the_owner_confirms_nothing(tmp_path, store, sessions):
    hs = Homeserver()
    hs.whoami = OWNER
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unconfirmed"
    assert all(_alive(store, entry) for entry in sessions.values())


def test_without_the_owner_scope_nothing_happens(tmp_path, store, sessions):
    hs = Homeserver()
    secrets = SECRETS | {"MATRIX_ALLOWED_USERS": f"{OWNER},{GUEST}"}
    assert _deliver(_watcher(hs, tmp_path, secrets), Adapter(store), _leave(), hs) == "ignored"
    assert hs.requests == [] and all(_alive(store, entry) for entry in sessions.values())


# ── protected routes: never deleted, never retargeted ───────────────────────────────────────────────────────

def test_leaving_the_main_room_keeps_its_conversation(tmp_path, store, sessions):
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(room=MAIN), hs) == "protected"
    assert all(_alive(store, entry) for entry in sessions.values())


@pytest.mark.parametrize("how", ["env", "adapter"])
def test_leaving_the_home_room_keeps_its_conversation(tmp_path, store, sessions, how):
    hs = Homeserver()
    secrets = SECRETS | ({"MATRIX_HOME_ROOM": ROOM} if how == "env" else {})
    adapter = Adapter(store, home_room=ROOM if how == "adapter" else None)
    assert _deliver(_watcher(hs, tmp_path, secrets), adapter, _leave(), hs) == "protected"
    assert all(_alive(store, entry) for entry in sessions.values())


@pytest.mark.parametrize("where", ["config-room", "config-session", "cron-room", "cron-session"])
def test_a_room_or_conversation_named_by_operator_config_or_cron_is_kept(tmp_path, home, store, sessions, where):
    hs = Homeserver()
    named = ROOM if where.endswith("room") else sessions["thread"].session_id
    if where.startswith("config"):
        (home / "config.yaml").write_text(f"plugins:\n  entries:\n    some-plugin:\n      route: '{named}'\n")
    else:
        (home / "cron" / "jobs.json").write_text(json.dumps({"jobs": [{"id": "j1", "origin": {"chat_id": named}}]}))
    outcome = _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs)
    assert outcome == "protected"
    assert all(_alive(store, entry) for entry in sessions.values())  # nothing retargeted, nothing deleted


def test_an_unreadable_operator_config_fails_closed(tmp_path, home, store, sessions):
    hs = Homeserver()
    (home / "config.yaml").mkdir()  # exists, but cannot be read as a file
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "protected"
    assert all(_alive(store, entry) for entry in sessions.values())


@NEEDS_PATCHED_CORE
def test_a_conversation_also_routed_from_elsewhere_is_kept(tmp_path, store, sessions):
    """(Superseded: was ``partial`` with the room conversation deleted.) Another route naming the identical session id
    keeps naming it; only this room's exact route keys are released; no row changes."""
    from dataclasses import replace

    hs = Homeserver()
    shared = sessions["thread"]
    key = "agent:main:matrix:dm:!elsewhere:example.invalid"
    store._entries[key] = replace(shared, session_key=key, origin=_source(chat="!elsewhere:example.invalid"))
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    assert _unlinked(store, sessions["room"]) and _unlinked(store, shared)
    assert store._entries[key].session_id == shared.session_id


@NEEDS_PATCHED_CORE
def test_a_conversation_with_a_running_turn_is_kept(tmp_path, store, sessions):
    hs = Homeserver()
    adapter = Adapter(store)
    adapter.gateway_runner._running_agents[sessions["room"].session_key] = object()
    assert _deliver(_watcher(hs, tmp_path), adapter, _leave(), hs) == "partial"
    assert _alive(store, sessions["room"]) and _unlinked(store, sessions["thread"])


def test_another_profiles_route_for_the_same_room_is_kept(tmp_path, store, sessions):
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store, profile="work"), _leave(), hs) == "nothing"
    assert all(_alive(store, entry) for entry in sessions.values())


@NEEDS_PATCHED_CORE
@pytest.mark.parametrize("key", ["agent:work:matrix:dm:" + ROOM, "agent:main:matrix:group:" + ROOM,
                                 f"agent:main:matrix:dm:{ROOM}:$not-its-thread"])
def test_an_entry_whose_key_is_not_the_rooms_own_route_is_kept(tmp_path, store, sessions, key):
    from dataclasses import replace

    hs = Homeserver()
    odd = sessions["other_room"]
    store._entries.pop(odd.session_key)  # the owner's origin in this room, under a key the store never routes it to
    store._entries[key] = replace(odd, session_key=key, origin=_source())
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    assert store._entries[key].session_id == odd.session_id and store._db_for_key(key).get_session(odd.session_id)


def test_no_gateway_runner_deletes_nothing(tmp_path, store, sessions):
    hs = Homeserver()
    adapter = Adapter(store)
    adapter.gateway_runner = None
    assert _deliver(_watcher(hs, tmp_path), adapter, _leave(), hs) == "unrouted"
    assert all(_alive(store, entry) for entry in sessions.values())


def test_a_room_with_no_owner_conversation_is_nothing(tmp_path, store):
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "nothing"


@NEEDS_PATCHED_CORE
def test_the_ledger_and_logs_carry_no_ids(tmp_path, store, sessions, caplog):
    hs = Homeserver()
    with caplog.at_level(logging.DEBUG):
        assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    ours = [record.getMessage() for record in caplog.records if record.name.startswith("matrix_utils")]
    assert ours  # the outcome is logged (core's own delete log is core's business)
    text = "\n".join(ours) + repr(_rows(tmp_path))
    for secret in (OWNER, ROOM, LEAVE, sessions["room"].session_id, "synthetic-bot-token"):
        assert secret not in text
    assert [row[1] for row in _rows(tmp_path)] == ["unbound"]


def test_any_failure_is_contained_and_deletes_nothing(tmp_path, store, sessions):
    hs = Homeserver()

    def boom(scope):
        raise RuntimeError("synthetic")
    watcher = rl.LeaveWatcher(lambda: tmp_path / "leave.db", get_secret=SECRETS.get, rooms=boom, settle_s=0)
    assert _deliver(watcher, Adapter(store), _leave(), hs) == "error"
    assert all(_alive(store, entry) for entry in sessions.values())


# ── wiring through the supported platform-handler seam ──────────────────────────────────────────────────────

class NativeClient:
    def __init__(self):
        self.handlers = []

    def add_event_handler(self, event_type, handler, wait_sync=False):
        self.handlers.append((event_type, handler, wait_sync))


@NEEDS_PATCHED_CORE
def test_the_factory_watches_member_events_from_wiring_time(tmp_path, store, sessions):
    from mautrix.types import EventType, StateEvent

    hs = Homeserver()
    watcher = _watcher(hs, tmp_path)
    native, adapter = NativeClient(), Adapter(store)
    watcher.factory(native, adapter)
    [(event_type, handler, _wait)] = native.handlers
    assert event_type == EventType.ROOM_MEMBER
    event = _leave()
    hs.events[LEAVE] = dict(event)

    async def deliver():
        await handler(StateEvent.deserialize(dict(event)))  # what mautrix hands a ROOM_MEMBER handler
        await watcher.drain()
    asyncio.run(deliver())
    assert _unlinked(store, sessions["room"]) and _alive(store, sessions["other_room"])


def test_a_departure_from_before_wiring_is_historical(tmp_path, store, sessions):
    from mautrix.types import StateEvent

    hs = Homeserver()
    watcher = _watcher(hs, tmp_path)
    native = NativeClient()
    watcher.factory(native, Adapter(store))
    event = _leave(age=rl.WIRING_GRACE_S + 30)
    hs.events[LEAVE] = dict(event)

    async def deliver():
        await native.handlers[0][1](StateEvent.deserialize(dict(event)))
        await watcher.drain()
    asyncio.run(deliver())
    assert hs.requests == [] and all(_alive(store, entry) for entry in sessions.values())


@NEEDS_PATCHED_CORE
def test_the_real_base_adapter_and_a_real_runner_derive_the_same_route(tmp_path, store, sessions):
    """The production pieces: ``BasePlatformAdapter.build_source`` (the Matrix adapter does not override it) on a
    bare real ``GatewayRunner`` (the pinned tests/gateway ``object.__new__`` pattern) holding the real store."""
    from gateway.config import GatewayConfig, PlatformConfig
    from gateway.platforms.base import BasePlatformAdapter
    from gateway.run import GatewayRunner

    runner = object.__new__(GatewayRunner)
    runner.config = GatewayConfig(platforms={_matrix(): PlatformConfig(enabled=True, token="synthetic")})
    runner.session_store = store
    runner._running_agents = {}
    runner._draining = False
    runner.session_authority = _authority(store, runner)
    class MatrixLike:  # weak-referenceable, as the real adapter is (build_source keeps a weakref to it)
        platform, gateway_runner, _owner_profile = _matrix(), runner, None
        config = PlatformConfig(enabled=True, token="synthetic")
        build_source = BasePlatformAdapter.build_source

    adapter = MatrixLike()
    assert {e.session_key for e in rl.room_targets(store, adapter, ROOM, OWNER)} == {
        sessions["room"].session_key, sessions["thread"].session_key}
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), adapter, _leave(), hs) == "unbound"
    assert _unlinked(store, sessions["room"]) and _alive(store, sessions["other_room"])


# ── DM-only: cleanup needs a positively verified prior owner+bot DM and a corroborating current view ────────────

PEER_BOT = "@peer-bot:example.invalid"
SHARED = "!shared:example.invalid"
MULTI = SECRETS | {"MATRIX_ALLOWED_ROOMS": f"{MAIN},{SHARED}"}


@NEEDS_PATCHED_CORE
@pytest.mark.parametrize("style", ["before", "after"])  # either reading of "the state at the event" is accepted
def test_a_verified_owner_bot_dm_is_cleaned_with_either_context_state_reading(tmp_path, store, sessions, style):
    hs = Homeserver()
    hs.context_style = style
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    assert _unlinked(store, sessions["room"]) and _unlinked(store, sessions["thread"])
    assert ("GET", f"/_matrix/client/v3/rooms/{ROOM}/context/{LEAVE}") in hs.requests
    assert sum(path == f"/_matrix/client/v3/rooms/{ROOM}/members" for _, path in hs.requests) == 3  # first, pre-unlink, pre-leave


@pytest.mark.parametrize("before", [
    {GUEST: "join"},  # it was a group when the owner left
    {PEER_BOT: "join"},  # another bot was in it: a bot member is not the owner
    {GUEST: "invite"},  # someone was invited
    {GUEST: "knock"},  # someone was knocking
])
def test_a_room_that_was_not_exactly_an_owner_bot_dm_when_the_owner_left_is_never_cleaned(
        tmp_path, store, sessions, before):
    hs = Homeserver()
    hs.others_before[ROOM] = before
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "not-dm"
    assert all(_alive(store, entry) for entry in sessions.values())


def test_the_bot_being_alone_now_does_not_make_a_former_group_a_dm(tmp_path, store, sessions):
    """The guest left too (before or concurrently): now only the bot remains, but at the owner's leave the room
    was a group. Nothing is inferred from "the bot is alone after the leave"."""
    hs = Homeserver()
    hs.others_before[ROOM] = {GUEST: "join"}
    hs.others_now[ROOM] = {GUEST: "leave"}
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "not-dm"
    assert all(_alive(store, entry) for entry in sessions.values())


@NEEDS_PATCHED_CORE
def test_former_members_who_had_already_left_do_not_block_a_real_dm(tmp_path, store, sessions):
    hs = Homeserver()
    hs.others_before[ROOM] = {GUEST: "leave", PEER_BOT: "ban"}
    hs.others_now[ROOM] = {GUEST: "leave", PEER_BOT: "ban"}
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"


@pytest.mark.parametrize("trouble", ["404", "500", "not-json", "no-state", "state-not-a-list", "duplicate-owner",
                                     "duplicate-guest",
                                     "other-event", "bot-not-joined", "bot-missing", "owner-missing",
                                     "owner-other-leave"])
def test_unknown_or_malformed_prior_evidence_refuses_the_cleanup(tmp_path, store, sessions, trouble):
    hs = Homeserver()
    path = f"/_matrix/client/v3/rooms/{ROOM}/context/{LEAVE}"
    base = {"event": _leave(), "events_before": [], "events_after": []}
    pair = [_member(ROOM, OWNER, "join"), _member(ROOM, BOT, "join")]
    answers = {
        "404": httpx.Response(404), "500": httpx.Response(500), "not-json": httpx.Response(200, content=b"<html>"),
        "no-state": httpx.Response(200, json=base),
        "state-not-a-list": httpx.Response(200, json=base | {"state": {"x": 1}}),
        "duplicate-owner": httpx.Response(200, json=base | {"state": pair + [_member(ROOM, OWNER, "leave")]}),
        "duplicate-guest": httpx.Response(200, json=base | {"state": pair + [_member(ROOM, GUEST, "join"),
                                                                            _member(ROOM, GUEST, "leave")]}),
        "other-event": httpx.Response(200, json=base | {"event": _leave(event_id="$other"), "state": pair}),
        "bot-not-joined": httpx.Response(200, json=base | {"state": [pair[0], _member(ROOM, BOT, "leave")]}),
        "bot-missing": httpx.Response(200, json=base | {"state": [pair[0]]}),
        "owner-missing": httpx.Response(200, json=base | {"state": [pair[1]]}),
        "owner-other-leave": httpx.Response(200, json=base | {"state": [_member(ROOM, OWNER, "leave", "$x"), pair[1]]}),
    }
    hs.overrides[path] = lambda request: answers[trouble]
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) in {"not-dm", "error"}
    assert all(_alive(store, entry) for entry in sessions.values())


@pytest.mark.parametrize(("now", "outcome"), [
    ({"others": {GUEST: "join"}}, "not-dm"),  # someone joined since: the current view does not corroborate
    ({"others": {GUEST: "invite"}}, "not-dm"),
    ({"bot": "leave"}, "not-dm"),  # the bot is not in it any more
    ({"owner_event": "$left-again"}, "rejoined"),  # rejoined and left again: that is another departure
    ({"members": httpx.Response(500)}, "error"),
    ({"members": httpx.Response(200, json={"chunk": "x"})}, "unconfirmed"),
])
def test_a_current_view_that_does_not_corroborate_refuses_the_cleanup(tmp_path, store, sessions, now, outcome):
    hs = Homeserver()
    hs.others_now[ROOM] = now.get("others", {})
    hs.bot_now = now.get("bot", "join")
    if "owner_event" in now:
        hs.owner_event[ROOM] = now["owner_event"]
    if "members" in now:
        hs.overrides[f"/_matrix/client/v3/rooms/{ROOM}/members"] = lambda request: now["members"]
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == outcome
    assert all(_alive(store, entry) for entry in sessions.values())


def test_someone_joining_between_the_first_look_and_the_delete_keeps_everything(tmp_path, store, sessions):
    hs = Homeserver()
    real = hs.handler
    looks = []

    async def handler(request):
        if unquote(request.url.path) == f"/_matrix/client/v3/rooms/{ROOM}/members":
            looks.append(1)
            if len(looks) == 2:
                hs.others_now[ROOM] = {GUEST: "join"}
        return await real(request)

    def rooms(scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver, transport=httpx.MockTransport(handler)))
    watcher = rl.LeaveWatcher(lambda: tmp_path / "leave.db", get_secret=SECRETS.get, rooms=rooms, settle_s=0)
    assert _deliver(watcher, Adapter(store), _leave(), hs) == "not-dm" and len(looks) == 2
    assert all(_alive(store, entry) for entry in sessions.values())


@NEEDS_PATCHED_CORE
def test_a_group_typed_owner_route_in_the_same_room_is_never_deleted(tmp_path, store, sessions):
    """The room was a group once (a group-typed route of the owner exists); now it was a DM when the owner left.
    Only the DM-typed routes go; the group history stays."""
    group = store.get_or_create_session(_source(chat_type="group"))
    store._db_for_key(group.session_key).append_message(group.session_id, "user", "group-era text")
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    assert _unlinked(store, sessions["room"]) and _alive(store, group) and _routed(store, group)
    assert _posts(hs) == []  # the group-typed route still binds this room, so the bot must not leave


@pytest.mark.parametrize("room", [MAIN, SHARED])
def test_every_allowed_room_stays_protected_with_a_multi_room_allowlist(tmp_path, store, room):
    entry = store.get_or_create_session(_source(chat=room))
    store._db_for_key(entry.session_key).append_message(entry.session_id, "user", "synthetic")
    hs = Homeserver()
    hs.membership[(room, OWNER)] = "leave"
    outcome = _deliver(_watcher(hs, tmp_path, MULTI), Adapter(store), _leave(room=room), hs)
    assert outcome == "protected" and _alive(store, entry)


def test_a_shared_chat_room_departure_deletes_nothing_even_if_unprotected(tmp_path, store):
    """A Shared Chat room that is not (or no longer) allowlisted: guests were in it, so it was never the owner's DM."""
    entry = store.get_or_create_session(_source(chat=SHARED))  # even a dm-typed route (a stale classification)
    store._db_for_key(entry.session_key).append_message(entry.session_id, "user", "synthetic")
    hs = Homeserver()
    hs.membership[(SHARED, OWNER)] = "leave"
    hs.others_before[SHARED] = {GUEST: "join", PEER_BOT: "join"}
    hs.others_now[SHARED] = {GUEST: "join", PEER_BOT: "join"}
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(room=SHARED), hs) == "not-dm"
    assert _alive(store, entry)


@NEEDS_PATCHED_CORE
def test_a_multi_room_allowlist_does_not_turn_the_cleanup_off(tmp_path, store, sessions):
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path, MULTI), Adapter(store), _leave(), hs) == "unbound"


# ── correction pass: F3 (explicit Shared Chat opt-in), F4 (unknown membership values), F5/F6 (final recheck) ──

def _policy(*rooms):
    return {"plugins": {"entries": {"matrix-shared-chat": {"settings": {"policy": {
        "owner": OWNER, "rooms": {room: {"guests": []} for room in rooms}}}}}}}


def test_f3_leaving_a_guest_empty_shared_chat_room_deletes_nothing_and_asks_nothing(tmp_path, store, sessions,
                                                                                   monkeypatch):
    """Every guest had left, so at the owner's leave the room was exactly owner + bot (the prior-DM proof would
    pass) and its routes are DM-typed; it is still an explicit Shared Chat room, so it is never cleaned."""
    monkeypatch.setattr(nr, "_load_config", lambda: _policy(ROOM), raising=False)
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "shared"
    assert all(_alive(store, entry) for entry in sessions.values())
    assert hs.requests == []


def test_f3_an_unknown_shared_chat_opt_in_deletes_nothing(tmp_path, store, sessions, monkeypatch):
    monkeypatch.setattr(nr, "_load_config", lambda: {"plugins": {"entries": {"matrix-shared-chat": {
        "settings": {"policy": ["broken"]}}}}}, raising=False)
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "shared"
    assert all(_alive(store, entry) for entry in sessions.values()) and hs.requests == []


@NEEDS_PATCHED_CORE
def test_f3_a_shared_chat_policy_for_another_room_leaves_the_real_dm_cleanup_intact(tmp_path, store, sessions,
                                                                                   monkeypatch):
    monkeypatch.setattr(nr, "_load_config", lambda: _policy(OTHER), raising=False)
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"


def test_f5_an_opt_in_that_appears_before_the_final_look_keeps_everything(tmp_path, store, sessions, monkeypatch):
    """The final recheck (just before deleting) re-reads the Shared Chat opt-in as well as the live roster."""
    reads = []

    def config():
        reads.append(1)
        return _policy(ROOM) if len(reads) >= 2 else {}

    monkeypatch.setattr(nr, "_load_config", config, raising=False)
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "shared"
    assert all(_alive(store, entry) for entry in sessions.values())
    assert len(reads) >= 2


@NEEDS_PATCHED_CORE
def test_f5_the_final_roster_recheck_is_still_made_just_before_deleting(tmp_path, store, sessions):
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    members = [path for _method, path in hs.requests if path.endswith(f"/rooms/{ROOM}/members")]
    assert len(members) == 3  # first look, pre-unlink look, and pre-leave look


@pytest.mark.parametrize("membership", ["joined", "JOIN", "foo", "", "leave "])
def test_f4_an_unknown_membership_in_the_prior_state_refuses_the_cleanup(tmp_path, store, sessions, membership):
    hs = Homeserver()
    hs.others_before[ROOM] = {GUEST: membership}
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "not-dm"
    assert all(_alive(store, entry) for entry in sessions.values())


@pytest.mark.parametrize("membership", ["joined", "JOIN", "foo", "", "ban "])
def test_f4_an_unknown_membership_in_the_current_view_refuses_the_cleanup(tmp_path, store, sessions, membership):
    hs = Homeserver()
    hs.others_now[ROOM] = {GUEST: membership}
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unconfirmed"
    assert all(_alive(store, entry) for entry in sessions.values())


def test_f4_an_unknown_membership_appearing_at_the_final_look_keeps_everything(tmp_path, store, sessions):
    hs = Homeserver()
    real = hs.handler
    looks = []

    async def handler(request):
        if unquote(request.url.path) == f"/_matrix/client/v3/rooms/{ROOM}/members":
            looks.append(1)
            if len(looks) == 2:
                hs.others_now[ROOM] = {GUEST: "joined"}
        return await real(request)

    def rooms(scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver, transport=httpx.MockTransport(handler)))
    watcher = rl.LeaveWatcher(lambda: tmp_path / "leave.db", get_secret=SECRETS.get, rooms=rooms, settle_s=0)
    assert _deliver(watcher, Adapter(store), _leave(), hs) == "unconfirmed" and len(looks) == 2
    assert all(_alive(store, entry) for entry in sessions.values())


@NEEDS_PATCHED_CORE
@pytest.mark.parametrize("third", ["leave", "ban"])
def test_f4_known_inactive_history_still_does_not_block_a_real_dm(tmp_path, store, sessions, third):
    hs = Homeserver()
    hs.others_before[ROOM] = {GUEST: third}
    hs.others_now[ROOM] = {GUEST: third}
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"


# ── U: Telegram deleted-topic parity. The exact route binding is the mutation; every stored row stays. ─────────
# Pinned reference: ``TelegramAdapter._prune_stale_dm_topic_binding`` -> ``SessionDB.delete_telegram_topic_binding``
# deletes ONE ``telegram_dm_topic_bindings`` row (profile, chat, thread), best-effort, and never touches ``sessions`` or
# ``messages``. Matrix has no binding table: the binding is the route index entry. Unlike a deleted Telegram topic, a
# Matrix room id survives a leave and the owner can come back to it, so each route key is unlinked via the patched
# core's ``SessionStore.unlink_route`` (dropping the routing row and writing a durable per-key recovery barrier in one
# transaction, with no placeholder conversation), not merely popped: a popped key without a barrier would be re-adopted
# from the old open row by ``_route_recover`` (``_PEER_BY_KEY_SQL``).

GROUP = "!grp:example.invalid"
_GROUP_TEXT = "said in the group"
THREAD = "$thread-root"


def _db(store):
    return store._db_for_key("agent:main:matrix:dm:" + ROOM)


def _dump(store):
    with closing(sqlite3.connect(_db(store).db_path)) as conn:
        rows = {row[0]: row for row in conn.execute("SELECT * FROM sessions ORDER BY id")}
        messages = conn.execute("SELECT * FROM messages ORDER BY id").fetchall()
    return rows, messages


def _files(home):
    return {p.relative_to(home).as_posix(): p.read_bytes() for p in (home / "sessions").rglob("*")
            if p.is_file() and p.name != "sessions.json"}


def _routes(store):
    return {entry.session_key: entry.session_id for entry in store.list_sessions()}


def _texts(store, entry, sid):
    return [m.get("content") for m in store._db_for_key(entry.session_key).get_messages(sid)]


def _group(store):
    return store.get_or_create_session(_source(chat=GROUP, chat_type="group"))


def _reloaded(home):
    from gateway.config import GatewayConfig
    from gateway.session import SessionStore

    return SessionStore(sessions_dir=home / "sessions", config=GatewayConfig())


def test_u_the_pinned_telegram_prune_removes_only_the_binding_row(store):
    """The parity reference itself, on the real pinned SessionDB: the binding goes, the transcript stays."""
    tg = store.get_or_create_session(_source(platform=__import__("gateway.config", fromlist=["P"]).Platform.TELEGRAM,
                                             chat="5550001", user="5550001", thread="77"))
    db = store._db_for_key(tg.session_key)
    db.append_message(tg.session_id, "user", "topic text")
    db.bind_telegram_topic(chat_id="5550001", thread_id="77", user_id="5550001", session_key=tg.session_key,
                           session_id=tg.session_id)
    before = _dump(store)
    assert db.delete_telegram_topic_binding(chat_id="5550001", thread_id="77") == 1
    assert db.get_telegram_topic_binding(chat_id="5550001", thread_id="77") is None
    assert _dump(store) == before and store._entries[tg.session_key].session_id == tg.session_id


@NEEDS_PATCHED_CORE
def test_u_leaving_releases_exactly_the_dm_routes_and_keeps_every_stored_row_and_file(tmp_path, home, store, sessions):
    room, thread = sessions["room"], sessions["thread"]
    db = _db(store)
    db.set_session_title(room.session_id, "Trip planning")
    other_thread = store.get_or_create_session(_source(chat=OTHER, thread="$other-thread"))
    db.append_message(other_thread.session_id, "user", "another room's thread")
    (home / "sessions" / f"{room.session_id}.jsonl").write_text('{"role": "user", "content": "synthetic"}\n')
    rows, messages = _dump(store)
    files, routes = _files(home), _routes(store)
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    after_rows, after_messages = _dump(store)
    assert after_messages == messages  # no message added, removed or changed
    assert {sid: after_rows[sid] for sid in rows} == rows  # every earlier row byte-identical: none ended or relabelled
    released = {room.session_key, thread.session_key}
    assert _routes(store) == {k: v for k, v in routes.items() if k not in released}  # the released keys name nothing
    assert set(after_rows) == set(rows)  # no row created: no placeholder conversation
    for entry in (room, thread):
        assert _unlinked(store, entry)
    assert db.get_session(room.session_id)["title"] == "Trip planning" and _files(home) == files


@NEEDS_PATCHED_CORE
@pytest.mark.parametrize("routing", ["intact", "no-sessions-json"])
def test_u_after_a_process_reload_the_returning_owner_gets_the_fresh_conversation(tmp_path, home, store, sessions,
                                                                                  routing):
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    routes = _routes(store)
    if routing == "no-sessions-json":
        (home / "sessions" / "sessions.json").unlink(missing_ok=True)
    again = _reloaded(home)
    assert _routes(again) == routes  # reloaded: the released keys still name nothing
    for name, thread in (("room", None), ("thread", THREAD)):  # the owner rejoins the same room and writes
        entry = again.get_or_create_session(_source(thread=thread))
        assert entry.session_id != sessions[name].session_id and not _db(again).get_messages(entry.session_id)
        assert _reloaded(home).get_or_create_session(_source(thread=thread)).session_id == entry.session_id
    for name in ("other_room", "main", "guest_here", "telegram_same_id"):
        assert again.get_or_create_session(sessions[name].origin).session_id == sessions[name].session_id, name


@NEEDS_PATCHED_CORE
def test_u_an_adapter_reconnect_rewires_and_never_acts_on_the_same_departure_again(tmp_path, store, sessions):
    hs = Homeserver()
    watcher, adapter = _watcher(hs, tmp_path), Adapter(store)
    assert _deliver(watcher, adapter, _leave(), hs) == "unbound"
    routes, dump = _routes(store), _dump(store)
    native = NativeClient()
    watcher.factory(native, adapter)  # the adapter reconnects and wires the handler again

    async def deliver():
        await native.handlers[0][1](_leave())
        await watcher.drain()
    asyncio.run(deliver())
    assert _routes(store) == routes and _dump(store) == dump


@NEEDS_PATCHED_CORE
def test_u_the_runner_boundary_state_of_exactly_the_released_routes_is_cleared(tmp_path, store, sessions):
    adapter = Adapter(store)
    calls = []
    adapter.gateway_runner._clear_conversation_scope = lambda key, *, reason: calls.append(("scope", key))
    adapter.gateway_runner._evict_cached_agent = lambda key, **kw: calls.append(("evict", key, kw))
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), adapter, _leave(), hs) == "unbound"
    keys = {sessions["room"].session_key, sessions["thread"].session_key}
    assert sorted(calls) == sorted([("scope", k) for k in keys] + [("evict", k, {"commit_memory": True}) for k in keys])


@NEEDS_PATCHED_CORE
def test_u_a_failing_cache_cleanup_is_best_effort_and_still_releases(tmp_path, store, sessions, caplog):
    adapter = Adapter(store)

    def boom(key, **kw):
        raise RuntimeError("synthetic")
    adapter.gateway_runner._evict_cached_agent = boom
    hs = Homeserver()
    with caplog.at_level(logging.INFO):
        assert _deliver(_watcher(hs, tmp_path), adapter, _leave(), hs) == "unbound"
    assert _unlinked(store, sessions["room"])
    assert any("runner-cleanup=failed" in r.getMessage() and "bot-leave=eviction-failed" in r.getMessage()
               for r in caplog.records)
    assert _posts(hs) == []


@NEEDS_PATCHED_CORE
def test_u_m1_a_conversation_moved_back_into_the_dm_after_group_use_keeps_its_group_text(tmp_path, store, sessions):
    """Correction-3 M1, through the real store: S goes to group G (``/resume --cross-room``), a guest writes in it, G
    runs ``/new`` (ends S there), the DM resumes S back (relabelled to the DM again, reopened). The owner leaves: S,
    its group text and every row stay byte-identical; only the DM route binding is unlinked."""
    room = sessions["room"]
    db, s = _db(store), sessions["room"].session_id
    g = _group(store)
    assert store.switch_session(g.session_key, s, preserve_prompt_pin=False)
    db.append_message(s, "user", _GROUP_TEXT)
    assert store.reset_session(g.session_key)
    store.get_or_create_session(_source())  # the DM's stale-route rule first
    assert store.switch_session(room.session_key, s, preserve_prompt_pin=False)  # the DM resumes S back
    row = db.get_session(s)
    assert (row["session_key"], row["chat_id"], row["chat_type"], row["ended_at"]) == (room.session_key, ROOM, "dm",
                                                                                       None)
    rows, messages = _dump(store)
    group_route = store._entries[g.session_key].session_id
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    after_rows, after_messages = _dump(store)
    assert after_messages == messages and {sid: after_rows[sid] for sid in rows} == rows
    assert _GROUP_TEXT in _texts(store, room, s)
    assert store._entries[g.session_key].session_id == group_route
    assert _unlinked(store, room)


@NEEDS_PATCHED_CORE
def test_u_a_group_holding_the_identical_session_id_keeps_it_and_its_labels(tmp_path, store, sessions):
    room = sessions["room"]
    g = _group(store)
    assert store.switch_session(g.session_key, room.session_id, preserve_prompt_pin=False)  # G holds S; DM still names S
    _db(store).append_message(room.session_id, "user", _GROUP_TEXT)
    rows, messages = _dump(store)
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    after_rows, after_messages = _dump(store)
    assert after_messages == messages and {sid: after_rows[sid] for sid in rows} == rows
    assert store._entries[g.session_key].session_id == room.session_id
    assert store.get_or_create_session(_source(chat=GROUP, chat_type="group")).session_id == room.session_id
    assert store.get_or_create_session(_source()).session_id not in rows


@NEEDS_PATCHED_CORE
def test_u_a_route_on_an_ended_recoverable_row_is_released_too(tmp_path, store, sessions):
    """A DM route naming a row ended for a RECOVERABLE reason would be reopened by the store's stale-route recovery on
    the next prompt; it is released like any other (the row stays as it is)."""
    room = sessions["room"]
    _db(store).end_session(room.session_id, "ws_orphan_reap")
    rows, _ = _dump(store)
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    assert _dump(store)[0][room.session_id] == rows[room.session_id]
    assert store.get_or_create_session(_source()).session_id != room.session_id


def _queue(db, sid):
    with closing(sqlite3.connect(db.db_path)) as conn:
        conn.execute("INSERT INTO session_admissions (admission_id, request_id, principal_id, target_session_id,"
                     " lineage_json, payload_json, payload_digest, intent, status) VALUES"
                     " ('adm-1', 'req-1', 'p', ?, '[]', '{}', 'd', 'queue', 'queued')", (sid,))
        conn.commit()


@NEEDS_PATCHED_CORE
@pytest.mark.parametrize("work", ["running-agent", "turn-lease", "compression-lock", "queued"])
def test_u_running_or_queued_work_keeps_that_route_bound(tmp_path, store, sessions, work):
    room = sessions["room"]
    db, adapter = _db(store), Adapter(store)
    if work == "running-agent":
        adapter.gateway_runner._running_agents[room.session_key] = object()
    elif work == "turn-lease":
        assert db.try_acquire_session_turn_lease(room.session_id, "another-turn")
    elif work == "compression-lock":
        assert db.try_acquire_compression_lock(room.session_id, "another-compressor")
    else:
        _queue(db, room.session_id)
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), adapter, _leave(), hs) == "partial"
    assert _alive(store, room) and _unlinked(store, sessions["thread"])


def _late(hs, on_final_look):
    real, looks = hs.handler, []

    async def handler(request):
        if unquote(request.url.path) == f"/_matrix/client/v3/rooms/{ROOM}/members":
            looks.append(1)
            if len(looks) == 2:
                on_final_look()
        return await real(request)

    def rooms(scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver, transport=httpx.MockTransport(handler)))
    return rooms, looks


@pytest.mark.parametrize("change", [
    "repoint",
    pytest.param("relabel", marks=NEEDS_PATCHED_CORE),
    "cron-names-room",
    pytest.param("queued", marks=NEEDS_PATCHED_CORE),
])
def test_u_a_late_change_during_the_final_look_is_safe(tmp_path, home, store, sessions, change):
    room = sessions["room"]
    db = _db(store)
    other = db.create_session("x-other-5c2e", "matrix", session_key=room.session_key, chat_id=ROOM, chat_type="dm",
                              user_id=OWNER)
    g = _group(store)

    def late():
        if change == "repoint":  # the DM route now names another conversation: everything stays
            assert store.switch_session(room.session_key, other, preserve_prompt_pin=False)
        elif change == "relabel":  # a group resumes S: the DM route still names S, only that binding is released
            assert store.switch_session(g.session_key, room.session_id, preserve_prompt_pin=False)
        elif change == "cron-names-room":
            (home / "cron" / "jobs.json").write_text(json.dumps({"jobs": [{"origin": {"chat_id": ROOM}}]}))
        else:
            _queue(db, room.session_id)
    hs = Homeserver()
    rooms, looks = _late(hs, late)
    hs.events[LEAVE] = _leave()
    watcher = rl.LeaveWatcher(lambda: tmp_path / "leave.db", get_secret=SECRETS.get, rooms=rooms, settle_s=0)
    outcome = asyncio.run(watcher.handle(_leave(), Adapter(store), wired_at=time.time() - 60))
    assert len(looks) == (3 if change == "relabel" else 2)
    if change == "repoint":
        assert outcome == "changed" and store._entries[room.session_key].session_id == other
        assert _alive(store, sessions["thread"])
    elif change == "relabel":
        assert outcome == "unbound" and store._entries[g.session_key].session_id == room.session_id
        assert db.get_session(room.session_id)["session_key"] == g.session_key  # the relabel itself untouched
    elif change == "cron-names-room":
        assert outcome == "protected" and _alive(store, room) and _alive(store, sessions["thread"])
    else:
        assert outcome == "partial" and _alive(store, room) and _unlinked(store, sessions["thread"])


@NEEDS_PATCHED_CORE
def test_u_an_unlink_the_store_cannot_commit_is_reported_and_keeps_the_route(tmp_path, store, sessions, monkeypatch):
    """The store's unlink is one transaction: when it cannot commit, the outcome says so (``error``) and the route,
    durable and in memory, still names its conversation, with no barrier and no placeholder."""
    db = _db(store)
    rows, _ = _dump(store)

    def fail(self, *args, **kwargs):
        raise sqlite3.OperationalError("disk I/O error (synthetic)")
    monkeypatch.setattr(type(db), "unlink_gateway_route", fail)
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "error"
    room = sessions["room"]
    assert _alive(store, room) and _routes_durable(store)[room.session_key] == room.session_id
    assert _barrier(store, room.session_key) is None and set(_dump(store)[0]) == set(rows)


def _routes_durable(store):
    return {k: json.loads(v)["session_id"]
            for k, v in _db(store).load_gateway_routing_entries(scope=store._routing_scope()).items()}


def _barrier(store, key):
    from hermes_state_route_unlink import barrier_key

    raw = _db(store).get_meta(barrier_key(key))
    return json.loads(raw) if raw else None


def _hints_lost(home):
    """Every routing hint gone: the durable index and the sessions.json mirror."""
    with closing(sqlite3.connect(home / "state.db")) as conn:
        conn.execute("DELETE FROM gateway_routing")
        conn.commit()
    (home / "sessions" / "sessions.json").unlink(missing_ok=True)


@NEEDS_PATCHED_CORE
def test_u_the_leave_is_a_durable_unlink_with_no_placeholder_conversation(tmp_path, home, store, sessions):
    """The acceptance gate: the leave unlinks exactly the room's DM routes in the store's durable state. No
    conversation is created for them (no placeholder), the durable index and its mirror drop exactly those keys, each
    key carries the store's recovery barrier naming the conversation it left, and a reloaded store, before any prompt,
    has nothing routed there and cannot recover the old conversation by key or by peer."""
    room, thread = sessions["room"], sessions["thread"]
    rows, messages = _dump(store)
    durable = _routes_durable(store)
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    assert _dump(store) == (rows, messages)  # not one row or message created, ended, relabelled or removed
    released = {room.session_key, thread.session_key}
    assert _routes_durable(store) == {k: v for k, v in durable.items() if k not in released}
    mirror = json.loads((home / "sessions" / "sessions.json").read_text())
    assert not released & set(mirror) and all(k in mirror for k in durable if k not in released)
    for entry in (room, thread):
        assert entry.session_id in _barrier(store, entry.session_key)["ids"]
    again = _reloaded(home)
    assert again.lookup_by_session_key(room.session_key) is None and again.lookup_by_session_key(thread.session_key) is None
    for entry in (room, thread):
        assert _unlinked(again, entry)
    for name in ("other_room", "main", "guest_here", "telegram_same_id"):
        assert _alive(again, sessions[name]), name


@NEEDS_PATCHED_CORE
def test_u_residual_an_operator_never_active_prune_never_brings_the_old_conversation_back(
        tmp_path, home, store, sessions):
    """Formerly a strict xfail (a pruned placeholder let the old row be recovered). Now: prune, lose every routing
    hint, come back, prune the never-active replacement, lose the hints again: the old conversation never returns."""
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    _db(store).prune_never_active_keyed_sessions(older_than_days=0)  # `hermes sessions prune --never-active-days 0`
    assert _reloaded(home).get_or_create_session(_source()).session_id != sessions["room"].session_id
    _hints_lost(home)
    first = _reloaded(home).get_or_create_session(_source())  # the owner is back; not answered yet
    assert first.session_id != sessions["room"].session_id
    _db(store).prune_never_active_keyed_sessions(older_than_days=0)
    _hints_lost(home)
    second = _reloaded(home).get_or_create_session(_source())
    assert second.session_id not in {sessions["room"].session_id, first.session_id}
    assert _db(store).get_session(sessions["room"].session_id)["ended_at"] is None  # kept as it was


@NEEDS_PATCHED_CORE
def test_u_a_returning_prompt_starts_fresh_and_an_explicit_resume_still_reaches_the_old_conversation(
        tmp_path, home, store, sessions):
    room = sessions["room"]
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    fresh = store.get_or_create_session(_source())
    assert fresh.session_id != room.session_id
    assert store.switch_session(room.session_key, room.session_id, preserve_prompt_pin=False,
                                relink_unlinked=True)  # /resume <title>, as the core's /resume passes it
    assert _reloaded(home).get_or_create_session(_source()).session_id == room.session_id
    assert _barrier(store, room.session_key) is None and _unlinked(store, sessions["thread"])


@NEEDS_PATCHED_CORE
def test_u_a_conversation_with_a_schedule_keeps_its_route(tmp_path, store, sessions):
    room = sessions["room"]
    _db(store).set_meta(f"heartbeat:{room.session_id}", json.dumps({"status": "active"}))
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "partial"
    assert _alive(store, room) and _unlinked(store, sessions["thread"])


def test_u_a_pinned_core_without_the_unlink_seam_changes_nothing_and_makes_no_placeholder(
        tmp_path, store, sessions, monkeypatch):
    from gateway.session import SessionStore

    monkeypatch.delattr(SessionStore, "unlink_route", raising=False)
    rows = _dump(store)
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unsupported"
    assert _dump(store) == rows and all(_alive(store, entry) for entry in sessions.values())


@NEEDS_PATCHED_CORE
def test_u_a_live_view_of_the_old_conversation_leaves_the_chat_route(tmp_path, store, sessions):
    """The gateway's cached live session of the conversation on the room route (an app view kept open) detaches
    through the real pinned authority's own ``name_lane`` when the store announces the unlink, as at ``/new``."""
    from gateway.session_authority import LiveSession
    from gateway.session_detached import detached_key, watch_routes

    room = sessions["room"]
    adapter = Adapter(store)
    adapter.gateway_runner.adapters = {}  # the real runner's launch-profile adapter map (a detached view delivers there)
    authority = adapter.gateway_runner.session_authority
    live = authority.sessions[room.session_id] = LiveSession(room.origin, room.session_key)
    other = authority.sessions[sessions["other_room"].session_id] = LiveSession(sessions["other_room"].origin,
                                                                                sessions["other_room"].session_key)
    hs = Homeserver()
    hs.events[LEAVE] = _leave()

    async def go():
        watch_routes(adapter.gateway_runner, store)
        outcome = await _watcher(hs, tmp_path).handle(_leave(), adapter, wired_at=time.time() - 60)
        await asyncio.sleep(0)
        return outcome
    assert asyncio.run(go()) == "unbound"
    assert live.route == detached_key(room.session_key, room.session_id)
    assert other.route == sessions["other_room"].session_key


@NEEDS_PATCHED_CORE
def test_u_reopening_the_old_conversation_from_the_apps_after_a_restart_mounts_it_off_the_chat_route(
        tmp_path, home, store, sessions):
    """The reopen path: after a restart an app view of the old conversation mounts cold (``restore_routed_session``),
    through the real pinned authority, off the room route, as a conversation its chat moved past; a conversation its
    route still names mounts on that route."""
    from gateway.session_detached import detached_key
    from gateway.session_route_recovery import restore_routed_session

    room, other = sessions["room"], sessions["other_room"]
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    adapter = Adapter(_reloaded(home))  # the restart
    runner = adapter.gateway_runner
    runner.adapters = {}  # the real runner's launch-profile adapter map
    runner._restored_source = lambda entry: entry.origin  # the real runner re-pins the persisted receiving bot
    authority = runner.session_authority
    assert restore_routed_session(authority, room.session_id) is not None
    assert authority.sessions[room.session_id].route == detached_key(room.session_key, room.session_id)
    assert restore_routed_session(authority, other.session_id) is not None
    assert authority.sessions[other.session_id].route == other.session_key


# ── bot leave and forget after full unlink ───────────────────────────────────────────────────────────────────

def _posts(hs):
    return [(method, path) for method, path in hs.requests if method != "GET"]


def _leave_setting(value, *, legacy=False):
    branch = "config" if legacy else "settings"
    return {"plugins": {"entries": {"matrix-utils": {branch: {"leave_unlinked_dm": value}}}}}


def _our_logs(caplog):
    return [record.getMessage() for record in caplog.records if record.name.startswith("matrix_utils")]


def _assert_no_ids(text, *extra):
    for secret in (OWNER, BOT, ROOM, MAIN, OTHER, LEAVE, "synthetic-bot-token", *extra):
        assert secret not in text


@NEEDS_PATCHED_CORE
def test_bot_leave_and_forget_after_unbound_sends_exact_requests_in_order(tmp_path, store, sessions, caplog):
    hs = Homeserver()
    with caplog.at_level(logging.DEBUG):
        outcome = _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs)
    assert outcome == "unbound"
    for name in ("room", "thread"):
        assert _unlinked(store, sessions[name])
    assert _posts(hs) == [
        ("POST", f"/_matrix/client/v3/rooms/{ROOM}/leave"),
        ("POST", f"/_matrix/client/v3/rooms/{ROOM}/forget"),
    ]
    assert hs.requests[-4:] == [
        ("GET", f"/_matrix/client/v3/rooms/{ROOM}/members"),
        ("GET", f"/_matrix/client/v3/rooms/{ROOM}/state/m.room.join_rules/"),
        ("POST", f"/_matrix/client/v3/rooms/{ROOM}/leave"),
        ("POST", f"/_matrix/client/v3/rooms/{ROOM}/forget"),
    ]
    ours = _our_logs(caplog)
    assert len(ours) == 1
    assert "outcome=unbound" in ours[0] and "bot-leave=forgotten" in ours[0]
    _assert_no_ids(ours[0], sessions["room"].session_id, sessions["thread"].session_id)


@pytest.mark.parametrize(("case", "expected"), [
    pytest.param("partial", "partial", marks=NEEDS_PATCHED_CORE),
    ("kept", "kept"),
    pytest.param("scheduled-partial", "partial", marks=NEEDS_PATCHED_CORE),
    pytest.param("scheduled-all", "kept", marks=NEEDS_PATCHED_CORE),
    ("protected", "protected"),
    ("not-private", "not-private"),
    ("shared", "shared"),
    ("changed", "changed"),
    ("not-dm", "not-dm"),
    ("rejoined", "rejoined"),
    ("unconfirmed", "unconfirmed"),
    ("nothing", "nothing"),
    ("unrouted", "unrouted"),
    ("stale", "stale"),
    ("ignored", "ignored"),
    pytest.param("error", "error", marks=NEEDS_PATCHED_CORE),
    ("unsupported", "unsupported"),
])
def test_bot_leave_never_runs_on_any_non_unbound_outcome(tmp_path, store, sessions, monkeypatch, case, expected):
    from gateway.session import SessionStore

    hs = Homeserver()
    adapter = Adapter(store)
    event = _leave()
    confirm = True
    watcher = _watcher(hs, tmp_path)

    if case == "partial":
        adapter.gateway_runner._running_agents[sessions["room"].session_key] = object()
    elif case == "kept":
        adapter.gateway_runner._running_agents[sessions["room"].session_key] = object()
        adapter.gateway_runner._running_agents[sessions["thread"].session_key] = object()
    elif case == "scheduled-partial":
        _db(store).set_meta(f"heartbeat:{sessions['room'].session_id}", json.dumps({"status": "active"}))
    elif case == "scheduled-all":
        for name in ("room", "thread"):
            _db(store).set_meta(f"heartbeat:{sessions[name].session_id}", json.dumps({"status": "active"}))
    elif case == "protected":
        event = _leave(room=MAIN)
    elif case == "not-private":
        hs.encryption[ROOM] = None
    elif case == "shared":
        monkeypatch.setattr(nr, "_load_config", lambda: _policy(ROOM), raising=False)
    elif case == "changed":
        db = _db(store)
        other = db.create_session("x-other-leave", "matrix", session_key=sessions["room"].session_key, chat_id=ROOM,
                                  chat_type="dm", user_id=OWNER)
        rooms, _looks = _late(
            hs, lambda: store.switch_session(sessions["room"].session_key, other, preserve_prompt_pin=False))
        watcher = rl.LeaveWatcher(lambda: tmp_path / "leave.db", get_secret=SECRETS.get, rooms=rooms, settle_s=0)
    elif case == "not-dm":
        hs.others_before[ROOM] = {GUEST: "join"}
    elif case == "rejoined":
        hs.membership[(ROOM, OWNER)] = "join"
    elif case == "unconfirmed":
        confirm = False
    elif case == "nothing":
        adapter = Adapter(store, profile="work")
    elif case == "unrouted":
        adapter.gateway_runner = None
    elif case == "stale":
        event = _leave(age=rl.LEAVE_MAX_AGE_S + 10)
    elif case == "ignored":
        event = _leave(sender=GUEST)
    elif case == "error":
        def fail(self, *args, **kwargs):
            raise sqlite3.OperationalError("disk I/O error (synthetic)")

        monkeypatch.setattr(type(_db(store)), "unlink_gateway_route", fail)
    elif case == "unsupported":
        monkeypatch.delattr(SessionStore, "unlink_route", raising=False)

    outcome = _deliver(watcher, adapter, event, hs, confirm=confirm)
    assert outcome == expected and _posts(hs) == []


@NEEDS_PATCHED_CORE
@pytest.mark.parametrize(("change", "expected_bot_leave"), [
    ("owner-rejoin", "rejoined"),
    ("owner-later-leave", "rejoined"),
    ("third-join", "not-dm"),
    ("third-invite", "not-dm"),
    ("third-knock", "not-dm"),
    ("bot-left", "not-dm"),
    ("unknown-membership", "unconfirmed"),
    ("members-500", "check-failed"),
    ("shared-chat-opt-in", "shared"),
    ("setting-turned-off", "disabled"),
    ("new-dm-route", "changed"),
])
def test_bot_leave_skips_when_room_changes_between_unlink_and_leave(
        tmp_path, store, sessions, monkeypatch, caplog, change, expected_bot_leave):
    hs = Homeserver()
    real = hs.handler
    looks = []
    config_box: list[dict[str, Any]] = [{}]
    monkeypatch.setattr(nr, "_load_config", lambda: config_box[0], raising=False)

    async def handler(request):
        if unquote(request.url.path) == f"/_matrix/client/v3/rooms/{ROOM}/members":
            looks.append(1)
            if len(looks) == 3:
                if change == "owner-rejoin":
                    hs.membership[(ROOM, OWNER)] = "join"
                elif change == "owner-later-leave":
                    hs.owner_event[ROOM] = "$later-leave"
                elif change == "third-join":
                    hs.others_now[ROOM] = {GUEST: "join"}
                elif change == "third-invite":
                    hs.others_now[ROOM] = {GUEST: "invite"}
                elif change == "third-knock":
                    hs.others_now[ROOM] = {GUEST: "knock"}
                elif change == "bot-left":
                    hs.bot_now = "leave"
                elif change == "unknown-membership":
                    hs.others_now[ROOM] = {GUEST: "joined"}
                elif change == "members-500":
                    hs.requests.append((request.method, unquote(request.url.path)))
                    return httpx.Response(500)
                elif change == "shared-chat-opt-in":
                    config_box[0] = _policy(ROOM)
                elif change == "setting-turned-off":
                    config_box[0] = _leave_setting(False)
                elif change == "new-dm-route":
                    store.get_or_create_session(_source())
        return await real(request)

    def rooms(scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver, transport=httpx.MockTransport(handler)))

    watcher = rl.LeaveWatcher(lambda: tmp_path / "leave.db", get_secret=SECRETS.get, rooms=rooms, settle_s=0)
    with caplog.at_level(logging.DEBUG):
        outcome = _deliver(watcher, Adapter(store), _leave(), hs)
    assert outcome == "unbound" and len(looks) == 3 and _posts(hs) == []
    if change != "new-dm-route":
        assert _unlinked(store, sessions["room"]) and _unlinked(store, sessions["thread"])
    ours = _our_logs(caplog)
    assert len(ours) == 1 and f"bot-leave={expected_bot_leave}" in ours[0]
    _assert_no_ids(ours[0], sessions["room"].session_id, sessions["thread"].session_id)


@pytest.mark.parametrize("kind", ["allowed", "home-env", "home-adapter", "config-room", "config-session",
                                  "cron-room", "cron-session", "unreadable-config"])
def test_bot_leave_never_leaves_protected_rooms_end_to_end(tmp_path, home, store, sessions, kind):
    hs = Homeserver()
    secrets = dict(SECRETS)
    adapter = Adapter(store)
    event = _leave()
    if kind == "allowed":
        event = _leave(room=MAIN)
    elif kind == "home-env":
        secrets["MATRIX_HOME_ROOM"] = ROOM
    elif kind == "home-adapter":
        adapter = Adapter(store, home_room=ROOM)
    elif kind == "config-room":
        (home / "config.yaml").write_text(f"pin: '{ROOM}'\n")
    elif kind == "config-session":
        (home / "config.yaml").write_text(f"pin: '{sessions['room'].session_id}'\n")
    elif kind == "cron-room":
        (home / "cron" / "jobs.json").write_text(json.dumps({"jobs": [{"origin": {"chat_id": ROOM}}]}))
    elif kind == "cron-session":
        (home / "cron" / "jobs.json").write_text(json.dumps({"jobs": [{"session_id": sessions["thread"].session_id}]}))
    elif kind == "unreadable-config":
        (home / "config.yaml").mkdir()
    outcome = _deliver(_watcher(hs, tmp_path, secrets), adapter, event, hs)
    assert outcome == "protected" and _posts(hs) == []
    assert all(_alive(store, entry) for entry in sessions.values())


@NEEDS_PATCHED_CORE
@pytest.mark.parametrize("kind", ["config-room", "config-session", "cron-room", "cron-session", "unreadable-config"])
def test_bot_leave_skips_if_protection_appears_between_unlink_and_leave(tmp_path, home, store, sessions, caplog, kind):
    hs = Homeserver()
    real = hs.handler
    looks = []

    async def handler(request):
        if unquote(request.url.path) == f"/_matrix/client/v3/rooms/{ROOM}/members":
            looks.append(1)
            if len(looks) == 3:
                if kind == "config-room":
                    (home / "config.yaml").write_text(f"pin: '{ROOM}'\n")
                elif kind == "config-session":
                    (home / "config.yaml").write_text(f"pin: '{sessions['room'].session_id}'\n")
                elif kind == "cron-room":
                    (home / "cron" / "jobs.json").write_text(json.dumps({"jobs": [{"origin": {"chat_id": ROOM}}]}))
                elif kind == "cron-session":
                    (home / "cron" / "jobs.json").write_text(
                        json.dumps({"jobs": [{"session_id": sessions["thread"].session_id}]}))
                elif kind == "unreadable-config":
                    (home / "config.yaml").mkdir()
        return await real(request)

    def rooms(scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver, transport=httpx.MockTransport(handler)))

    watcher = rl.LeaveWatcher(lambda: tmp_path / "leave.db", get_secret=SECRETS.get, rooms=rooms, settle_s=0)
    with caplog.at_level(logging.DEBUG):
        outcome = _deliver(watcher, Adapter(store), _leave(), hs)
    assert outcome == "unbound" and len(looks) == 3 and _posts(hs) == []
    ours = _our_logs(caplog)
    assert len(ours) == 1 and "bot-leave=protected" in ours[0]


@pytest.mark.parametrize("kind", ["allowed", "home-env", "home-adapter", "config-room", "cron-room", "unknown-db"])
def test_bot_leave_helper_refuses_every_protected_room_without_any_request(tmp_path, home, store, kind):
    hs = Homeserver()
    secrets = dict(SECRETS)
    room = MAIN if kind == "allowed" else ROOM
    adapter = Adapter(store, home_room=ROOM if kind == "home-adapter" else None)
    plan = rl.Plan(routes=(), unknown=(kind == "unknown-db"))
    if kind == "home-env":
        secrets["MATRIX_HOME_ROOM"] = ROOM
    elif kind == "config-room":
        (home / "config.yaml").write_text(f"pin: '{ROOM}'\n")
    elif kind == "cron-room":
        (home / "cron" / "jobs.json").write_text(json.dumps({"jobs": [{"origin": {"chat_id": ROOM}}]}))

    scope = nr.scope_from(secrets.get)
    assert scope is not None
    watcher = _watcher(hs, tmp_path, secrets)

    async def go():
        rooms = nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver,
                                                        transport=httpx.MockTransport(hs.handler)))
        try:
            return await watcher._leave_and_forget(rooms, scope, room, LEAVE, BOT, adapter, store, plan)
        finally:
            await rooms.client.aclose()

    assert asyncio.run(go()) == "protected" and hs.requests == []


@NEEDS_PATCHED_CORE
@pytest.mark.parametrize("failure", ["http-500", "http-403", "http-302", "http-204", "timeout"])
def test_bot_leave_failure_skips_forget_logs_once_and_keeps_route_unlinked(tmp_path, store, sessions, caplog, failure):
    hs = Homeserver()

    def fail_leave(_request):
        if failure == "http-500":
            return httpx.Response(500, json={"errcode": "M_UNKNOWN"})
        if failure == "http-403":
            return httpx.Response(403, json={"errcode": "M_FORBIDDEN"})
        if failure == "http-302":
            return httpx.Response(302, headers={"Location": "https://other.example.invalid"})
        if failure == "http-204":
            return httpx.Response(204)
        raise httpx.ReadTimeout("synthetic")

    hs.overrides[f"/_matrix/client/v3/rooms/{ROOM}/leave"] = fail_leave
    with caplog.at_level(logging.DEBUG):
        outcome = _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs)
    assert outcome == "unbound"
    assert _posts(hs) == [("POST", f"/_matrix/client/v3/rooms/{ROOM}/leave")]
    assert _unlinked(store, sessions["room"]) and _unlinked(store, sessions["thread"])
    assert store.get_or_create_session(_source()).session_id != sessions["room"].session_id
    ours = _our_logs(caplog)
    assert len(ours) == 1 and "outcome=unbound" in ours[0] and "bot-leave=leave-failed" in ours[0]
    _assert_no_ids(ours[0], sessions["room"].session_id, sessions["thread"].session_id)


@NEEDS_PATCHED_CORE
@pytest.mark.parametrize("failure", ["http-500", "http-400", "connect-error"])
def test_bot_forget_failure_logs_once_and_never_rejoins(tmp_path, store, sessions, caplog, failure):
    hs = Homeserver()

    def fail_forget(_request):
        if failure == "http-500":
            return httpx.Response(500, json={"errcode": "M_UNKNOWN"})
        if failure == "http-400":
            return httpx.Response(400, json={"errcode": "M_UNKNOWN"})
        raise httpx.ConnectError("synthetic")

    hs.overrides[f"/_matrix/client/v3/rooms/{ROOM}/forget"] = fail_forget
    with caplog.at_level(logging.DEBUG):
        outcome = _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs)
    assert outcome == "unbound"
    assert _posts(hs) == [
        ("POST", f"/_matrix/client/v3/rooms/{ROOM}/leave"),
        ("POST", f"/_matrix/client/v3/rooms/{ROOM}/forget"),
    ]
    assert _unlinked(store, sessions["room"]) and _unlinked(store, sessions["thread"])
    ours = _our_logs(caplog)
    assert len(ours) == 1 and "outcome=unbound" in ours[0] and "bot-leave=forget-failed" in ours[0]
    _assert_no_ids(ours[0], sessions["room"].session_id, sessions["thread"].session_id)


@NEEDS_PATCHED_CORE
@pytest.mark.parametrize("config", [
    _leave_setting(False),
    _leave_setting(False, legacy=True),
    {"plugins": {"entries": {"matrix-utils": {"settings": {"leave_unlinked_dm": False},
                                              "config": {"leave_unlinked_dm": True}}}}},
    {"plugins": {"entries": {"matrix-utils": {"config": "broken"}}}},
    _leave_setting("false"),
    _leave_setting(0),
    _leave_setting(None),
])
def test_bot_leave_setting_off_unlinks_without_leaving(tmp_path, store, sessions, monkeypatch, caplog, config):
    monkeypatch.setattr(nr, "_load_config", lambda: config, raising=False)
    hs = Homeserver()
    with caplog.at_level(logging.DEBUG):
        outcome = _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs)
    assert outcome == "unbound"
    assert _unlinked(store, sessions["room"]) and _unlinked(store, sessions["thread"])
    assert _posts(hs) == []
    assert sum(p == f"/_matrix/client/v3/rooms/{ROOM}/members" for _, p in hs.requests) == 2
    ours = _our_logs(caplog)
    assert len(ours) == 1 and "outcome=unbound" in ours[0] and "bot-leave=disabled" in ours[0]


def test_leave_unlinked_dm_enabled_reads_config_and_fails_closed(home, monkeypatch):
    from conftest import REAL_LOAD_CONFIG
    import hermes_cli.config as hermes_config

    assert rl.leave_unlinked_dm_enabled() is True
    monkeypatch.setattr(nr, "_load_config", lambda: _leave_setting(True), raising=False)
    assert rl.leave_unlinked_dm_enabled() is True
    monkeypatch.setattr(nr, "_load_config", lambda: _leave_setting(False), raising=False)
    assert rl.leave_unlinked_dm_enabled() is False
    monkeypatch.setattr(nr, "_load_config", lambda: _leave_setting(False, legacy=True), raising=False)
    assert rl.leave_unlinked_dm_enabled() is False
    monkeypatch.setattr(
        nr, "_load_config",
        lambda: {"plugins": {"entries": {"matrix-utils": {"settings": {"leave_unlinked_dm": True},
                                                          "config": {"leave_unlinked_dm": False}}}}},
        raising=False,
    )
    assert rl.leave_unlinked_dm_enabled() is True
    for bad in (
        _leave_setting(1), _leave_setting("true"), _leave_setting(None),
        {"plugins": "broken"}, {"plugins": {"entries": "broken"}},
        {"plugins": {"entries": {"matrix-utils": "broken"}}},
        {"plugins": {"entries": {"matrix-utils": {"settings": "broken"}}}},
        {"plugins": {"entries": {"matrix-utils": {"config": "broken"}}}},
        {"plugins": {"entries": {"matrix-utils": {"settings": {}, "config": "broken"}}}},
    ):
        monkeypatch.setattr(nr, "_load_config", lambda b=bad: b, raising=False)
        assert rl.leave_unlinked_dm_enabled() is False, bad

    def broken():
        raise OSError("synthetic")

    monkeypatch.setattr(nr, "_load_config", broken, raising=False)
    assert rl.leave_unlinked_dm_enabled() is False

    monkeypatch.setattr(nr, "_load_config", REAL_LOAD_CONFIG, raising=False)
    assert str(hermes_config.get_config_path()).startswith(str(home))
    assert rl.leave_unlinked_dm_enabled() is True
    (home / "config.yaml").write_text(
        "plugins:\n  entries:\n    matrix-utils:\n      settings:\n        leave_unlinked_dm: false\n")
    assert rl.leave_unlinked_dm_enabled() is False
    (home / "config.yaml").write_text(
        "plugins:\n  entries:\n    matrix-utils:\n      settings:\n        leave_unlinked_dm: true\n")
    assert rl.leave_unlinked_dm_enabled() is True
    (home / "config.yaml").write_text("plugins: [unclosed\n")
    assert rl.leave_unlinked_dm_enabled() is False


@pytest.mark.parametrize("case", [
    "unencrypted-404",
    "unencrypted-empty",
    "wrong-algorithm",
    "encryption-500",
    "encryption-not-json",
    "encryption-timeout",
    "public",
    "knock",
    "restricted",
    "knock_restricted",
    "join-rules-404",
    "join-rules-empty",
    "join-rules-non-string",
    "join-rules-500",
    "join-rules-not-json",
    "join-rules-not-object",
    "join-rules-timeout",
])
def test_r1_non_private_room_stops_before_unlink_with_not_private(tmp_path, store, sessions, caplog, case):
    """Finding 2: before the first unlink, the room must be Megolm-encrypted and invite-only; anything else
    (or unreadable state) stops with ``not-private`` without unlinking any route or leaving the room."""
    hs = Homeserver()
    enc_path = f"/_matrix/client/v3/rooms/{ROOM}/state/m.room.encryption/"
    jr_path = f"/_matrix/client/v3/rooms/{ROOM}/state/m.room.join_rules/"

    def timeout(_req):
        raise httpx.ReadTimeout("synthetic")

    if case == "unencrypted-404":
        hs.encryption[ROOM] = None
    elif case == "unencrypted-empty":
        hs.overrides[enc_path] = lambda _req: httpx.Response(200, json={})
    elif case == "wrong-algorithm":
        hs.encryption[ROOM] = "m.other.v1"
    elif case == "encryption-500":
        hs.overrides[enc_path] = lambda _req: httpx.Response(500, json={"errcode": "M_UNKNOWN"})
    elif case == "encryption-not-json":
        hs.overrides[enc_path] = lambda _req: httpx.Response(200, content=b"<html>")
    elif case == "encryption-timeout":
        hs.overrides[enc_path] = timeout
    elif case in ("public", "knock", "restricted", "knock_restricted"):
        hs.join_rules[ROOM] = case
    elif case == "join-rules-404":
        hs.overrides[jr_path] = lambda _req: httpx.Response(404, json={"errcode": "M_NOT_FOUND"})
    elif case == "join-rules-empty":
        hs.overrides[jr_path] = lambda _req: httpx.Response(200, json={})
    elif case == "join-rules-non-string":
        hs.overrides[jr_path] = lambda _req: httpx.Response(200, json={"join_rule": 123})
    elif case == "join-rules-500":
        hs.overrides[jr_path] = lambda _req: httpx.Response(500, json={"errcode": "M_UNKNOWN"})
    elif case == "join-rules-not-json":
        hs.overrides[jr_path] = lambda _req: httpx.Response(200, content=b"<html>")
    elif case == "join-rules-not-object":
        hs.overrides[jr_path] = lambda _req: httpx.Response(200, json=["invite"])
    elif case == "join-rules-timeout":
        hs.overrides[jr_path] = timeout

    with caplog.at_level(logging.DEBUG):
        outcome = _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs)
    assert outcome == "not-private"
    assert all(_alive(store, entry) for entry in sessions.values())
    assert _posts(hs) == []
    ours = _our_logs(caplog)
    assert len(ours) == 1 and "outcome=not-private" in ours[0] and "bot-leave=skipped" in ours[0]
    _assert_no_ids(ours[0], sessions["room"].session_id, sessions["thread"].session_id)


@NEEDS_PATCHED_CORE
@pytest.mark.parametrize("case", [
    "public",
    "knock",
    "restricted",
    "knock_restricted",
    "missing-404",
    "missing-key",
    "non-string-rule",
    "http-500",
    "not-json",
    "not-object",
    "request-error",
])
def test_bot_leave_requires_invite_only_join_rule(tmp_path, store, sessions, caplog, case):
    """If m.room.join_rules changes away from invite (or fails to read) between unlink and POST /leave,
    the bot skips leaving with ``bot-leave=not-invite-only`` right after the pre-leave /members look."""
    hs = Homeserver()
    path = f"/_matrix/client/v3/rooms/{ROOM}/state/m.room.join_rules/"
    seen_jr = []

    def jr_override(_req):
        seen_jr.append(1)
        if len(seen_jr) == 1:
            return httpx.Response(200, json={"join_rule": "invite"})  # passes pre-unlink contract gate
        if case in ("public", "knock", "restricted", "knock_restricted"):
            return httpx.Response(200, json={"join_rule": case})
        if case == "missing-404":
            return httpx.Response(404, json={"errcode": "M_NOT_FOUND"})
        if case == "missing-key":
            return httpx.Response(200, json={})
        if case == "non-string-rule":
            return httpx.Response(200, json={"join_rule": 123})
        if case == "http-500":
            return httpx.Response(500, json={"errcode": "M_UNKNOWN"})
        if case == "not-json":
            return httpx.Response(200, content=b"<html>")
        if case == "not-object":
            return httpx.Response(200, json=["invite"])
        raise httpx.ReadTimeout("synthetic")

    hs.overrides[path] = jr_override

    with caplog.at_level(logging.DEBUG):
        outcome = _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs)
    assert outcome == "unbound" and len(seen_jr) == 2
    assert _unlinked(store, sessions["room"]) and _unlinked(store, sessions["thread"])
    assert _posts(hs) == []
    assert hs.requests[-2:] == [
        ("GET", f"/_matrix/client/v3/rooms/{ROOM}/members"),
        ("GET", path),
    ]
    ours = _our_logs(caplog)
    assert len(ours) == 1 and "outcome=unbound" in ours[0] and "bot-leave=not-invite-only" in ours[0]
    _assert_no_ids(ours[0], sessions["room"].session_id, sessions["thread"].session_id)


def test_r1_compression_rotated_dm_with_root_unknown_and_queued_work_is_kept_and_not_left(tmp_path, store):
    """Finding 1: rotate a DM via compression (in_place: false) with an unknown turn and a queued message on
    the root session id -> busy() refuses, leave is kept, nothing unlinked, no bot leave."""
    root = store.get_or_create_session(_source())
    root_id = root.session_id  # advance_compression_session mutates root.session_id in place
    db = _db(store)
    db.append_message(root_id, "user", "before compression")
    db.end_session(root_id, "compression")
    tip_id = db.create_session("comp-rotated-tip", "matrix", session_key=root.session_key, chat_id=ROOM,
                               chat_type="dm", user_id=OWNER, parent_session_id=root_id)
    db.append_message(tip_id, "user", "after compression")
    assert store.advance_compression_session(root.session_key, root_id, tip_id) is not None
    assert root_id != tip_id

    with closing(sqlite3.connect(db.db_path)) as conn:
        conn.execute("INSERT INTO session_admissions (admission_id, request_id, principal_id, target_session_id,"
                     " lineage_json, payload_json, payload_digest, intent, status) VALUES"
                     " ('adm-unk', 'req-unk', 'p', ?, '[]', '{}', 'd', 'queue', 'unknown')", (root_id,))
        conn.execute("INSERT INTO session_admissions (admission_id, request_id, principal_id, target_session_id,"
                     " lineage_json, payload_json, payload_digest, intent, status) VALUES"
                     " ('adm-q', 'req-q', 'p', ?, '[]', '{}', 'd', 'queue', 'queued')", (root_id,))
        conn.commit()

    adapter = Adapter(store)
    plan = rl.cleanup_plan(store, adapter, ROOM, OWNER)
    assert len(plan.routes) == 1 and plan.routes[0].entry.session_id == tip_id
    assert rl.busy(adapter.gateway_runner, plan.routes[0]) is True

    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), adapter, _leave(), hs) == "kept"
    assert store._entries[root.session_key].session_id == tip_id
    assert _posts(hs) == []


@pytest.mark.parametrize("kind", ["webhook-room", "webhook-session", "webhook-unreadable"])
def test_r1_webhook_subscriptions_protects_room_from_unlink_and_leave(tmp_path, home, store, sessions, kind):
    """Item 6: rooms or sessions named in webhook_subscriptions.json (or an unreadable file) are protected."""
    target = home / "webhook_subscriptions.json"
    if kind == "webhook-room":
        target.write_text(json.dumps({"sub1": {"origin": {"chat_id": ROOM}}}))
    elif kind == "webhook-session":
        target.write_text(json.dumps({"sub1": {"session_id": sessions["room"].session_id}}))
    else:
        target.mkdir()
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "protected"
    assert all(_alive(store, entry) for entry in sessions.values()) and _posts(hs) == []


@NEEDS_PATCHED_CORE
def test_r1_webhook_subscription_appearing_between_unlink_and_leave_blocks_bot_leave(
        tmp_path, home, store, sessions, caplog):
    hs = Homeserver()
    real = hs.handler
    looks = []

    async def handler(request):
        if unquote(request.url.path) == f"/_matrix/client/v3/rooms/{ROOM}/members":
            looks.append(1)
            if len(looks) == 3:
                (home / "webhook_subscriptions.json").write_text(json.dumps({"sub1": {"chat_id": ROOM}}))
        return await real(request)

    def rooms(scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver, transport=httpx.MockTransport(handler)))

    watcher = rl.LeaveWatcher(lambda: tmp_path / "leave.db", get_secret=SECRETS.get, rooms=rooms, settle_s=0)
    with caplog.at_level(logging.DEBUG):
        outcome = _deliver(watcher, Adapter(store), _leave(), hs)
    assert outcome == "unbound" and len(looks) == 3 and _posts(hs) == []
    ours = _our_logs(caplog)
    assert len(ours) == 1 and "bot-leave=protected" in ours[0]


@pytest.mark.parametrize("where", ["config", "cron", "webhook"])
def test_r1_earlier_compression_segment_named_in_operator_files_protects_room(tmp_path, home, store, where):
    """Item 6: an earlier session id in a compression-rotated conversation named in config, cron or
    webhook_subscriptions.json still protects the room from unlink and bot leave."""
    root = store.get_or_create_session(_source())
    root_id = root.session_id  # advance_compression_session mutates root.session_id in place
    db = _db(store)
    db.append_message(root_id, "user", "before compression")
    db.end_session(root_id, "compression")
    tip_id = db.create_session("comp-protected-tip", "matrix", session_key=root.session_key, chat_id=ROOM,
                               chat_type="dm", user_id=OWNER, parent_session_id=root_id)
    db.append_message(tip_id, "user", "after compression")
    assert store.advance_compression_session(root.session_key, root_id, tip_id) is not None
    assert root_id != tip_id

    if where == "config":
        (home / "config.yaml").write_text(f"pinned: '{root_id}'\n")
    elif where == "cron":
        (home / "cron" / "jobs.json").write_text(json.dumps({"jobs": [{"session_id": root_id}]}))
    else:
        (home / "webhook_subscriptions.json").write_text(json.dumps({"sub1": {"session_id": root_id}}))

    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "protected"
    assert store._entries[root.session_key].session_id == tip_id
    assert _posts(hs) == []


@NEEDS_PATCHED_CORE
@pytest.mark.parametrize("user", [OWNER, GUEST])
def test_r1_group_typed_route_in_same_room_prevents_bot_leave(tmp_path, store, sessions, caplog, user):
    """Item 7: if a room that shrank to 2 members still has a group-typed route bound in the store, DM routes
    unlink as before while the group-typed route stays bound and the bot does NOT leave or forget the room."""
    group = store.get_or_create_session(_source(chat=ROOM, user=user, chat_type="group"))
    _db(store).append_message(group.session_id, "user", "group-era message")
    hs = Homeserver()
    with caplog.at_level(logging.DEBUG):
        outcome = _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs)
    assert outcome == "unbound"
    assert _unlinked(store, sessions["room"]) and _unlinked(store, sessions["thread"])
    assert _alive(store, group) and _routed(store, group)
    assert _posts(hs) == []
    ours = _our_logs(caplog)
    assert len(ours) == 1 and "outcome=unbound" in ours[0] and "bot-leave=other-route" in ours[0]


@NEEDS_PATCHED_CORE
@pytest.mark.parametrize("mode", ["completed", "leave-failed", "forget-failed"])
def test_replay_after_completed_or_failed_leave_makes_no_second_request(tmp_path, store, sessions, mode):
    hs = Homeserver()
    if mode == "leave-failed":
        hs.overrides[f"/_matrix/client/v3/rooms/{ROOM}/leave"] = lambda _req: httpx.Response(500)
    elif mode == "forget-failed":
        hs.overrides[f"/_matrix/client/v3/rooms/{ROOM}/forget"] = lambda _req: httpx.Response(500)
    watcher, adapter = _watcher(hs, tmp_path), Adapter(store)
    assert _deliver(watcher, adapter, _leave(), hs) == "unbound"
    assert len(_posts(hs)) == (1 if mode == "leave-failed" else 2)
    seen = list(hs.requests)
    assert _deliver(watcher, adapter, _leave(), hs) == "replayed"
    assert hs.requests == seen


def test_stock_core_without_unlink_api_does_not_leave_or_forget(tmp_path, store, sessions, monkeypatch):
    from gateway.session import SessionStore

    monkeypatch.delattr(SessionStore, "unlink_route", raising=False)
    rows = _dump(store)
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unsupported"
    assert _posts(hs) == []
    assert _dump(store) == rows and all(_alive(store, entry) for entry in sessions.values())


# ── Fix round 2: DB-busy retry, boundary eviction, stale lease reap, Kanban wake protection, stock fallback ──

@NEEDS_PATCHED_CORE
@pytest.mark.parametrize("fail_on_route", [0, 1])
def test_r2_db_busy_retries_once_and_unlinks_when_lock_clears(tmp_path, store, sessions, monkeypatch, fail_on_route):
    """Note 3: transient SQLite write-lock contention on route 0 (would be error) or route 1 (would be partial)
    triggers one bounded retry with fresh safety gates, unlinks everything, and lets the bot leave."""
    db = _db(store)
    real_unlink = type(db).unlink_gateway_route
    calls = []

    def flaky_unlink(self, *args, **kwargs):
        idx = len(calls)
        calls.append(idx)
        if idx == fail_on_route:
            raise sqlite3.OperationalError("database is locked (synthetic)")
        return real_unlink(self, *args, **kwargs)

    monkeypatch.setattr(type(db), "unlink_gateway_route", flaky_unlink)
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "unbound"
    assert len(calls) == 3  # 2 routes + 1 retry
    assert _unlinked(store, sessions["room"]) and _unlinked(store, sessions["thread"])
    assert _posts(hs) == [
        ("POST", f"/_matrix/client/v3/rooms/{ROOM}/leave"),
        ("POST", f"/_matrix/client/v3/rooms/{ROOM}/forget"),
    ]


@NEEDS_PATCHED_CORE
@pytest.mark.parametrize(("fail_on_route", "expected"), [(0, "error"), (1, "partial")])
def test_r2_db_busy_gives_up_after_one_retry_and_never_leaves(
        tmp_path, store, sessions, monkeypatch, fail_on_route, expected):
    """Note 3: persistent SQLite write-lock contention retries once and then gives up with error/partial, no leave."""
    db = _db(store)
    real_unlink = type(db).unlink_gateway_route
    calls = []

    def busy_unlink(self, *args, **kwargs):
        idx = len(calls)
        calls.append(idx)
        if idx >= fail_on_route:
            raise sqlite3.OperationalError("database is locked (synthetic)")
        return real_unlink(self, *args, **kwargs)

    monkeypatch.setattr(type(db), "unlink_gateway_route", busy_unlink)
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == expected
    assert len(calls) == (2 if fail_on_route == 0 else 3)
    assert _posts(hs) == []


@NEEDS_PATCHED_CORE
def test_r2_db_busy_retry_reruns_safety_gates_before_retrying(tmp_path, store, sessions, monkeypatch):
    """Note 3: if the owner rejoins while waiting to retry after DB-busy, the fresh safety gate stops cleanup."""
    db = _db(store)
    hs = Homeserver()
    calls = []

    def busy_then_owner_rejoins(self, *args, **kwargs):
        calls.append(1)
        hs.membership[(ROOM, OWNER)] = "join"
        raise sqlite3.OperationalError("database is locked (synthetic)")

    monkeypatch.setattr(type(db), "unlink_gateway_route", busy_then_owner_rejoins)
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == "rejoined"
    assert len(calls) == 1  # stopped by fresh current_view before retrying unlink
    assert all(_alive(store, entry) for entry in sessions.values()) and _posts(hs) == []


@NEEDS_PATCHED_CORE
@pytest.mark.parametrize("method", ["_evict_cached_agent_at_boundary", "_evict_cached_agent"])
def test_r2_eviction_failure_blocks_bot_leave_with_eviction_failed(tmp_path, store, sessions, caplog, method):
    """Note 5: if cached-agent eviction fails after unlinking, outcome stays unbound, routes stay unlinked,
    and the bot does NOT leave or forget (bot-leave=eviction-failed)."""
    adapter = Adapter(store)

    def boom(*_args, **_kwargs):
        raise RuntimeError("eviction failed (synthetic)")

    setattr(adapter.gateway_runner, method, boom)
    hs = Homeserver()
    with caplog.at_level(logging.INFO):
        assert _deliver(_watcher(hs, tmp_path), adapter, _leave(), hs) == "unbound"
    assert _unlinked(store, sessions["room"]) and _unlinked(store, sessions["thread"])
    assert _posts(hs) == []
    ours = _our_logs(caplog)
    assert len(ours) == 1 and "outcome=unbound" in ours[0] and "bot-leave=eviction-failed" in ours[0]


@NEEDS_PATCHED_CORE
def test_r2_eviction_uses_boundary_path_running_memory_provider_on_session_end(tmp_path, store, sessions):
    """Note 6: eviction uses _evict_cached_agent_at_boundary (commit_memory=True) on the real GatewayRunner so
    external memory providers run their end-of-session commit step (on_session_end) as on /new."""
    from gateway.config import GatewayConfig, PlatformConfig
    from gateway.platforms.base import BasePlatformAdapter
    from gateway.run import GatewayRunner

    runner = object.__new__(GatewayRunner)
    runner.config = GatewayConfig(platforms={_matrix(): PlatformConfig(enabled=True, token="synthetic")})
    runner.session_store = store
    runner._running_agents = {}
    runner._draining = False
    runner._agent_cache_lock = None
    runner._peek_session_state = lambda _key: None
    runner._running_agent_ids = lambda: set()
    runner._clear_conversation_scope = lambda _key, **_kw: None
    runner._spawn_release_thread = lambda target, args, *_a, **_kw: target(*args)
    runner.session_authority = _authority(store, runner)

    committed: list[tuple[str, list[dict[str, str]]]] = []
    released: list[str] = []

    def _fake_agent(tag):
        msgs = [{"role": "user", "content": f"msg-{tag}"}]
        return SimpleNamespace(
            _memory_manager=object(),
            _session_messages=msgs,
            commit_memory_session=lambda m: committed.append((tag, m)),
            release_clients=lambda: released.append(tag),
        )

    room_key, thread_key = sessions["room"].session_key, sessions["thread"].session_key
    runner._agent_cache = {room_key: (_fake_agent("room"), "h1"), thread_key: (_fake_agent("thread"), "h2")}

    class MatrixLike:
        platform, gateway_runner, _owner_profile = _matrix(), runner, None
        config = PlatformConfig(enabled=True, token="synthetic")
        build_source = BasePlatformAdapter.build_source

    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), MatrixLike(), _leave(), hs) == "unbound"
    assert room_key not in runner._agent_cache and thread_key not in runner._agent_cache
    assert sorted(tag for tag, _ in committed) == ["room", "thread"]
    assert sorted(released) == ["room", "thread"]


@NEEDS_PATCHED_CORE
def test_r2_busy_reclaims_stale_lease_and_lock_while_live_lease_stays_busy(tmp_path, store, sessions):
    """Note 8: a stale/expired lease or compression lock left by a crashed process is reclaimed on a writable
    connection (route unlinks and bot leaves); a live lease still keeps the route bound."""
    db = _db(store)
    room_sid = sessions["room"].session_id
    assert db.try_acquire_session_turn_lease(room_sid, "dead-proc", ttl_seconds=60.0)
    assert db.try_acquire_compression_lock(room_sid, "dead-comp", ttl_seconds=60.0)
    past = time.time() - 120.0
    with closing(sqlite3.connect(db.db_path)) as conn:
        conn.execute("UPDATE session_turn_leases SET expires_at = ?", (past,))
        conn.execute("UPDATE compression_locks SET expires_at = ?", (past,))
        conn.commit()

    adapter = Adapter(store)
    plan = rl.cleanup_plan(store, adapter, ROOM, OWNER)
    room_route = next(r for r in plan.routes if r.entry.session_key == sessions["room"].session_key)
    assert rl.busy(adapter.gateway_runner, room_route) is False

    # Re-seed a live lease -> busy() must still refuse!
    assert db.try_acquire_session_turn_lease(room_sid, "live-proc", ttl_seconds=300.0)
    assert rl.busy(adapter.gateway_runner, room_route) is True
    hs_busy = Homeserver()
    hs_busy.owner_event[ROOM] = "$leave-live"
    assert _deliver(_watcher(hs_busy, tmp_path), adapter, _leave(event_id="$leave-live"), hs_busy) == "partial"
    assert _alive(store, sessions["room"]) and _posts(hs_busy) == []

    # Expire it again -> full leave now succeeds and bot leaves + forgets.
    with closing(sqlite3.connect(db.db_path)) as conn:
        conn.execute("UPDATE session_turn_leases SET expires_at = ?", (past,))
        conn.commit()
    hs_ok = Homeserver()
    hs_ok.owner_event[ROOM] = "$leave-stale"
    assert _deliver(_watcher(hs_ok, tmp_path), adapter, _leave(event_id="$leave-stale"), hs_ok) == "unbound"
    assert _unlinked(store, sessions["room"])
    assert _posts(hs_ok) == [
        ("POST", f"/_matrix/client/v3/rooms/{ROOM}/leave"),
        ("POST", f"/_matrix/client/v3/rooms/{ROOM}/forget"),
    ]


def _write_kanban_sub(db_path, *, task_id="t1", platform="matrix", chat_id=ROOM, delivery_mode="wake",
                      delivery_metadata=None):
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(db_path)) as conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS kanban_notify_subs ("
            " task_id TEXT NOT NULL, platform TEXT NOT NULL, chat_id TEXT NOT NULL,"
            " thread_id TEXT NOT NULL DEFAULT '', delivery_mode TEXT NOT NULL DEFAULT 'notify',"
            " delivery_metadata TEXT, PRIMARY KEY (task_id, platform, chat_id, thread_id))")
        conn.execute(
            "INSERT INTO kanban_notify_subs (task_id, platform, chat_id, thread_id, delivery_mode, delivery_metadata)"
            " VALUES (?, ?, ?, '', ?, ?)", (task_id, platform, chat_id, delivery_mode, delivery_metadata))
        conn.commit()


@pytest.mark.parametrize(("kind", "expected"), [
    ("wake-room", "protected"),
    ("notify-wake-room", "protected"),
    ("wake-session", "protected"),
    ("named-board-wake", "protected"),
    ("corrupt-kanban-db", "protected"),
    pytest.param("passive-notify-only", "unbound", marks=NEEDS_PATCHED_CORE),
])
def test_r2_kanban_wake_subscription_protects_room_from_unlink_and_leave(
        tmp_path, home, store, sessions, kind, expected):
    """Note 10: a wake-only (or notify+wake) Kanban subscription naming the room or session protects the room
    from unlink and bot leave; a corrupt kanban.db fails closed; passive notify-only does not block."""
    if kind == "wake-room":
        _write_kanban_sub(home / "kanban.db", chat_id=ROOM, delivery_mode="wake")
    elif kind == "notify-wake-room":
        _write_kanban_sub(home / "kanban.db", chat_id=ROOM, delivery_mode="notify+wake")
    elif kind == "wake-session":
        _write_kanban_sub(home / "kanban.db", chat_id=OTHER, delivery_mode="wake",
                          delivery_metadata=json.dumps({"session_id": sessions["room"].session_id}))
    elif kind == "named-board-wake":
        _write_kanban_sub(home / "kanban" / "boards" / "ops" / "kanban.db", chat_id=ROOM, delivery_mode="wake")
    elif kind == "corrupt-kanban-db":
        (home / "kanban.db").write_bytes(b"not a sqlite database")
    else:
        _write_kanban_sub(home / "kanban.db", chat_id=ROOM, delivery_mode="notify")

    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == expected
    if expected == "protected":
        assert all(_alive(store, entry) for entry in sessions.values()) and _posts(hs) == []
    else:
        assert _unlinked(store, sessions["room"]) and len(_posts(hs)) == 2


@NEEDS_PATCHED_CORE
def test_r2_kanban_wake_subscription_appearing_between_unlink_and_leave_blocks_bot_leave(
        tmp_path, home, store, sessions, caplog):
    hs = Homeserver()
    real = hs.handler
    looks = []

    async def handler(request):
        if unquote(request.url.path) == f"/_matrix/client/v3/rooms/{ROOM}/members":
            looks.append(1)
            if len(looks) == 3:
                _write_kanban_sub(home / "kanban.db", chat_id=ROOM, delivery_mode="wake")
        return await real(request)

    def rooms(scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver, transport=httpx.MockTransport(handler)))

    watcher = rl.LeaveWatcher(lambda: tmp_path / "leave.db", get_secret=SECRETS.get, rooms=rooms, settle_s=0)
    with caplog.at_level(logging.DEBUG):
        outcome = _deliver(watcher, Adapter(store), _leave(), hs)
    assert outcome == "unbound" and len(looks) == 3 and _posts(hs) == []
    ours = _our_logs(caplog)
    assert len(ours) == 1 and "bot-leave=protected" in ours[0]


def test_r2_stock_core_import_fallback_exercises_local_lineage_walk(tmp_path, home, store, monkeypatch):
    """Note 11: exercise the real ImportError fallback in _compression_lineage_on (and read-only busy fallback)
    when hermes_state_route_unlink, conversation_idle_for_unlink and unlink_route are absent (stock core)."""
    import sys
    from gateway.session import SessionStore

    root = store.get_or_create_session(_source())
    root_id = root.session_id
    db = _db(store)
    db.append_message(root_id, "user", "root")
    db.end_session(root_id, "compression")
    mid_id = db.create_session("stock-mid", "matrix", session_key=root.session_key, chat_id=ROOM, chat_type="dm",
                               user_id=OWNER, parent_session_id=root_id)
    db.end_session(mid_id, "compression")
    tip_id = db.create_session("stock-tip", "matrix", session_key=root.session_key, chat_id=ROOM, chat_type="dm",
                               user_id=OWNER, parent_session_id=mid_id)
    db.append_message(tip_id, "user", "tip")
    assert store.advance_compression_session(root.session_key, root_id, tip_id) is not None

    monkeypatch.setitem(sys.modules, "hermes_state_route_unlink", None)
    for cls in type(db).__mro__:
        if "conversation_idle_for_unlink" in cls.__dict__:
            monkeypatch.delattr(cls, "conversation_idle_for_unlink")
    assert not hasattr(db, "conversation_idle_for_unlink")
    monkeypatch.delattr(SessionStore, "unlink_route", raising=False)

    # 1. Direct fallback lineage walk covers root -> mid -> tip.
    with db._read_ctx() as conn:
        assert set(rl._compression_lineage_on(conn, tip_id)) == {root_id, mid_id, tip_id}

    # 2. Fallback busy() catches queued admission on root_id.
    with closing(sqlite3.connect(db.db_path)) as conn:
        conn.execute("INSERT INTO session_admissions (admission_id, request_id, principal_id, target_session_id,"
                     " lineage_json, payload_json, payload_digest, intent, status) VALUES"
                     " ('adm-stock', 'req-stock', 'p', ?, '[]', '{}', 'd', 'queue', 'queued')", (root_id,))
        conn.commit()
    adapter = Adapter(store)
    plan = rl.cleanup_plan(store, adapter, ROOM, OWNER)
    assert rl.busy(adapter.gateway_runner, plan.routes[0]) is True

    # 3. Fallback protected() catches root_id named in config.yaml.
    scope = nr.scope_from(SECRETS.get)
    assert scope is not None
    (home / "config.yaml").write_text(f"pinned: '{root_id}'\n")
    assert rl.protected(ROOM, scope, adapter, SECRETS.get, plan) is True
    (home / "config.yaml").unlink()

    # 4. Full leave on stock core (after removing queued work) returns unsupported and makes no POSTs.
    with closing(sqlite3.connect(db.db_path)) as conn:
        conn.execute("DELETE FROM session_admissions WHERE admission_id = 'adm-stock'")
        conn.commit()
    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), adapter, _leave(), hs) == "unsupported"
    assert _posts(hs) == [] and store._entries[root.session_key].session_id == tip_id


@pytest.mark.parametrize(("sub_chat", "expected"), [
    pytest.param(None, "unbound", marks=NEEDS_PATCHED_CORE),
    pytest.param(OTHER, "unbound", marks=NEEDS_PATCHED_CORE),
    (ROOM, "protected"),
])
def test_r3_legacy_kanban_db_without_delivery_mode_handles_rooms_like_stock(
        tmp_path, home, store, sessions, sub_chat, expected):
    """R3 Note 6: an unmigrated legacy kanban.db whose kanban_notify_subs table lacks delivery_mode (and
    delivery_metadata) must NOT silently protect every room; empty or other-room subscriptions allow unlink+leave,
    while a Matrix subscription for ROOM itself protects ROOM (matching stock migration's notify+wake backfill)."""
    with closing(sqlite3.connect(home / "kanban.db")) as conn:
        conn.execute(
            "CREATE TABLE kanban_notify_subs ("
            " task_id TEXT NOT NULL, platform TEXT NOT NULL, chat_id TEXT NOT NULL,"
            " thread_id TEXT NOT NULL DEFAULT '', PRIMARY KEY (task_id, platform, chat_id, thread_id))")
        if sub_chat is not None:
            conn.execute(
                "INSERT INTO kanban_notify_subs (task_id, platform, chat_id, thread_id)"
                " VALUES ('legacy-1', 'matrix', ?, '')", (sub_chat,))
        conn.commit()

    hs = Homeserver()
    assert _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs) == expected
    if expected == "protected":
        assert all(_alive(store, entry) for entry in sessions.values()) and _posts(hs) == []
    else:
        assert _unlinked(store, sessions["room"]) and len(_posts(hs)) == 2


@NEEDS_PATCHED_CORE
def test_r5_http_client_aclose_error_after_leave_keeps_unbound_outcome(tmp_path, store, sessions, caplog):
    """R5 Note 9: an error closing the HTTP client in _act's finally block after a successful leave/forget must
    not turn the outcome or leave.db settlement into 'error'."""
    hs = Homeserver()

    def rooms(scope):
        client = httpx.AsyncClient(base_url=scope.homeserver, transport=httpx.MockTransport(hs.handler))

        async def broken_close():
            raise RuntimeError("aclose boom (synthetic)")

        client.aclose = broken_close  # type: ignore[method-assign]
        return nr.MatrixRooms(scope, client)

    watcher = rl.LeaveWatcher(lambda: tmp_path / "leave.db", get_secret=SECRETS.get, rooms=rooms, settle_s=0)
    with caplog.at_level(logging.INFO):
        outcome = _deliver(watcher, Adapter(store), _leave(), hs)
    assert outcome == "unbound"
    assert len(_posts(hs)) == 2
    ours = _our_logs(caplog)
    assert len(ours) == 1 and "outcome=unbound" in ours[0] and "bot-leave=forgotten" in ours[0]
    with closing(sqlite3.connect(tmp_path / "leave.db")) as conn:
        row = conn.execute("SELECT state FROM leave WHERE event_key = ?",
                           (rl.departure_key(LEAVE),)).fetchone()
    assert row == ("unbound",)


def test_r5_failed_departure_reopens_ledger_off_event_loop(tmp_path, store, sessions, monkeypatch):
    """R5 Note 9: after an unexpected error in _act, reopening LeaveLedger to settle 'error' must run off the
    event loop (via asyncio.to_thread), never blocking the sync loop thread."""
    import threading

    hs = Homeserver()
    watcher = _watcher(hs, tmp_path)

    async def boom(*_args, **_kwargs):
        raise RuntimeError("unexpected _act failure (synthetic)")

    monkeypatch.setattr(watcher, "_act", boom)
    loop_thread_id = threading.get_ident()
    init_threads: list[int] = []
    real_init = rl.LeaveLedger.__init__

    def track_init(self, path):
        init_threads.append(threading.get_ident())
        return real_init(self, path)

    monkeypatch.setattr(rl.LeaveLedger, "__init__", track_init)
    assert _deliver(watcher, Adapter(store), _leave(), hs) == "error"
    assert len(init_threads) == 2  # once for claim, once for error settle
    assert all(tid != loop_thread_id for tid in init_threads)


# ── multiplexed gateway: real agent.secret_scope (no injected get_secret) ────────────────────────────────────

@pytest.fixture
def multiplex_on(home, monkeypatch):
    """Enable real ``agent.secret_scope`` multiplexing with no scope installed; restore cleanly on teardown."""
    import agent.secret_scope as ss

    try:
        import tui_gateway.launch_profile_policy as lpp
    except ImportError:
        lpp = None
    if lpp is not None and hasattr(lpp, "_snapshot"):
        monkeypatch.setattr(lpp, "_snapshot", None)

    prev_active = ss._MULTIPLEX_ACTIVE
    prev_token = ss.set_secret_scope(None)
    prev_launch_token = ss._LAUNCH_BODY_SCOPE.set(None) if hasattr(ss, "_LAUNCH_BODY_SCOPE") else None
    ss.set_multiplex_active(True)
    try:
        assert ss.is_multiplex_active() is True
        assert ss.current_secret_scope() is None
        yield ss
    finally:
        ss.set_multiplex_active(prev_active)
        if prev_launch_token is not None:
            ss._LAUNCH_BODY_SCOPE.reset(prev_launch_token)
        ss.reset_secret_scope(prev_token)


def _unscoped_watcher(hs, tmp_path):
    """LeaveWatcher with NO injected ``get_secret``: every secret read goes through real ``agent.secret_scope``."""
    def rooms(scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver,
                                                       transport=httpx.MockTransport(hs.handler)))
    return rl.LeaveWatcher(lambda: tmp_path / "leave.db", rooms=rooms, settle_s=0)


def test_multiplex_factory_captures_secret_scope_and_serves_unscoped_event(
        tmp_path, home, store, sessions, multiplex_on, monkeypatch, caplog):
    """Under real multiplexing (no injected get_secret, no scope at sync-event time), factory() captures the
    profile's secret scope and profile_home installed during adapter.connect(), and the sync callback installs
    and resets it around the leave handler without ever reading os.environ."""
    from mautrix.types import StateEvent

    ss = multiplex_on
    # Decoy env values must never be consulted while multiplexing is active.
    monkeypatch.setenv("MATRIX_ALLOWED_USERS", "@decoy:example.invalid")
    monkeypatch.setenv("MATRIX_HOME_ROOM", ROOM)

    hs = Homeserver()
    watcher = _unscoped_watcher(hs, tmp_path)
    native, adapter = NativeClient(), Adapter(store)

    tok = ss.set_secret_scope(SECRETS, profile_home=str(home))
    try:
        watcher.factory(native, adapter)
    finally:
        ss.reset_secret_scope(tok)

    assert ss.current_secret_scope() is None and ss.current_secret_scope_home() is None

    event = _leave()
    hs.events[LEAVE] = dict(event)

    async def deliver():
        assert ss.current_secret_scope() is None
        await native.handlers[0][1](StateEvent.deserialize(dict(event)))
        await watcher.drain()
        assert ss.current_secret_scope() is None and ss.current_secret_scope_home() is None

    with caplog.at_level(logging.INFO):
        asyncio.run(deliver())

    ours = _our_logs(caplog)
    assert len(ours) == 1
    assert "UnscopedSecretError" not in ours[0] and "outcome=error" not in ours[0]
    if PATCHED_CORE:
        assert "outcome=unbound" in ours[0] and "bot-leave=forgotten" in ours[0]
        assert _unlinked(store, sessions["room"]) and _unlinked(store, sessions["thread"])
        assert _alive(store, sessions["other_room"])
        assert _posts(hs) == [
            ("POST", f"/_matrix/client/v3/rooms/{ROOM}/leave"),
            ("POST", f"/_matrix/client/v3/rooms/{ROOM}/forget"),
        ]
    else:
        assert "outcome=unsupported" in ours[0]
        assert ("GET", f"/_matrix/client/v3/rooms/{ROOM}/context/{LEAVE}") in hs.requests
        assert [row[1] for row in _rows(tmp_path)] == ["unsupported"]


def test_multiplex_home_room_secret_read_in_worker_thread_protects_room(
        tmp_path, home, store, sessions, multiplex_on, caplog):
    """The worker-thread secret read in ``protected()`` (``MATRIX_HOME_ROOM`` via ``asyncio.to_thread``) inherits
    the installed secret scope and protects the home room without raising ``UnscopedSecretError``."""
    ss = multiplex_on
    hs = Homeserver()
    watcher = _unscoped_watcher(hs, tmp_path)
    native, adapter = NativeClient(), Adapter(store)

    tok = ss.set_secret_scope(SECRETS | {"MATRIX_HOME_ROOM": ROOM}, profile_home=str(home))
    try:
        watcher.factory(native, adapter)
    finally:
        ss.reset_secret_scope(tok)

    event = _leave()
    hs.events[LEAVE] = dict(event)

    async def deliver():
        await native.handlers[0][1](dict(event))
        await watcher.drain()
        assert ss.current_secret_scope() is None and ss.current_secret_scope_home() is None

    with caplog.at_level(logging.INFO):
        asyncio.run(deliver())

    ours = _our_logs(caplog)
    assert len(ours) == 1 and "outcome=protected" in ours[0] and "UnscopedSecretError" not in ours[0]
    assert [row[1] for row in _rows(tmp_path)] == ["protected"]
    assert all(_alive(store, entry) for entry in sessions.values()) and _posts(hs) == []


def test_multiplex_no_secret_scope_fails_closed_with_clear_outcome(
        tmp_path, home, store, sessions, multiplex_on, monkeypatch, caplog):
    """When multiplexing is active and no valid secret scope was captured or installed (and ``launch_body`` is
    unavailable), the handler never reads ``os.environ``, touches nothing, and fails closed with
    ``outcome=no-secret-scope`` (not an exception class)."""
    import sys

    ss = multiplex_on
    monkeypatch.setitem(sys.modules, "tui_gateway.launch_profile_policy", None)
    for name, value in SECRETS.items():
        monkeypatch.setenv(name, value)

    hs = Homeserver()
    watcher = _unscoped_watcher(hs, tmp_path)
    native, adapter = NativeClient(), Adapter(store)
    watcher.factory(native, adapter)  # wired with NO scope installed

    event = _leave()
    hs.events[LEAVE] = dict(event)

    async def deliver():
        await native.handlers[0][1](dict(event))
        await watcher.drain()
        direct = await watcher.handle(dict(event), adapter, wired_at=time.time() - 60)
        assert ss.current_secret_scope() is None and ss.current_secret_scope_home() is None
        return direct

    with caplog.at_level(logging.INFO):
        direct_outcome = asyncio.run(deliver())

    assert direct_outcome == "no-secret-scope"
    ours = _our_logs(caplog)
    assert len(ours) == 2
    for line in ours:
        assert "outcome=no-secret-scope" in line
        assert "UnscopedSecretError" not in line and "class=" not in line and "outcome=error" not in line
    assert hs.requests == [] and _rows(tmp_path) == []
    assert all(_alive(store, entry) for entry in sessions.values())


def test_multiplex_secret_scope_is_reset_on_exception_and_cancellation_and_never_leaks(
        tmp_path, home, store, sessions, multiplex_on):
    """The installed secret scope is always reset on normal return, caught exception, and uncaught BaseException
    (CancelledError), restoring whatever scope was installed before (None or an outer scope)."""
    ss = multiplex_on
    adapter = Adapter(store)
    observed_in_handler: list[tuple[dict[str, str], str | None]] = []
    mode = {"action": "raise"}

    def rooms(scope):
        observed_in_handler.append((dict(ss.current_secret_scope() or {}), ss.current_secret_scope_home()))
        if mode["action"] == "raise":
            raise RuntimeError("synthetic boom")
        raise asyncio.CancelledError("synthetic cancel")

    watcher = rl.LeaveWatcher(lambda: tmp_path / "leave.db", rooms=rooms, settle_s=0)
    wired_at = time.time() - 60
    profile_home = str(tmp_path / "scoped-home")
    outer_scope = {"OUTER_KEY": "outer-val"}
    outer_home = str(tmp_path / "outer-home")

    native = NativeClient()
    tok = ss.set_secret_scope(SECRETS, profile_home=profile_home)
    try:
        watcher.factory(native, adapter)
    finally:
        ss.reset_secret_scope(tok)

    async def exercise():
        # 1. Normal return (stale) in caller's own context: starts None, ends None.
        assert ss.current_secret_scope() is None and ss.current_secret_scope_home() is None
        outcome = await watcher.handle(
            _leave(event_id="$stale-reset", age=rl.LEAVE_MAX_AGE_S + 30), adapter, wired_at=wired_at,
            secret_scope=SECRETS, secret_scope_home=profile_home)
        assert outcome == "stale"
        assert ss.current_secret_scope() is None and ss.current_secret_scope_home() is None

        # 2. Caught exception inside _act: sees captured scope + profile_home, returns "error", resets to None.
        mode["action"] = "raise"
        outcome = await watcher.handle(
            _leave(event_id="$err-reset"), adapter, wired_at=wired_at,
            secret_scope=SECRETS, secret_scope_home=profile_home)
        assert outcome == "error"
        assert ss.current_secret_scope() is None and ss.current_secret_scope_home() is None
        assert observed_in_handler[-1] == (SECRETS, profile_home)

        # 3. Uncaught BaseException (CancelledError) with an outer scope active: restores outer scope + home.
        outer_tok = ss.set_secret_scope(outer_scope, profile_home=outer_home)
        try:
            mode["action"] = "cancel"
            with pytest.raises(asyncio.CancelledError):
                await watcher.handle(
                    _leave(event_id="$cancel-reset"), adapter, wired_at=wired_at,
                    secret_scope=SECRETS, secret_scope_home=profile_home)
            assert ss.current_secret_scope() == outer_scope
            assert ss.current_secret_scope_home() == outer_home
            assert observed_in_handler[-1] == (SECRETS, profile_home)
        finally:
            ss.reset_secret_scope(outer_tok)

        # 4. Through factory() callback on exception: no leak after drain.
        mode["action"] = "raise"
        await native.handlers[0][1](_leave(event_id="$err-factory"))
        await watcher.drain()
        assert ss.current_secret_scope() is None and ss.current_secret_scope_home() is None
        assert observed_in_handler[-1] == (SECRETS, profile_home)

    asyncio.run(exercise())


def test_multiplex_concurrent_handlers_do_not_see_each_others_scope(tmp_path, store, multiplex_on, caplog):
    """Two profiles wired through the same LeaveWatcher run concurrent leave handlers with no ambient scope:
    each task (and its asyncio.to_thread worker) sees only its own captured scope and profile_home, never the
    other's, and nothing leaks once both finish."""
    ss = multiplex_on
    owner_a, bot_a = "@owner-a:example.invalid", "@bot-a:example.invalid"
    owner_b, bot_b = "@owner-b:example.invalid", "@bot-b:example.invalid"
    room_a, leave_a = "!a:example.invalid", "$leave-a"
    room_b, leave_b = "!b:example.invalid", "$leave-b"
    home_a, home_b = str(tmp_path / "profile-a"), str(tmp_path / "profile-b")
    secrets_a = {
        "MATRIX_ALLOWED_USERS": owner_a, "MATRIX_ALLOWED_ROOMS": MAIN, "MATRIX_E2EE_MODE": "required",
        "MATRIX_HOMESERVER": HOMESERVER, "MATRIX_ACCESS_TOKEN": "token-profile-a",
        "MATRIX_HOME_ROOM": room_a, "PROFILE_MARKER": "A",
    }
    secrets_b = {
        "MATRIX_ALLOWED_USERS": owner_b, "MATRIX_ALLOWED_ROOMS": MAIN, "MATRIX_E2EE_MODE": "required",
        "MATRIX_HOMESERVER": HOMESERVER, "MATRIX_ACCESS_TOKEN": "token-profile-b",
        "MATRIX_HOME_ROOM": room_b, "PROFILE_MARKER": "B",
    }
    ev_a = _leave(event_id=leave_a, room=room_a, user=owner_a)
    ev_b = _leave(event_id=leave_b, room=room_b, user=owner_b)

    profiles = {
        "token-profile-a": ("A", owner_a, bot_a, room_a, leave_a, ev_a),
        "token-profile-b": ("B", owner_b, bot_b, room_b, leave_b, ev_b),
    }
    seen: dict[str, list[tuple[str | None, str | None, str | None]]] = {"A": [], "B": []}
    entered: dict[str, asyncio.Event] = {}

    def make_rooms(scope):
        tag, owner, bot, room, leave_id, ev = profiles[scope.token]
        seen[tag].append((ss.get_secret("PROFILE_MARKER"), ss.get_secret("MATRIX_ACCESS_TOKEN"),
                          ss.current_secret_scope_home()))

        async def transport(request: httpx.Request) -> httpx.Response:
            path = unquote(request.url.path)
            assert request.headers["Authorization"] == f"Bearer {scope.token}"
            if path == "/_matrix/client/v3/account/whoami":
                entered[tag].set()
                other = "B" if tag == "A" else "A"
                await asyncio.wait_for(entered[other].wait(), timeout=5.0)
                seen[tag].append((ss.get_secret("PROFILE_MARKER"), ss.get_secret("MATRIX_ACCESS_TOKEN"),
                                  ss.current_secret_scope_home()))
                thread_view = await asyncio.to_thread(
                    lambda: (ss.get_secret("PROFILE_MARKER"), ss.get_secret("MATRIX_ACCESS_TOKEN"),
                             ss.current_secret_scope_home())
                )
                seen[tag].append(thread_view)
                return httpx.Response(200, json={"user_id": bot})
            if path == f"/_matrix/client/v3/rooms/{room}/event/{leave_id}":
                return httpx.Response(200, json=ev)
            if path == f"/_matrix/client/v3/rooms/{room}/context/{leave_id}":
                state = [{"type": "m.room.create", "state_key": "", "content": {}},
                         _member(room, owner, "join", "$owner-joined"),
                         _member(room, bot, "join")]
                return httpx.Response(200, json={"event": ev, "state": state, "events_before": [], "events_after": []})
            if path == f"/_matrix/client/v3/rooms/{room}/members":
                chunk = [_member(room, bot, "join"), _member(room, owner, "leave", leave_id)]
                return httpx.Response(200, json={"chunk": chunk})
            return httpx.Response(404, json={"errcode": "M_NOT_FOUND"})

        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver,
                                                       transport=httpx.MockTransport(transport)))

    watcher = rl.LeaveWatcher(lambda: tmp_path / "leave.db", rooms=make_rooms, settle_s=0)
    native_a, native_b = NativeClient(), NativeClient()
    adapter_a, adapter_b = Adapter(store), Adapter(store)

    tok_a = ss.set_secret_scope(secrets_a, profile_home=home_a)
    try:
        watcher.factory(native_a, adapter_a)
    finally:
        ss.reset_secret_scope(tok_a)

    tok_b = ss.set_secret_scope(secrets_b, profile_home=home_b)
    try:
        watcher.factory(native_b, adapter_b)
    finally:
        ss.reset_secret_scope(tok_b)

    assert ss.current_secret_scope() is None and ss.current_secret_scope_home() is None

    async def deliver_both():
        entered["A"] = asyncio.Event()
        entered["B"] = asyncio.Event()
        await asyncio.gather(native_a.handlers[0][1](ev_a), native_b.handlers[0][1](ev_b))
        await watcher.drain()
        assert ss.current_secret_scope() is None and ss.current_secret_scope_home() is None

    with caplog.at_level(logging.INFO):
        asyncio.run(deliver_both())

    assert seen["A"] == [("A", "token-profile-a", home_a)] * 3
    assert seen["B"] == [("B", "token-profile-b", home_b)] * 3
    assert sorted(row[1] for row in _rows(tmp_path)) == ["protected", "protected"]
    ours = _our_logs(caplog)
    assert len(ours) == 2 and all("outcome=protected" in line for line in ours)
    assert not any("UnscopedSecretError" in line for line in ours)


def test_multiplex_captured_scope_snapshot_and_empty_scope(
        tmp_path, home, store, sessions, multiplex_on, monkeypatch, caplog):
    """Captured scopes are snapshotted at factory() time (later dict mutations cannot corrupt them), and a
    valid empty scope ``{}`` resolves to ``ignored`` rather than ``no-secret-scope`` or reading ``os.environ``."""
    ss = multiplex_on
    hs = Homeserver()
    adapter = Adapter(store)

    # 1. Snapshot isolation: mutating the caller's dict after factory() leaves the captured scope intact.
    mutable = dict(SECRETS | {"MATRIX_HOME_ROOM": ROOM})
    watcher_snap = _unscoped_watcher(hs, tmp_path)
    native_snap = NativeClient()
    tok = ss.set_secret_scope(mutable, profile_home=str(home))
    try:
        watcher_snap.factory(native_snap, adapter)
    finally:
        ss.reset_secret_scope(tok)
    mutable.clear()

    ev_snap = _leave(event_id="$leave-snap")
    hs.events["$leave-snap"] = dict(ev_snap)
    hs.owner_event[ROOM] = "$leave-snap"

    async def deliver_snap():
        await native_snap.handlers[0][1](dict(ev_snap))
        await watcher_snap.drain()
        assert ss.current_secret_scope() is None

    with caplog.at_level(logging.INFO):
        asyncio.run(deliver_snap())
    assert any("outcome=protected" in line for line in _our_logs(caplog))

    # 2. Empty installed scope {} under multiplexing: does not read os.environ and does not log no-secret-scope.
    caplog.clear()
    for name, value in SECRETS.items():
        monkeypatch.setenv(name, value)
    hs_empty = Homeserver()
    watcher_empty = _unscoped_watcher(hs_empty, tmp_path)
    native_empty = NativeClient()
    tok_empty = ss.set_secret_scope({}, profile_home=str(home))
    try:
        watcher_empty.factory(native_empty, adapter)
    finally:
        ss.reset_secret_scope(tok_empty)

    async def deliver_empty():
        await native_empty.handlers[0][1](_leave(event_id="$leave-empty"))
        await watcher_empty.drain()
        assert ss.current_secret_scope() is None

    with caplog.at_level(logging.INFO):
        asyncio.run(deliver_empty())
    assert _our_logs(caplog) == [] and hs_empty.requests == []


def test_stock_hermes_without_multiplexing_keeps_reading_os_environ(
        tmp_path, home, store, sessions, monkeypatch, caplog):
    """Stock Hermes (multiplex inactive, no scope installed at factory() or event time) behaves identically to
    before: secrets resolve live from ``os.environ`` via ``agent.secret_scope.get_secret``."""
    import agent.secret_scope as ss

    assert not ss.is_multiplex_active()
    assert ss.current_secret_scope() is None
    for name, value in SECRETS.items():
        monkeypatch.setenv(name, value)

    hs = Homeserver()
    watcher = _unscoped_watcher(hs, tmp_path)
    native, adapter = NativeClient(), Adapter(store)
    watcher.factory(native, adapter)
    # Updating os.environ after wiring still takes effect in stock non-multiplex mode.
    monkeypatch.setenv("MATRIX_HOME_ROOM", ROOM)

    event = _leave()
    hs.events[LEAVE] = dict(event)

    async def deliver():
        await native.handlers[0][1](dict(event))
        await watcher.drain()
        assert ss.current_secret_scope() is None

    with caplog.at_level(logging.INFO):
        asyncio.run(deliver())

    ours = _our_logs(caplog)
    assert len(ours) == 1 and "outcome=protected" in ours[0]
    assert [row[1] for row in _rows(tmp_path)] == ["protected"]
    assert all(_alive(store, entry) for entry in sessions.values()) and _posts(hs) == []


def test_multiplex_default_profile_unscoped_factory_uses_launch_body_from_process_home_dotenv(
        tmp_path, home, store, sessions, multiplex_on, caplog):
    """Live default-profile topology under multiplexing: the primary adapter connects with NO secret scope
    installed (so ``factory()`` captures ``None``), and sync events arrive with NO scope installed. With real
    ``agent.secret_scope`` and real ``tui_gateway.launch_profile_policy.launch_body``, secrets resolve from the
    isolated tmp process-home ``.env`` and full leave handling runs."""
    import hermes_constants
    from mautrix.types import StateEvent
    from tui_gateway.launch_profile_policy import launch_body  # noqa: F401 - require real launch_body

    ss = multiplex_on
    assert hermes_constants.get_process_hermes_home() == home
    assert not any(k.startswith("MATRIX_") for k in os.environ)
    (home / ".env").write_text("\n".join(f"{k}={v}" for k, v in SECRETS.items()) + "\n", encoding="utf-8")

    hs = Homeserver()
    watcher = _unscoped_watcher(hs, tmp_path)
    native, adapter = NativeClient(), Adapter(store)
    assert ss.current_secret_scope() is None
    watcher.factory(native, adapter)  # default profile: wired with NO secret scope installed

    event = _leave()
    hs.events[LEAVE] = dict(event)

    async def deliver():
        assert ss.current_secret_scope() is None
        assert ss._LAUNCH_BODY_SCOPE.get() is None
        await native.handlers[0][1](StateEvent.deserialize(dict(event)))
        await watcher.drain()
        assert ss.current_secret_scope() is None
        assert ss._LAUNCH_BODY_SCOPE.get() is None

    with caplog.at_level(logging.INFO):
        asyncio.run(deliver())

    ours = _our_logs(caplog)
    assert len(ours) == 1
    assert "no-secret-scope" not in ours[0] and "UnscopedSecretError" not in ours[0] and "outcome=error" not in ours[0]
    if PATCHED_CORE:
        assert "outcome=unbound" in ours[0] and "bot-leave=forgotten" in ours[0]
        assert _unlinked(store, sessions["room"]) and _unlinked(store, sessions["thread"])
        assert _alive(store, sessions["other_room"])
        assert _posts(hs) == [
            ("POST", f"/_matrix/client/v3/rooms/{ROOM}/leave"),
            ("POST", f"/_matrix/client/v3/rooms/{ROOM}/forget"),
        ]
    else:
        assert "outcome=unsupported" in ours[0]
        assert ("GET", f"/_matrix/client/v3/rooms/{ROOM}/context/{LEAVE}") in hs.requests
        assert [row[1] for row in _rows(tmp_path)] == ["unsupported"]


def test_multiplex_captured_secondary_scope_wins_over_launch_body(
        tmp_path, home, store, sessions, multiplex_on, caplog):
    """A captured secondary-profile scope must always win over ``launch_body()`` and never fall through to the
    launch profile's ``.env`` for missing keys (such as ``MATRIX_HOME_ROOM`` or launch-only secrets)."""
    import hermes_constants
    from tui_gateway.launch_profile_policy import launch_body

    ss = multiplex_on
    assert hermes_constants.get_process_hermes_home() == home
    # Launch (default) profile's .env has DIFFERENT Matrix creds AND marks ROOM as MATRIX_HOME_ROOM.
    launch_env = {
        "MATRIX_ALLOWED_USERS": "@launch-owner:example.invalid",
        "MATRIX_ALLOWED_ROOMS": "!launch-main:example.invalid",
        "MATRIX_E2EE_MODE": "required",
        "MATRIX_HOMESERVER": "https://launch.example.invalid",
        "MATRIX_ACCESS_TOKEN": "launch-only-token",
        "MATRIX_HOME_ROOM": ROOM,
        "LAUNCH_ONLY_SECRET": "from-launch-profile",
    }
    (home / ".env").write_text("\n".join(f"{k}={v}" for k, v in launch_env.items()) + "\n", encoding="utf-8")

    secondary_home = tmp_path / "profiles" / "work"
    secondary_home.mkdir(parents=True)
    observed: list[tuple[str | None, str | None, str | None, str | None, str | None]] = []

    hs = Homeserver()

    def rooms(scope):
        observed.append((
            ss.get_secret("MATRIX_ALLOWED_USERS"),
            ss.get_secret("MATRIX_ACCESS_TOKEN"),
            ss.get_secret("MATRIX_HOME_ROOM"),
            ss.get_secret("LAUNCH_ONLY_SECRET"),
            ss.current_secret_scope_home(),
        ))
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver,
                                                       transport=httpx.MockTransport(hs.handler)))

    watcher = rl.LeaveWatcher(lambda: tmp_path / "leave.db", rooms=rooms, settle_s=0)
    native, adapter = NativeClient(), Adapter(store)
    adapter._owner_profile = "work"

    # Secondary adapter connects inside its own profile scope (no MATRIX_HOME_ROOM, no LAUNCH_ONLY_SECRET).
    tok = ss.set_secret_scope(SECRETS, profile_home=str(secondary_home))
    try:
        watcher.factory(native, adapter)
    finally:
        ss.reset_secret_scope(tok)

    event = _leave()
    hs.events[LEAVE] = dict(event)

    async def deliver():
        # Even if launch_body() is active around delivery, the captured secondary scope must win with zero fall-through.
        with launch_body():
            await native.handlers[0][1](dict(event))
            await watcher.drain()
        assert ss.current_secret_scope() is None
        assert ss._LAUNCH_BODY_SCOPE.get() is None

    with caplog.at_level(logging.INFO):
        asyncio.run(deliver())

    assert observed == [(OWNER, "synthetic-bot-token", None, None, str(secondary_home))]
    ours = _our_logs(caplog)
    assert len(ours) == 1
    # Launch .env set MATRIX_HOME_ROOM=ROOM; since secondary did NOT fall through, ROOM is NOT protected.
    assert "outcome=protected" not in ours[0] and "UnscopedSecretError" not in ours[0]
    expected_outcome = "outcome=unbound" if PATCHED_CORE else "outcome=unsupported"
    assert expected_outcome in ours[0]


def test_multiplex_unscoped_secondary_adapter_never_borrows_launch_body(
        tmp_path, home, store, sessions, multiplex_on, caplog):
    """A secondary adapter (``_owner_profile`` set) wired without a captured scope must fail closed with
    ``outcome=no-secret-scope`` instead of borrowing the launch profile's ``.env`` via ``launch_body()``."""
    import hermes_constants

    ss = multiplex_on
    assert hermes_constants.get_process_hermes_home() == home
    (home / ".env").write_text("\n".join(f"{k}={v}" for k, v in SECRETS.items()) + "\n", encoding="utf-8")

    hs = Homeserver()
    watcher = _unscoped_watcher(hs, tmp_path)
    native, adapter = NativeClient(), Adapter(store)
    adapter._owner_profile = "work"
    watcher.factory(native, adapter)  # secondary adapter wired with NO scope

    event = _leave()
    hs.events[LEAVE] = dict(event)

    async def deliver():
        await native.handlers[0][1](dict(event))
        await watcher.drain()
        assert ss.current_secret_scope() is None and ss._LAUNCH_BODY_SCOPE.get() is None

    with caplog.at_level(logging.INFO):
        asyncio.run(deliver())

    ours = _our_logs(caplog)
    assert len(ours) == 1 and "outcome=no-secret-scope" in ours[0]
    assert "UnscopedSecretError" not in ours[0] and "outcome=error" not in ours[0]
    assert hs.requests == [] and _rows(tmp_path) == []
    assert all(_alive(store, entry) for entry in sessions.values())


# ── Correction 2: empty private owner DM (no conversation/routes yet) ────────────────────────────────────────

@NEEDS_PATCHED_CORE
def test_c2_empty_owner_dm_bot_leaves_and_forgets(tmp_path, store, caplog):
    """(a) Owner creates a private encrypted invite-only DM, sends nothing (no routes in store), and leaves:
    the bot leaves and forgets the room and logs ``outcome=nothing ... bot-leave=forgotten``."""
    hs = Homeserver()
    with caplog.at_level(logging.INFO):
        outcome = _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs)
    assert outcome == "nothing"
    assert _posts(hs) == [
        ("POST", f"/_matrix/client/v3/rooms/{ROOM}/leave"),
        ("POST", f"/_matrix/client/v3/rooms/{ROOM}/forget"),
    ]
    ours = _our_logs(caplog)
    assert len(ours) == 1 and "outcome=nothing" in ours[0] and "bot-leave=forgotten" in ours[0]
    assert [row[1] for row in _rows(tmp_path)] == ["nothing"]


@pytest.mark.parametrize("kind", [
    "home-env", "home-adapter", "allowed-room", "config-room", "cron-room",
    "webhook-room", "kanban-wake", "shared-chat",
])
def test_c2_empty_owner_dm_protected_or_home_room_does_not_leave(tmp_path, home, store, monkeypatch, caplog, kind):
    """(b) Every protection (Home room, allowed rooms, operator config/cron/webhook, Kanban wake sub, Shared Chat)
    still blocks leaving when the room has no routes."""
    hs = Homeserver()
    secrets = dict(SECRETS)
    adapter = Adapter(store)
    event = _leave()

    if kind == "home-env":
        secrets["MATRIX_HOME_ROOM"] = ROOM
    elif kind == "home-adapter":
        adapter = Adapter(store, home_room=ROOM)
    elif kind == "allowed-room":
        event = _leave(room=MAIN)
    elif kind == "config-room":
        (home / "config.yaml").write_text(f"plugins:\n  entries:\n    other:\n      room: '{ROOM}'\n")
    elif kind == "cron-room":
        (home / "cron" / "jobs.json").write_text(json.dumps({"jobs": [{"id": "j1", "origin": {"chat_id": ROOM}}]}))
    elif kind == "webhook-room":
        (home / "webhook_subscriptions.json").write_text(json.dumps([{"chat_id": ROOM}]))
    elif kind == "kanban-wake":
        _write_kanban_sub(home / "kanban.db", chat_id=ROOM, delivery_mode="wake")
    elif kind == "shared-chat":
        monkeypatch.setattr(nr, "_load_config", lambda: _policy(ROOM), raising=False)

    with caplog.at_level(logging.INFO):
        outcome = _deliver(_watcher(hs, tmp_path, secrets), adapter, event, hs)
    expected = "shared" if kind == "shared-chat" else "protected"
    assert outcome == expected and _posts(hs) == []


@pytest.mark.parametrize("phase", ["before", "now", "late"])
def test_c2_empty_owner_dm_with_third_member_does_not_leave(tmp_path, store, phase):
    """(c) A room with a third member (before leave, currently, or joining between checks) is never left."""
    hs = Homeserver()
    if phase == "before":
        hs.others_before[ROOM] = {GUEST: "join"}
        watcher = _watcher(hs, tmp_path)
    elif phase == "now":
        hs.others_now[ROOM] = {GUEST: "invite"}
        watcher = _watcher(hs, tmp_path)
    else:
        real = hs.handler
        looks = []

        async def handler(request):
            if unquote(request.url.path) == f"/_matrix/client/v3/rooms/{ROOM}/members":
                looks.append(1)
                if len(looks) == 2:
                    hs.others_now[ROOM] = {GUEST: "join"}
            return await real(request)

        def rooms(scope):
            return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver,
                                                           transport=httpx.MockTransport(handler)))

        watcher = rl.LeaveWatcher(lambda: tmp_path / "leave.db", get_secret=SECRETS.get, rooms=rooms, settle_s=0)

    assert _deliver(watcher, Adapter(store), _leave(), hs) == "not-dm"
    assert _posts(hs) == []


def test_c2_empty_owner_dm_with_leave_unlinked_dm_false_does_not_leave(tmp_path, store, monkeypatch, caplog):
    """(d) ``leave_unlinked_dm: false`` disables the bot leave on an empty owner DM too."""
    monkeypatch.setattr(nr, "_load_config", lambda: _leave_setting(False), raising=False)
    hs = Homeserver()
    with caplog.at_level(logging.INFO):
        outcome = _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs)
    assert outcome == "nothing" and _posts(hs) == []
    ours = _our_logs(caplog)
    assert len(ours) == 1 and "outcome=nothing" in ours[0]
    expected_bot_leave = "bot-leave=disabled" if PATCHED_CORE else "bot-leave=skipped"
    assert expected_bot_leave in ours[0]


@pytest.mark.parametrize("stage", [
    "before-private",
    pytest.param("before-leave", marks=NEEDS_PATCHED_CORE),
])
def test_c2_empty_owner_dm_rejoin_between_checks_does_not_leave(tmp_path, store, caplog, stage):
    """(e) If the owner rejoins between the confirmation check and the pre-leave check, the bot does not leave."""
    hs = Homeserver()
    if stage == "before-private":
        hs.then[(ROOM, OWNER)] = ["leave", "join"]
    else:
        hs.then[(ROOM, OWNER)] = ["leave", "leave", "join"]
    with caplog.at_level(logging.INFO):
        outcome = _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs)
    assert _posts(hs) == []
    if stage == "before-private":
        assert outcome == "rejoined"
    else:
        assert outcome == "nothing"
        ours = _our_logs(caplog)
        assert len(ours) == 1 and "outcome=nothing" in ours[0] and "bot-leave=rejoined" in ours[0]


@pytest.mark.parametrize("problem", [
    "public", "knock", "missing-join-rule", "unencrypted",
    pytest.param("flipped-before-leave", marks=NEEDS_PATCHED_CORE),
])
def test_c2_empty_owner_dm_not_invite_only_or_unencrypted_does_not_leave(tmp_path, store, caplog, problem):
    """(f) An empty owner DM that is not invite-only (or not encrypted, or flips before ``/leave``) is never left."""
    hs = Homeserver()
    if problem == "public":
        hs.join_rules[ROOM] = "public"
        watcher = _watcher(hs, tmp_path)
    elif problem == "knock":
        hs.join_rules[ROOM] = "knock"
        watcher = _watcher(hs, tmp_path)
    elif problem == "missing-join-rule":
        hs.join_rules[ROOM] = None
        watcher = _watcher(hs, tmp_path)
    elif problem == "unencrypted":
        hs.encryption[ROOM] = None
        watcher = _watcher(hs, tmp_path)
    else:
        rule_checks = []
        rule_path = f"/_matrix/client/v3/rooms/{ROOM}/state/m.room.join_rules/"

        def flip_rule(_request):
            rule_checks.append(1)
            return httpx.Response(200, json={"join_rule": "invite" if len(rule_checks) == 1 else "public"})

        hs.overrides[rule_path] = flip_rule
        watcher = _watcher(hs, tmp_path)

    with caplog.at_level(logging.INFO):
        outcome = _deliver(watcher, Adapter(store), _leave(), hs)
    assert _posts(hs) == []
    if problem == "flipped-before-leave":
        assert outcome == "nothing"
        ours = _our_logs(caplog)
        assert len(ours) == 1 and "outcome=nothing" in ours[0] and "bot-leave=not-invite-only" in ours[0]
    else:
        assert outcome == "not-private"


def test_c2_empty_owner_dm_on_stock_core_without_unlink_route_does_nothing(tmp_path, store, monkeypatch, caplog):
    """(g) Stock core (no ``SessionStore.unlink_route``): leaving an empty owner DM still does nothing at all
    (no ``/leave``, no ``/forget``, ``bot-leave=skipped``)."""
    from gateway.session import SessionStore

    monkeypatch.delattr(SessionStore, "unlink_route", raising=False)
    hs = Homeserver()
    with caplog.at_level(logging.INFO):
        outcome = _deliver(_watcher(hs, tmp_path), Adapter(store), _leave(), hs)
    assert outcome == "nothing" and _posts(hs) == []
    ours = _our_logs(caplog)
    assert len(ours) == 1 and "outcome=nothing" in ours[0] and "bot-leave=skipped" in ours[0]
