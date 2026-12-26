"""The DM-only gate composed with the REAL pinned Matrix adapter's own room classification and admission.

The source handed to ``/newroom`` and discovery is built by ``MatrixAdapter._resolve_message_context`` (the pinned
adapter, unmodified) over a fake mautrix client whose state store plays the adapter's cached member list. The live
roster check talks to a fake homeserver behind ``httpx.MockTransport``. Synthetic ids only; no network.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from urllib.parse import unquote

import httpx
import pytest

from matrix_utils import command_discovery as cd
from matrix_utils import newroom as nr

HOMESERVER = "https://matrix.example.invalid"
OWNER = "@owner:example.invalid"
BOT = "@bot:example.invalid"
GUEST = "@guest:example.invalid"
MAIN = "!main:example.invalid"  # allowlisted group (the old "primary room")
SHARED = "!shared:example.invalid"  # allowlisted Shared Chat group
DM = "!dm:example.invalid"  # not allowlisted: admitted by the adapter's DM exemption only
SECRETS = {"MATRIX_ALLOWED_USERS": OWNER, "MATRIX_ALLOWED_ROOMS": f"{MAIN},{SHARED}", "MATRIX_E2EE_MODE": "required",
           "MATRIX_HOMESERVER": HOMESERVER, "MATRIX_ACCESS_TOKEN": "synthetic-bot-token"}
_SECRETISH = ("TOKEN", "SECRET", "PASSWORD", "API_KEY", "ACCESS_KEY", "PRIVATE_KEY", "CREDENTIAL")


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    for name in list(os.environ):
        if (any(part in name.upper() for part in _SECRETISH) or name.startswith(("MATRIX_", "GATEWAY_"))
                or name.startswith("HERMES_")):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / "hermes_home"))
    monkeypatch.setenv("HOME", str(tmp_path / "user"))
    import agent.secret_scope as secret_scope

    monkeypatch.setattr(secret_scope, "get_secret", lambda name, *a, **k: SECRETS.get(name))


class StateStore:
    """The adapter's cached member lists (mautrix MemoryStateStore stand-in): possibly stale."""

    def __init__(self, cached):
        self.cached = cached

    async def get_members(self, room_id):
        return self.cached.get(room_id)

    async def get_member(self, room_id, user_id):
        return None


class NativeClient:
    def __init__(self, cached):
        self.state_store = StateStore(cached)

    async def get_state_event(self, room_id, event_type):
        raise RuntimeError("no such state")  # unnamed rooms


class Homeserver:
    """The live truth: whoami, ``/members``, the triggering event, createRoom."""

    def __init__(self, live):
        self.live = live
        self.requests: list[tuple[str, str]] = []
        self.created: list[dict] = []

    async def handler(self, request):
        path = unquote(request.url.path)
        self.requests.append((request.method, path))
        if path == "/_matrix/client/v3/account/whoami":
            return httpx.Response(200, json={"user_id": BOT})
        if path == "/_matrix/client/v3/createRoom":
            self.created.append(json.loads(request.content))
            return httpx.Response(200, json={"room_id": "!new1:example.invalid"})
        for room, joined in self.live.items():
            base = f"/_matrix/client/v3/rooms/{room}"
            if path == f"{base}/members":
                return httpx.Response(200, json={"chunk": [
                    {"type": "m.room.member", "state_key": user, "content": {"membership": "join"}} for user in joined]})
            if path.startswith(f"{base}/event/"):
                return httpx.Response(200, json={"type": "m.room.encrypted", "sender": OWNER, "room_id": room,
                                                 "origin_server_ts": int(time.time() * 1000)})
        return httpx.Response(404, json={"errcode": "M_NOT_FOUND"})

    def rooms(self, scope):
        return nr.MatrixRooms(scope, httpx.AsyncClient(base_url=scope.homeserver,
                                                       transport=httpx.MockTransport(self.handler)))


def _adapter(cached):
    from gateway.config import PlatformConfig
    from plugins.platforms.matrix.adapter import MatrixAdapter

    adapter = MatrixAdapter(PlatformConfig(enabled=True, token="synthetic-bot-token", extra={
        "homeserver": HOMESERVER, "user_id": BOT, "allowed_rooms": f"{MAIN},{SHARED}"}))
    adapter._client = NativeClient(cached)
    adapter._background_read_receipt = lambda room_id, event_id: None  # no outbound traffic
    return adapter


async def _source(adapter, room, body="/newroom Trip"):
    """What the real adapter hands the gateway for an owner message in ``room`` (None: it drops it)."""
    if not await adapter._is_allowed_matrix_room_event(room):
        return None
    context = await adapter._resolve_message_context(room, OWNER, "$owner-msg", body, {"body": body}, {})
    return None if context is None else context[-1]


def _newroom(hs, tmp_path, source):
    command = nr.NewRoomCommand(lambda: tmp_path / "newroom.db", get_secret=SECRETS.get, rooms=hs.rooms)
    return asyncio.run(command("Trip", source=source))


def test_an_owner_bot_dm_outside_the_allowlist_is_admitted_classified_dm_and_creates(tmp_path):
    adapter = _adapter({DM: [OWNER, BOT]})
    source = asyncio.run(_source(adapter, DM))
    assert source is not None and source.chat_type == "dm" and source.user_id == OWNER
    hs = Homeserver({DM: [OWNER, BOT]})
    assert _newroom(hs, tmp_path, source) == "Room ready: https://matrix.to/#/!new1%3Aexample.invalid?via=example.invalid"
    assert hs.created == [nr.creation_request("Trip", OWNER, nr.request_key("$owner-msg"))]


@pytest.mark.parametrize("room", [MAIN, SHARED])
def test_an_allowlisted_group_is_admitted_as_a_group_and_utils_does_nothing(tmp_path, room):
    adapter = _adapter({room: [OWNER, BOT, GUEST]})
    source = asyncio.run(_source(adapter, room))
    assert source is not None and source.chat_type == "group"  # gateway admission: yes; Utils privilege: no
    hs = Homeserver({room: [OWNER, BOT, GUEST]})
    assert _newroom(hs, tmp_path, source) is None and hs.requests == []
    bang = asyncio.run(_source(adapter, room, "!m"))
    if bang is not None:  # a bare !m without a mention is dropped by the adapter in a group anyway
        assert asyncio.run(cd.owner_dm_verified(bang)) is False


def test_a_stale_cached_dm_classification_is_caught_by_the_live_roster(tmp_path, monkeypatch):
    adapter = _adapter({DM: [OWNER, BOT]})  # the adapter's cache still says two members
    source = asyncio.run(_source(adapter, DM))
    assert source.chat_type == "dm"
    hs = Homeserver({DM: [OWNER, BOT, GUEST]})  # but a guest has joined
    assert _newroom(hs, tmp_path, source) is None and hs.created == []
    assert all(method == "GET" for method, _ in hs.requests)
    monkeypatch.setattr(cd, "_matrix_rooms", hs.rooms)
    assert asyncio.run(cd.owner_dm_verified(source)) is False


def test_an_unknown_member_count_with_an_m_direct_mark_is_still_checked_live(tmp_path, monkeypatch):
    adapter = _adapter({})  # no cached count: the adapter falls back to m.direct + unnamed
    adapter._dm_rooms[MAIN] = True  # a (possibly stale) m.direct mark on a room that is really a group
    source = asyncio.run(_source(adapter, MAIN))
    assert source.chat_type == "dm"
    hs = Homeserver({MAIN: [OWNER, BOT, GUEST]})
    assert _newroom(hs, tmp_path, source) is None and hs.created == []
    monkeypatch.setattr(cd, "_matrix_rooms", hs.rooms)
    assert asyncio.run(cd.owner_dm_verified(source)) is False


def test_a_non_allowlisted_group_is_not_admitted_by_the_adapter_at_all():
    adapter = _adapter({"!elsewhere:example.invalid": [OWNER, BOT, GUEST]})
    assert asyncio.run(_source(adapter, "!elsewhere:example.invalid")) is None


SHARED_CHAT_CONFIG = {"plugins": {"entries": {"matrix-shared-chat": {"settings": {"policy": {
    "owner": OWNER, "rooms": {SHARED: {"guests": []}}}}}}}}


def test_f3_the_real_adapter_calls_a_guest_empty_shared_chat_room_a_dm_and_utils_still_does_nothing(
        tmp_path, monkeypatch):
    """Every guest left the opted-in room: the pinned adapter now classifies it ``dm`` (<= 2 members) and the live
    roster is exactly owner + bot. The explicit Shared Chat opt-in alone keeps Utils out: no room call at all."""
    monkeypatch.setattr(nr, "_load_config", lambda: SHARED_CHAT_CONFIG, raising=False)
    adapter = _adapter({SHARED: [OWNER, BOT]})
    source = asyncio.run(_source(adapter, SHARED))
    assert source is not None and source.chat_type == "dm"
    hs = Homeserver({SHARED: [OWNER, BOT]})
    assert _newroom(hs, tmp_path, source) is None
    monkeypatch.setattr(cd, "_matrix_rooms", hs.rooms)
    assert asyncio.run(cd.owner_dm_verified(source)) is False
    bang = asyncio.run(_source(adapter, SHARED, "!"))
    from gateway.platforms.event import MessageEvent, MessageType

    gateway = type("G", (), {"_is_user_authorized_for_source": lambda self, s: True})()
    event = MessageEvent(text="!", message_type=MessageType.TEXT, source=bang, message_id="$owner-msg")
    assert asyncio.run(cd.pre_gateway_dispatch(event=event, gateway=gateway)) is None
    assert hs.requests == [] and hs.created == []
