"""``/title`` (``!title``) mirrored onto the room name in the owner's DM: offline, a fake homeserver behind
``httpx.MockTransport``, synthetic ids only, never the live Hermes home."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from matrix_utils import command_discovery as cd
from matrix_utils import newroom as nr
from matrix_utils import title_sync as ts

OWNER = "@owner:example.invalid"
OTHER = "@other:example.invalid"
BOT = "@bot:example.invalid"
MAIN = "!main:example.invalid"
GROUP = "!group:example.invalid"


class Homeserver:
    def __init__(self):
        self.rooms = {MAIN: [OWNER, BOT], GROUP: [OWNER, BOT, OTHER]}
        self.names: dict[str, str] = {}
        self.put_status = 200

    def handler(self, request):
        import httpx
        from urllib.parse import unquote

        path = unquote(request.url.path)
        if path == "/_matrix/client/v3/account/whoami":
            return httpx.Response(200, json={"user_id": BOT})
        for room, joined in self.rooms.items():
            if path == f"/_matrix/client/v3/rooms/{room}/members":
                return httpx.Response(200, json={"chunk": [
                    {"type": "m.room.member", "state_key": u, "content": {"membership": "join"}} for u in joined]})
            if path == f"/_matrix/client/v3/rooms/{room}/state/m.room.name/" and request.method == "PUT":
                if self.put_status != 200:
                    return httpx.Response(self.put_status, json={"errcode": "M_FORBIDDEN"})
                import json

                self.names[room] = json.loads(request.content)["name"]
                return httpx.Response(200, json={"event_id": "$name"})
        return httpx.Response(404, json={"errcode": "M_NOT_FOUND"})


class Titles:
    """The session store + session DB parts the mirror reads: key -> session id -> title."""

    def __init__(self):
        self.titles: dict[str, str] = {}

    def peek_session_id(self, key):
        return "sess-1" if key else None

    async def get_session_title(self, session_id):
        return self.titles.get(session_id)


class Gateway:
    def __init__(self, authorized=(OWNER,)):
        self.authorized = set(authorized)
        self.titles = Titles()
        self.session_store = self.titles
        self._session_db = self.titles

    def _is_user_authorized_for_source(self, source):
        return source.user_id in self.authorized

    def _session_key_for_source(self, source):
        return f"agent:main:matrix:dm:{source.chat_id}"

    def _peek_session_state(self, key):
        return SimpleNamespace(persistent=SimpleNamespace(update_prompt_pending=False))


@pytest.fixture
def hs(monkeypatch):
    import httpx
    import agent.secret_scope as secret_scope

    fake = Homeserver()
    monkeypatch.setattr(cd, "_matrix_rooms", lambda scope: nr.MatrixRooms(scope, httpx.AsyncClient(
        base_url=scope.homeserver, transport=httpx.MockTransport(fake.handler))))
    secrets = {"MATRIX_ALLOWED_USERS": OWNER, "MATRIX_ALLOWED_ROOMS": MAIN, "MATRIX_E2EE_MODE": "required",
               "MATRIX_HOMESERVER": "https://matrix.example.invalid", "MATRIX_ACCESS_TOKEN": "synthetic"}
    monkeypatch.setattr(secret_scope, "get_secret", secrets.get)
    monkeypatch.setattr(ts, "WAIT_S", 1.0)
    monkeypatch.setattr(ts, "POLL_S", 0.01)
    return fake


def _source(user=OWNER, chat=MAIN, chat_type="dm"):
    from gateway.config import Platform
    from gateway.session import SessionSource

    return SessionSource(platform=Platform.MATRIX, chat_id=chat, chat_type=chat_type, user_id=user,
                         user_name="Owner", message_id="$e")


def _event(text, source=None):
    from gateway.platforms.base import MessageEvent, MessageType

    kind = MessageType.COMMAND if text.startswith("/") else MessageType.TEXT
    return MessageEvent(text=text, source=source or _source(), message_type=kind, message_id="$e")


async def _dispatch_then_store(gateway, event, stored):
    """The hook, then the gateway's /title storing the title (or not), then wait for the mirror task."""
    result = await cd.pre_gateway_dispatch(event=event, gateway=gateway)
    if stored is not None:
        gateway.titles.titles["sess-1"] = stored
    await asyncio.gather(*list(ts._tasks))
    return result


def test_title_argument_and_sanitizing():
    assert ts.title_argument("/title Trip plans") == "Trip plans"
    assert ts.title_argument("/TITLE   Trip plans  ") == "Trip plans"
    assert ts.title_argument("/title") is None
    assert ts.title_argument("/titles x") is None
    assert ts.title_argument("title x") is None
    assert ts.sanitized("a\u200bb   c") == "ab c"
    assert ts.sanitized("x" * 500) is None


def test_owner_title_in_dm_renames_room_after_it_is_stored(hs):
    gw = Gateway()
    result = asyncio.run(_dispatch_then_store(gw, _event("/title  Trip   plans"), "Trip plans"))
    assert result is None  # the gateway still runs /title itself
    assert hs.names == {MAIN: "Trip plans"}


def test_refused_title_never_renames(hs):
    gw = Gateway()
    asyncio.run(_dispatch_then_store(gw, _event("/title Trip plans"), None))  # e.g. title already in use
    assert hs.names == {}


def test_a_different_stored_title_never_renames(hs):
    gw = Gateway()
    asyncio.run(_dispatch_then_store(gw, _event("/title Trip plans"), "Something else"))
    assert hs.names == {}


def test_show_title_does_nothing(hs):
    gw = Gateway()
    gw.titles.titles["sess-1"] = "Old"
    assert asyncio.run(_dispatch_then_store(gw, _event("/title"), None)) is None
    assert hs.names == {}


@pytest.mark.parametrize("source", [
    _source(user=OTHER),
    _source(chat_type="group"),
    _source(chat=GROUP),  # adapter says DM but the live roster has a third member
])
def test_not_owner_not_dm_or_roster_mismatch_never_renames(hs, source):
    gw = Gateway(authorized=(OWNER, OTHER))
    asyncio.run(_dispatch_then_store(gw, _event("/title Trip plans", source), "Trip plans"))
    assert hs.names == {}


def test_unauthorized_owner_source_never_renames(hs):
    gw = Gateway(authorized=())
    asyncio.run(_dispatch_then_store(gw, _event("/title Trip plans"), "Trip plans"))
    assert hs.names == {}


def test_shared_chat_room_never_renames(hs, monkeypatch):
    monkeypatch.setattr(nr, "shared_chat_room", lambda room: True)
    gw = Gateway()
    asyncio.run(_dispatch_then_store(gw, _event("/title Trip plans"), "Trip plans"))
    assert hs.names == {}


def test_homeserver_refusal_is_silent(hs):
    hs.put_status = 403  # the bot lacks the power level to rename
    gw = Gateway()
    result = asyncio.run(_dispatch_then_store(gw, _event("/title Trip plans"), "Trip plans"))
    assert result is None and hs.names == {}
