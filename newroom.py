"""``/newroom <name>`` (and ``!newroom <name>`` from Matrix clients): the owner opens a new private, encrypted room
with the bot, from the main typed room.

A plugin slash command (``ctx.register_command``), so an idle session dispatches it before any model turn. The Matrix
adapter already turns a known ``!command`` into ``/command``. While a turn is running, the pinned gateway does not
dispatch plugin commands: it queues the text as the next turn (only built-in commands bypass the busy lane, and only
they are dropped from that queue). The plugin's ``pre_llm_call`` hook therefore vetoes such a queued ``/newroom`` turn
(``queued_command_block``): no inference request is made, nothing is run, and the owner is told to send it again. (The pinned ``/help`` lists built-in and skill commands
only, not plugin commands.) It acts only on a native Matrix event, sent by exactly the configured owner, in exactly
the configured main typed room, which must itself be private (invite-only, exactly owner and bot) and encrypted. The
owner and the bot must share a server: the new room does not federate.

The new room is created by the bot, private and non-federating, Megolm-encrypted from its first event, with guests
forbidden and history limited to joined members. Only the owner is invited, and no power is granted beyond the
defaults.

The triggering event is fetched from the main room and must be a recent message from the owner. (The gateway hands
plugin commands only the message's source, so this cannot tell a native message from one the gateway itself replays
under the same event id; such a replay is still bound by the per-event idempotence below.)

Idempotence: one native event (one event id) creates at most one room. A request key, a hash of the event id, is
claimed atomically in a durable ledger before any request (an overlapping dispatch of the same event finds the claim
and makes no call), and it is also stamped into the new room's create event. A run may send the create only while its
own claim stands (it is marked ``sending`` first, under the claim's token). Once any run has marked ``sending``, the
request is never sent again: a later delivery only looks the room up by its stamp (and re-verifies it), and if the
room is not found it answers that it is unsure rather than create. A server can finish a create after its client gave
up, so this turns a possible duplicate into an unresolved request; the owner can always send a new ``/newroom``. A
create the server refuses (4xx) frees the request only after a lookup finds no stamped room, since a server may refuse
after creating (Synapse persists the room before its invite checks).

Room links do not assume ``!opaque:server`` room ids. Room version 12 ids are ``!<hash>`` with no server part, so
the link's ``via`` is the bot's own server, which is joined to the room.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import re
import secrets
import sqlite3
import time
import unicodedata
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit

import httpx

ROOM_ENCRYPTION = "m.megolm.v1.aes-sha2"

logger = logging.getLogger(__name__)

__all__ = ["COMMAND", "NewRoomCommand", "TITLE_MAX", "creation_request", "room_link", "validate_title"]

COMMAND = "newroom"
TITLE_MAX = 64
REQUEST_KEY = "org.matrix_caller.newroom_request"  # in the new room's m.room.create content (a hash only)
MAX_ROOMS_SCANNED = 200  # a stamp lookup over more joined rooms than this is inconclusive (never "not found")
_TIMEOUT_S = 10.0
UNAVAILABLE = "Room creation isn't available here."
NOT_ALLOWED = "Only the owner can create rooms, from the main encrypted room."
USAGE = f"Usage: /newroom <name> (1-{TITLE_MAX} characters, one line)."
FAILED = "I couldn't create the room."
UNSURE = ("I couldn't confirm whether the room was created, so I won't try again for this message. Check your invites;"
          " if it's missing, send /newroom again.")
BUSY = "That request is already in progress. If no invite arrives within two minutes, send /newroom again."
TOO_OLD = "That command is too old to act on; send /newroom again."
QUEUED = "That /newroom was not run. If I was replying when you sent it, send it again now that I've finished."
_COMMAND_TEXT = re.compile(rf"\s*[/!]{COMMAND}(?=\s|$)", re.IGNORECASE)
# Where the gateway's own prefixes can end before the original text of a queued turn (gateway/run_inbound.py
# ``_prepare_inbound_message_text``): every bracketed note it prepends ends ``]\n\n`` (reply context, outermost;
# image, voice, media-file and document notes), channel context ends ``\n\n[New message]\n``, and
# ``_prefix_inbound_sender_context`` puts ``[Name] `` right before the text in shared sessions. Matching more places
# than strictly needed only withholds a turn (the owner is told); matching fewer would let a command reach a model.
_PREFIX_ENDS = re.compile(r'\]\n\n|\n\n\[New message\]\n')
_ATTRIBUTION_END = re.compile(r"\] ")
CLAIM_LEASE_S = 120.0  # a claim older than this belongs to a run that died; if it was sending, its room is looked up
RUN_BUDGET_S = 45.0  # a whole run, every request included; well inside the lease
EVENT_MAX_AGE_S = 600.0  # the triggering message must be this recent (by the server's own timestamp)
MESSAGE_TYPES = frozenset({"m.room.message", "m.room.encrypted"})


class NewRoomError(ValueError):
    pass


def validate_title(raw: str) -> str:
    """One line of 1-``TITLE_MAX`` printable characters: no control or format characters anywhere (so no newline,
    tab, NUL or bidi override), then runs of spaces collapsed."""
    raw = raw or ""
    if any(unicodedata.category(char)[0] == "C" for char in raw):
        raise NewRoomError(USAGE)
    text = " ".join(raw.split())
    if not 1 <= len(text) <= TITLE_MAX:
        raise NewRoomError(USAGE)
    return text


def queued_command_block(user_message: Any, platform: Any) -> dict[str, str] | None:
    """A ``pre_llm_call`` veto for a Matrix turn whose text is a ``/newroom`` (or ``!newroom``) command: the busy lane
    queued it as a model turn. None for anything else."""
    if str(getattr(platform, "value", platform) or "") != "matrix" or not isinstance(user_message, str):
        return None
    return {"action": "block", "message": QUEUED} if any(map(_COMMAND_TEXT.match, _original_text_candidates(
        user_message))) else None


def _original_text_candidates(text: str) -> list[str]:
    """``text`` from each place the gateway's prefixes may end: the start, after a reply or channel-context block,
    and after a ``[Name] `` attribution at any of those."""
    candidates = []
    for start in [0, *(match.end() for match in _PREFIX_ENDS.finditer(text))]:
        segment = text[start:]
        candidates.append(segment)
        if segment.startswith("["):
            first_line = segment.split("\n", 1)[0]
            candidates += [segment[match.end():] for match in _ATTRIBUTION_END.finditer(first_line)]
    return candidates


def request_key(event_id: str) -> str:
    return hashlib.sha256(("newroom:" + event_id).encode()).hexdigest()


def creation_request(title: str, owner: str, key: str) -> dict[str, Any]:
    """The exact ``/createRoom`` body for a private, encrypted, non-federating room."""
    return {
        "name": title, "preset": "private_chat", "visibility": "private", "invite": [owner], "is_direct": False,
        "creation_content": {"m.federate": False, REQUEST_KEY: key},
        "initial_state": [
            {"type": "m.room.encryption", "state_key": "", "content": {"algorithm": ROOM_ENCRYPTION}},
            {"type": "m.room.history_visibility", "state_key": "", "content": {"history_visibility": "joined"}},
            {"type": "m.room.guest_access", "state_key": "", "content": {"guest_access": "forbidden"}},
        ],
        "power_level_content_override": {"invite": 50, "events": {"org.matrix.msc3401.call.member": 0}},
    }


def room_link(room_id: str, via: str) -> str:
    """A matrix.to link that works for any room id form, including colonless room-v12 ids: ``via`` is a server
    joined to the room (the bot's), never parsed out of the room id."""
    return f"https://matrix.to/#/{quote(room_id, safe='!')}?via={quote(via, safe='')}"


def server_of(user_id: str) -> str:
    return user_id.split(":", 1)[1] if ":" in user_id else ""


@dataclass(frozen=True)
class Scope:
    owner: str
    main_room: str
    homeserver: str
    token: str


def _valid_homeserver(url: str) -> bool:
    if not url or not url.isascii() or any(ch.isspace() for ch in url) or "?" in url or "#" in url:
        return False
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError:
        return False
    return (parts.scheme == "https" and bool(parts.hostname) and parts.username is None and parts.password is None
            and parts.path == "" and parts.query == "" and parts.fragment == ""
            and (port is None or 0 < port < 65536))


def scope_from(get_secret: Callable[[str], str | None]) -> Scope | None:
    """Exactly one allowed user (the owner), exactly one allowed room (the main typed room), required E2EE, and a
    valid HTTPS homeserver origin. Anything else: the command is unavailable (fail closed)."""
    users = [u for u in (get_secret("MATRIX_ALLOWED_USERS") or "").split(",") if u.strip()]
    rooms = [r for r in (get_secret("MATRIX_ALLOWED_ROOMS") or "").split(",") if r.strip()]
    homeserver = (get_secret("MATRIX_HOMESERVER") or "").rstrip("/")
    token = get_secret("MATRIX_ACCESS_TOKEN") or ""
    if (len(users) != 1 or len(rooms) != 1 or (get_secret("MATRIX_E2EE_MODE") or "") != "required"
            or not _valid_homeserver(homeserver) or not token):
        return None
    owner, room = users[0].strip(), rooms[0].strip()
    if not re.fullmatch(r"@[a-z0-9._=/+-]+:[A-Za-z0-9.-]+(:\d+)?", owner) or not re.fullmatch(r"![!-~]{1,254}", room):
        return None
    return Scope(owner, room, homeserver, token)


class Ledger:
    """Request key -> state, room id, claim token and time; nothing else (no title, event id or user id).

    ``pending``: claimed, nothing sent. ``sending``: a create may have been sent. ``created``: the room id is known.
    Every decision is one ``BEGIN IMMEDIATE`` transaction, so it is atomic across overlapping dispatch, threads and
    processes. A ``sending`` claim is never deleted."""

    def __init__(self, path: Path) -> None:
        self.path = path
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        path.touch(mode=0o600, exist_ok=True)
        path.chmod(0o600)
        self._write("CREATE TABLE IF NOT EXISTS newroom (request_key TEXT PRIMARY KEY, state TEXT NOT NULL,"
                    " room_id TEXT, token TEXT, updated_at REAL NOT NULL)")

    def _db(self) -> sqlite3.Connection:
        return sqlite3.connect(self.path, timeout=2, isolation_level=None)

    def _write(self, sql: str, args: tuple[Any, ...] = ()) -> int:
        with contextlib.closing(self._db()) as db:
            return db.execute(sql, args).rowcount

    def claim(self, key: str, *, now: float) -> tuple[str, str | None]:
        """(``created``, room id) | (``claimed``, token): nothing was sent | (``reclaimed``, token): a stale
        ``sending`` claim, whose room may exist | (``busy``, None): another dispatch holds a live claim."""
        with contextlib.closing(self._db()) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                row = db.execute("SELECT state, room_id, updated_at FROM newroom WHERE request_key = ?",
                                 (key,)).fetchone()
                token = secrets.token_hex(16)
                if row is None:
                    db.execute("INSERT INTO newroom (request_key, state, token, updated_at) VALUES (?, 'pending', ?, ?)",
                               (key, token, now))
                    outcome: tuple[str, str | None] = ("claimed", token)
                elif row[0] == "created" and row[1]:
                    outcome = ("created", row[1])
                elif now - row[2] < CLAIM_LEASE_S:
                    outcome = ("busy", None)
                else:  # the holder outlived its lease: take the claim over (its token no longer lets it send)
                    db.execute("UPDATE newroom SET token = ?, updated_at = ? WHERE request_key = ?", (token, now, key))
                    outcome = ("reclaimed" if row[0] == "sending" else "claimed", token)
                db.execute("COMMIT")
                return outcome
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise

    def sending(self, key: str, token: str, *, now: float) -> bool:
        """Mark that the create is about to be sent; False if this run no longer holds the claim."""
        return self._write("UPDATE newroom SET state = 'sending', updated_at = ? WHERE request_key = ? AND token = ?"
                           " AND state IN ('pending', 'sending')", (now, key, token)) == 1

    def release(self, key: str, token: str, *, refused: bool = False) -> None:
        """Free a claim of this run that nothing exists for: one that never sent, or (``refused``) whose room was
        looked up and not found and whose create was then clearly refused."""
        states = "('pending', 'sending')" if refused else "('pending')"
        self._write(f"DELETE FROM newroom WHERE request_key = ? AND token = ? AND state IN {states}", (key, token))

    def created(self, key: str, room_id: str) -> None:
        self._write("INSERT INTO newroom (request_key, state, room_id, updated_at) VALUES (?, 'created', ?, ?)"
                    " ON CONFLICT (request_key) DO UPDATE SET state = 'created', room_id = excluded.room_id,"
                    " token = NULL, updated_at = excluded.updated_at", (key, room_id, time.time()))


class Ambiguous(Exception):
    """The request may or may not have reached the server."""


class NotSent(Exception):
    """The request provably never reached the server (no connection was made)."""


class Unclear(Exception):
    """A response the command cannot rely on (a body that is not a JSON object, or a lookup it could not finish)."""


class Refused(Exception):
    """The server clearly refused the create (a 4xx): nothing was created."""


class MatrixRooms:
    """The few Client-Server calls the command needs, with the bot's configured Matrix session."""

    def __init__(self, scope: Scope, client: httpx.AsyncClient | None = None) -> None:
        self.scope = scope
        self.client = client or httpx.AsyncClient(base_url=scope.homeserver, timeout=_TIMEOUT_S, trust_env=False,
                                                  follow_redirects=False)
        self.headers = {"Authorization": f"Bearer {scope.token}"}

    async def _get(self, path: str) -> Any:
        response = await self.client.get(path, headers=self.headers)
        if response.status_code == 404:
            return None
        response.raise_for_status()
        try:
            body = response.json()
        except ValueError:
            raise Unclear("body is not JSON") from None
        if not isinstance(body, dict):
            raise Unclear("body is not an object")
        return body

    def _room(self, room_id: str) -> str:
        return f"/_matrix/client/v3/rooms/{quote(room_id, safe='')}"

    async def whoami(self) -> str:
        user_id = (await self._get("/_matrix/client/v3/account/whoami") or {}).get("user_id")
        return user_id if isinstance(user_id, str) else ""

    async def owner_message(self, room_id: str, event_id: str, owner: str, *, now: float) -> str:
        """``ok``: the event exists in the room, is a message (encrypted or not) sent by the owner, and is recent.
        ``late``: all that, but older than ``EVENT_MAX_AGE_S``. ``no``: anything else."""
        event = await self._get(f"{self._room(room_id)}/event/{quote(event_id, safe='')}") or {}
        sent_at = event.get("origin_server_ts")
        if not (event.get("sender") == owner and event.get("type") in MESSAGE_TYPES
                and event.get("room_id", room_id) == room_id and isinstance(sent_at, int)
                and now - sent_at / 1000 >= -60.0):
            return "no"
        return "ok" if now - sent_at / 1000 <= EVENT_MAX_AGE_S else "late"

    async def is_private_encrypted_pair(self, room_id: str, owner: str, bot: str) -> bool:
        encryption = await self._get(f"{self._room(room_id)}/state/m.room.encryption/") or {}
        rules = await self._get(f"{self._room(room_id)}/state/m.room.join_rules/") or {}
        members = await self._get(f"{self._room(room_id)}/joined_members") or {}
        joined = members.get("joined")
        return (encryption.get("algorithm") == ROOM_ENCRYPTION and rules.get("join_rule") == "invite"
                and isinstance(joined, dict) and set(joined) == {owner, bot})

    async def find_by_key(self, key: str, owner: str, bot: str) -> str | None:
        """The joined room stamped with ``key``, or None only after every joined room was checked. A stamped room
        must still have the shape this command creates; otherwise the lookup is inconclusive (never linked, never
        "not found")."""
        joined = (await self._get("/_matrix/client/v3/joined_rooms") or {}).get("joined_rooms")
        if not isinstance(joined, list):
            raise Unclear("joined rooms")
        if len(joined) > MAX_ROOMS_SCANNED:
            raise Unclear("too many joined rooms to look through")
        for room_id in (r for r in joined if isinstance(r, str)):  # anything else cannot be the stamped room
            create = await self._get(f"{self._room(room_id)}/state/m.room.create/") or {}
            if create.get(REQUEST_KEY) == key:
                if create.get("m.federate") is False and await self.is_new_private_room(room_id, owner, bot):
                    return room_id
                raise Unclear("a stamped room does not have the expected shape")
        return None

    async def is_new_private_room(self, room_id: str, owner: str, bot: str) -> bool:
        """Encrypted, invite-only, the bot joined, the owner invited or joined, and nobody else joined."""
        encryption = await self._get(f"{self._room(room_id)}/state/m.room.encryption/") or {}
        rules = await self._get(f"{self._room(room_id)}/state/m.room.join_rules/") or {}
        joined = (await self._get(f"{self._room(room_id)}/joined_members") or {}).get("joined")
        owner_member = await self._get(f"{self._room(room_id)}/state/m.room.member/{quote(owner, safe='')}") or {}
        return (encryption.get("algorithm") == ROOM_ENCRYPTION and rules.get("join_rule") == "invite"
                and isinstance(joined, dict) and bot in joined and set(joined) <= {owner, bot}
                and owner_member.get("membership") in ("invite", "join"))

    async def create(self, body: dict[str, Any]) -> str:
        try:
            response = await self.client.post("/_matrix/client/v3/createRoom", json=body, headers=self.headers)
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as exc:
            raise NotSent(type(exc).__name__) from None  # no connection was made: the server never saw it
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            raise Ambiguous(type(exc).__name__) from None
        if 400 <= response.status_code < 500:
            raise Refused(f"HTTP {response.status_code}")  # it may still have created the room: look it up
        if response.status_code != 200:
            raise Ambiguous(f"HTTP {response.status_code}")
        try:
            body = response.json()
        except ValueError:
            raise Ambiguous("no room id") from None
        room_id = body.get("room_id") if isinstance(body, dict) else None
        if not isinstance(room_id, str) or not room_id.startswith("!"):
            raise Ambiguous("no room id")
        return room_id


@dataclass
class _Progress:
    may_exist: bool = False  # per run: a create for this request may have been sent (by this run or an earlier one)


class NewRoomCommand:
    """The ``/newroom`` handler. ``source`` is the gateway's ``SessionSource`` for the triggering message."""

    def __init__(self, ledger_path: Callable[[], Path], get_secret: Callable[[str], str | None] | None = None,
                 rooms: Callable[[Scope], MatrixRooms] = MatrixRooms) -> None:
        self._ledger_path = ledger_path
        self._get_secret = get_secret
        self._rooms = rooms

    def _secret(self, name: str) -> str | None:
        if self._get_secret is not None:
            return self._get_secret(name)
        from agent.secret_scope import get_secret

        return get_secret(name)

    async def __call__(self, raw_args: str, *, source: Any = None, **_context: Any) -> str:
        progress = _Progress()
        try:
            return await self._handle(raw_args, source, progress)
        except Exception as exc:  # noqa: BLE001 - any failure is a reply: never a fall-through to a model turn
            logger.info("matrix-utils newroom outcome=error class=%s", type(exc).__name__)
            return UNSURE if progress.may_exist else FAILED

    async def _handle(self, raw_args: str, source: Any, progress: _Progress) -> str:
        scope = scope_from(self._secret)
        if scope is None:
            return UNAVAILABLE
        platform = str(getattr(getattr(source, "platform", None), "value", getattr(source, "platform", "")) or "")
        event_id = getattr(source, "message_id", None)
        if (platform != "matrix" or getattr(source, "is_bot", True) or getattr(source, "user_id", None) != scope.owner
                or getattr(source, "chat_id", None) != scope.main_room or getattr(source, "thread_id", None)
                or not isinstance(event_id, str) or not event_id.startswith("$")):
            return NOT_ALLOWED
        try:
            title = validate_title(raw_args)
        except NewRoomError as exc:
            return str(exc)
        key = request_key(event_id)
        ledger = await asyncio.to_thread(Ledger, self._ledger_path())
        state, value = await asyncio.to_thread(ledger.claim, key, now=time.time())
        via = server_of(scope.owner)  # the bot's server too: a create only proceeds when they match
        if state == "created" and value:
            return f"Room ready: {room_link(value, via)}"  # a re-delivered event: same room, no call
        if state == "busy" or value is None:
            return BUSY  # an overlapping dispatch of the same event holds the claim: no call
        token = value
        progress.may_exist = state == "reclaimed"  # a run that died while sending may have created it
        rooms = self._rooms(scope)
        try:
            async with asyncio.timeout(RUN_BUDGET_S):
                return await self._run(ledger, rooms, scope, title, key, event_id, token, via, progress)
        except Exception:
            with contextlib.suppress(Exception):
                await asyncio.to_thread(ledger.release, key, token)  # only frees a claim that never sent
            raise
        finally:
            await rooms.client.aclose()

    async def _run(self, ledger: Ledger, rooms: MatrixRooms, scope: Scope, title: str, key: str, event_id: str,
                   token: str, via: str, progress: _Progress) -> str:
        bot = await rooms.whoami()
        refusal = None
        if not bot:
            refusal = FAILED
        elif (bot == scope.owner or server_of(bot) != via
                or not await rooms.is_private_encrypted_pair(scope.main_room, scope.owner, bot)):
            refusal = NOT_ALLOWED
        else:
            verdict = await rooms.owner_message(scope.main_room, event_id, scope.owner, now=time.time())
            refusal = None if verdict == "ok" else TOO_OLD if verdict == "late" else NOT_ALLOWED
        if refusal is not None:
            if progress.may_exist:
                return UNSURE  # an earlier run's room may exist: say so, and keep the claim
            await asyncio.to_thread(ledger.release, key, token)  # only frees a claim that never sent
            return refusal
        if progress.may_exist:  # an earlier run sent a create: never send another, only look it up
            found = await rooms.find_by_key(key, scope.owner, bot)
            if found is None:
                return UNSURE
            with contextlib.suppress(Exception):  # the room exists; a later delivery finds it by its stamp again
                await asyncio.to_thread(ledger.created, key, found)
            return f"Room ready: {room_link(found, via)}"
        if not await asyncio.to_thread(ledger.sending, key, token, now=time.time()):
            return BUSY  # this run outlived its lease and another dispatch took the request over
        progress.may_exist = True
        try:
            room_id = await rooms.create(creation_request(title, scope.owner, key))
        except NotSent as exc:
            logger.info("matrix-utils newroom outcome=not-sent class=%s", exc)
            await asyncio.to_thread(ledger.release, key, token, refused=True)  # nothing reached the server
            return FAILED
        except (Refused, Ambiguous) as exc:
            logger.info("matrix-utils newroom outcome=%s class=%s", type(exc).__name__.lower(), exc)
            found = await rooms.find_by_key(key, scope.owner, bot)
            if found is None:
                if isinstance(exc, Refused):  # refused, and no stamped room: nothing exists
                    await asyncio.to_thread(ledger.release, key, token, refused=True)
                    return FAILED
                return UNSURE  # the claim stays: a later delivery only looks the room up again
            room_id = found
        try:
            await asyncio.to_thread(ledger.created, key, room_id)
        except Exception as exc:  # noqa: BLE001 - the room exists; a later delivery finds it by its stamp
            logger.info("matrix-utils newroom outcome=created-unrecorded class=%s", type(exc).__name__)
        logger.info("matrix-utils newroom outcome=created")
        return f"Room ready: {room_link(room_id, via)}"
