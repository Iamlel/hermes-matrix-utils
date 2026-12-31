"""``/newroom <name>`` (and ``!newroom <name>`` from Matrix clients): the owner opens a new private, encrypted room
with the bot, from any DM consisting of exactly the owner and this bot (allowlisted or not, a room this command made
included), in or out of a thread. Anywhere else (a group, a stale DM, a room explicitly opted into Matrix Shared Chat
even once every guest has left) it does and says nothing.

A plugin slash command (``ctx.register_command``), so an idle session dispatches it before any model turn. The Matrix
adapter already turns a known ``!command`` into ``/command``. While a turn is running, the pinned gateway does not
dispatch plugin commands: it queues the text as the next turn (only built-in commands bypass the busy lane, and only
they are dropped from that queue). The plugin's ``pre_llm_call`` hook therefore vetoes such a queued ``/newroom`` turn
(``queued_command_block``): no inference request is made, nothing is run, and the owner is told to send it again.
That veto has no room context, so on the adapter-busy lane its fixed notice is posted in a group too (a known gateway
seam: see README "Queued commands"); every lane the discovery hook sees drops a ``/newroom`` outside the DM instead.
(The pinned ``/help`` lists built-in and skill commands only, not plugin commands.)

It acts only on a native Matrix event, sent by exactly the configured owner, that the adapter classified as a DM, in a
room that is not an explicit Shared Chat room (``shared_chat_room``, checked before any request), whose live roster on
the homeserver is exactly the owner and this bot joined, with nobody else joined, invited or knocking
(``verified_owner_dm``). Until that is verified nothing is replied, claimed or created (a silent no-op).
Which rooms reach the command at all is still the gateway's decision (``MATRIX_ALLOWED_ROOMS``, DM classification,
mention gating): admission grants no privilege here, and this command widens no allowlist. Replies go only to the
verified DM the owner typed the command in. The owner and the bot must share a server: the new room does not federate.

The new room is created by the bot, private and non-federating, Megolm-encrypted from its first event, with guests
forbidden and history limited to joined members. Only the owner is invited, and no power is granted beyond the
defaults.

The triggering event is fetched from the room it was sent in and must be a recent message from the owner. (The gateway hands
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
from collections.abc import Callable, Mapping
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
USAGE = f"Usage: /newroom <name> (1-{TITLE_MAX} characters, one line)."
FAILED = "I couldn't create the room."
UNSURE = ("I couldn't confirm whether the room was created, so I won't try again for this message. Check your invites;"
          " if it's missing, send /newroom again.")
BUSY = "That request is already in progress. If no invite arrives within two minutes, send /newroom again."
TOO_OLD = "That command is too old to act on; send /newroom again."
QUEUED = "That /newroom was not run. If I was replying when you sent it, send it again now that I've finished."
_ROOM_ID = re.compile(r"![!-~]{1,254}")  # any room id form, room-v12 colonless ids included
_EVENT_ID = re.compile(r"\$[!-~]{1,254}")
_MXID = re.compile(r"@[a-z0-9._=/+-]+:[A-Za-z0-9.-]+(:\d+)?")  # an exact, canonical user id (no case folding)
ACTIVE_MEMBERSHIPS = frozenset({"join", "invite", "knock"})  # who is in, or may be let in
INACTIVE_MEMBERSHIPS = frozenset({"leave", "ban"})  # who is out: the only values that count as "not in the room"
KNOWN_MEMBERSHIPS = ACTIVE_MEMBERSHIPS | INACTIVE_MEMBERSHIPS  # anything else makes a roster unknown (fail closed)
SHARED_CHAT = "matrix-shared-chat"  # the Matrix Shared Chat plugin's id: its settings are plugins.entries.<id>
_UNSET = object()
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
    allowed_rooms: frozenset[str]  # gateway admission only (MATRIX_ALLOWED_ROOMS): never a Utils privilege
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
    """Exactly one allowed user (the owner), required E2EE, and a valid HTTPS homeserver origin. The allowed rooms
    (any number, each a well-formed room id) are the gateway's admission list: they are kept only so cleanup can
    protect them, and adding one neither disables Utils nor grants it anything there. Anything else: unavailable
    (fail closed)."""
    users = [u for u in (get_secret("MATRIX_ALLOWED_USERS") or "").split(",") if u.strip()]
    rooms = [r.strip() for r in (get_secret("MATRIX_ALLOWED_ROOMS") or "").split(",") if r.strip()]
    homeserver = (get_secret("MATRIX_HOMESERVER") or "").rstrip("/")
    token = get_secret("MATRIX_ACCESS_TOKEN") or ""
    if (len(users) != 1 or (get_secret("MATRIX_E2EE_MODE") or "") != "required"
            or not _valid_homeserver(homeserver) or not token):
        return None
    owner = users[0].strip()
    if not _MXID.fullmatch(owner) or not all(_ROOM_ID.fullmatch(room) for room in rooms):
        return None
    return Scope(owner, frozenset(rooms), homeserver, token)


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

    async def _get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        response = await self.client.get(path, headers=self.headers, params=params)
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

    async def event(self, room_id: str, event_id: str) -> dict[str, Any]:
        """The event as the homeserver has it in that room ({} when it does not know it)."""
        return await self._get(f"{self._room(room_id)}/event/{quote(event_id, safe='')}") or {}

    async def members(self, room_id: str) -> dict[str, dict[str, Any]] | None:
        """The room's live roster from the homeserver (``/members``: every member's current ``m.room.member`` state),
        by user id. None when it is unknown or ambiguous (no room, a malformed or duplicated entry)."""
        body = await self._get(f"{self._room(room_id)}/members")
        return member_roster((body or {}).get("chunk"), room_id)

    async def context(self, room_id: str, event_id: str) -> dict[str, Any]:
        """``/context/{event}`` with no surrounding events: the event and the room state at it ({} when unknown)."""
        return await self._get(f"{self._room(room_id)}/context/{quote(event_id, safe='')}", {"limit": 0}) or {}

    async def owner_bot_dm(self, room_id: str, owner: str, bot: str) -> bool:
        """The room is, right now, exactly a DM of ``owner`` and ``bot``: both joined, nobody else joined, invited or
        knocking (former members who left or were banned do not count). Unknown: no."""
        roster = await self.members(room_id)
        return roster is not None and is_owner_bot_pair(roster, owner, bot)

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

    async def encryption_algorithm(self, room_id: str) -> str | None:
        """The room's ``m.room.encryption`` ``algorithm`` string, or None when absent or malformed."""
        encryption = await self._get(f"{self._room(room_id)}/state/m.room.encryption/") or {}
        algorithm = encryption.get("algorithm")
        return algorithm if isinstance(algorithm, str) else None

    async def join_rule(self, room_id: str) -> str | None:
        """The room's ``m.room.join_rules`` ``join_rule`` string, or None when absent or malformed."""
        rules = await self._get(f"{self._room(room_id)}/state/m.room.join_rules/") or {}
        rule = rules.get("join_rule")
        return rule if isinstance(rule, str) else None

    async def _post_action(self, path: str) -> None:
        response = await self.client.post(path, json={}, headers=self.headers)
        if response.status_code != 200:
            response.raise_for_status()
            raise Unclear(f"HTTP {response.status_code}")

    async def set_name(self, room_id: str, name: str) -> None:
        """Set the room's ``m.room.name`` (``PUT /rooms/{roomId}/state/m.room.name/``)."""
        response = await self.client.put(f"{self._room(room_id)}/state/m.room.name/", json={"name": name},
                                         headers=self.headers)
        if response.status_code != 200:
            response.raise_for_status()
            raise Unclear(f"HTTP {response.status_code}")

    async def leave(self, room_id: str) -> None:
        """Have the bot leave ``room_id`` (``POST /_matrix/client/v3/rooms/{roomId}/leave``)."""
        await self._post_action(f"{self._room(room_id)}/leave")

    async def forget(self, room_id: str) -> None:
        """Have the bot forget ``room_id`` after leaving (``POST /_matrix/client/v3/rooms/{roomId}/forget``)."""
        await self._post_action(f"{self._room(room_id)}/forget")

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


def member_roster(events: Any, room_id: str) -> dict[str, dict[str, Any]] | None:
    """``m.room.member`` state events by ``state_key``. Other state is skipped. None (unknown) for anything not a list
    of objects, a member entry for another room, a user listed twice, or a membership that is not exactly one of the
    spec's five values (``join``, ``invite``, ``knock``, ``leave``, ``ban``): only ``leave`` and ``ban`` ever count
    as "not in the room", so an unknown or malformed value fails closed instead of reading as a former member."""
    if not isinstance(events, list):
        return None
    roster: dict[str, dict[str, Any]] = {}
    for event in events:
        if not isinstance(event, dict):
            return None
        if event.get("type") != "m.room.member":
            continue
        user, content = event.get("state_key"), event.get("content")
        membership = content.get("membership") if isinstance(content, dict) else None
        if (not isinstance(user, str) or not isinstance(membership, str) or membership not in KNOWN_MEMBERSHIPS
                or user in roster or event.get("room_id", room_id) != room_id):
            return None
        roster[user] = event
    return roster


def membership_of(roster: dict[str, dict[str, Any]], user: str) -> str | None:
    event = roster.get(user)
    return event["content"]["membership"] if event is not None else None


def is_owner_bot_pair(roster: dict[str, dict[str, Any]], owner: str, bot: str) -> bool:
    """Exactly ``owner`` and ``bot`` joined, and nobody else joined, invited or knocking."""
    active = {user for user in roster if membership_of(roster, user) in ACTIVE_MEMBERSHIPS}
    return (owner != bot and active == {owner, bot} and membership_of(roster, owner) == "join"
            and membership_of(roster, bot) == "join")


_shared_chat_named: set[str] = set()  # every room a read of the Shared Chat policy named in this process


def _load_config() -> Any:
    """The active profile's config, read exactly as Shared Chat reads its own settings (the pinned
    ``PluginContext.get_config`` is ``load_config_readonly()`` -> ``plugins.entries.<id>.settings``)."""
    from hermes_cli.config import load_config_readonly

    return load_config_readonly()


def _failed_read(config: Any) -> bool:
    """A config.yaml that could not be read or parsed (the loader then serves a ``FailedConfigRead`` fallback)."""
    try:
        from hermes_cli.config_read_errors import FailedConfigRead
    except Exception:  # noqa: BLE001 - without the marker class, the marker attribute decides
        return getattr(config, "read_error", None) is not None
    return isinstance(config, FailedConfigRead)


def _nested(root: Any, keys: tuple[str, ...], default: Any) -> Any:
    for key in keys:
        if not isinstance(root, Mapping) or key not in root:
            return default
        root = root[key]
    return root


def shared_chat_rooms() -> frozenset[str] | None:
    """The rooms the owner explicitly opted into Matrix Shared Chat: every key of its policy's ``rooms``, read from
    ``plugins.entries.matrix-shared-chat.settings.policy`` (or the legacy ``config`` subtree) exactly as the pinned
    ``PluginContext.get_config("policy")`` serves it to Shared Chat. A room counts whatever its guest list (an
    emptied one included), whether its entry is valid or not (Shared Chat quarantines an invalid room: still its
    room), and whether or not the plugin is loaded. A key is matched as written and stripped.

    Every room named by an earlier read in this process is kept too: Shared Chat keeps quarantining its last good
    rooms when an edit makes the policy invalid, and Utils cannot judge that validity, so a room once named stays
    excluded until the gateway restarts (only ever more exclusion, never less).

    None (unknown, so Utils is unavailable everywhere) when the config could not be read or parsed, or the policy,
    or its ``rooms``, is present but not a mapping: which rooms it names cannot be told."""
    try:
        config = _load_config()
    except Exception:  # noqa: BLE001 - an unreadable config is an unknown opt-in
        return None
    if not isinstance(config, Mapping) or _failed_read(config):
        return None
    entry = _nested(config, ("plugins", "entries", SHARED_CHAT), None)
    policy = None
    if isinstance(entry, Mapping):
        policy = _nested(entry.get("settings"), ("policy",), _UNSET)
        if policy is _UNSET:
            policy = _nested(entry.get("config"), ("policy",), None)
    if policy is not None:
        if not isinstance(policy, Mapping):
            return None
        rooms = policy.get("rooms")
        if rooms is not None and not isinstance(rooms, Mapping):
            return None
        for key in rooms or {}:
            _shared_chat_named.update({str(key), str(key).strip()})
    return frozenset(_shared_chat_named)


def shared_chat_room(room: Any) -> bool:
    """Whether ``room`` is (or, the opt-in being unknown, may be) a Shared Chat room. Utils never acts in one: it is a
    group feature even when every guest has left and the adapter and the live roster would call it a DM."""
    rooms = shared_chat_rooms()
    return rooms is None or room in rooms


async def verified_owner_dm(rooms: MatrixRooms, scope: Scope, room_id: str) -> str | None:
    """The bot's own user id when ``room_id`` is, by the homeserver right now, exactly the owner's DM with this bot;
    None otherwise. Read-only; raises on a lookup failure (callers treat that as "no")."""
    bot = await rooms.whoami()
    if not bot.startswith("@") or ":" not in bot or bot == scope.owner:
        return None
    return bot if await rooms.owner_bot_dm(room_id, scope.owner, bot) else None


def is_owner_room_source(source: Any, owner: str) -> bool:
    """From exactly ``owner`` (not a bot) on Matrix, in a room (any ``!`` id), optionally in a thread whose root is
    an event id (a real thread root, or the adapter's synthetic one: the message itself)."""
    platform = str(getattr(getattr(source, "platform", None), "value", getattr(source, "platform", "")) or "")
    room, thread_id = getattr(source, "chat_id", None), getattr(source, "thread_id", None)
    return (platform == "matrix" and not getattr(source, "is_bot", True) and getattr(source, "user_id", None) == owner
            and isinstance(room, str) and bool(_ROOM_ID.fullmatch(room))
            and (thread_id is None or (isinstance(thread_id, str) and bool(_EVENT_ID.fullmatch(thread_id)))))


def is_owner_dm_source(source: Any, owner: str) -> bool:
    """``is_owner_room_source`` that the Matrix adapter classified as a DM (``chat_type == "dm"``) and that arrived
    natively (not over an upstream relay). Necessary, never sufficient: the adapter's classification can be stale
    and ``SessionSource.chat_type`` defaults to ``"dm"``, so the live roster is always checked too."""
    return (is_owner_room_source(source, owner) and getattr(source, "chat_type", None) == "dm"
            and getattr(source, "delivered_via_upstream_relay", False) is False)


def is_owner_command_source(source: Any, owner: str) -> bool:
    """``is_owner_dm_source`` for a native Matrix message: it carries its event id."""
    event_id = getattr(source, "message_id", None)
    return (is_owner_dm_source(source, owner) and isinstance(event_id, str)
            and bool(_EVENT_ID.fullmatch(event_id)))


@dataclass
class _Progress:
    verified: bool = False  # the room was confirmed to be the owner's DM with this bot: replies may go there
    may_exist: bool = False  # per run: a create for this request may have been sent (by this run or an earlier one)
    claim: tuple[Ledger, str, str] | None = None  # this run's (ledger, key, token), freed on an error if unsent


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

    async def __call__(self, raw_args: str, *, source: Any = None, **_context: Any) -> str | None:
        progress = _Progress()
        try:
            return await self._handle(raw_args, source, progress)
        except Exception as exc:  # noqa: BLE001 - never a fall-through to a model turn; a reply only in the DM
            logger.info("matrix-utils newroom outcome=error class=%s", type(exc).__name__)
            if not progress.verified:
                return None  # not known to be the owner's DM: say nothing there
            return UNSURE if progress.may_exist else FAILED

    @staticmethod
    def _quiet(outcome: str) -> None:
        """Not (provably) the owner's DM with this bot: no reply, no request beyond the read-only checks."""
        logger.info("matrix-utils newroom outcome=%s", outcome)
        return None

    async def _handle(self, raw_args: str, source: Any, progress: _Progress) -> str | None:
        scope = scope_from(self._secret)
        if scope is None:
            return self._quiet("unavailable")
        if not is_owner_command_source(source, scope.owner):
            return self._quiet("not-owner-dm")
        if await asyncio.to_thread(shared_chat_room, source.chat_id):
            return self._quiet("shared-chat")  # an explicit Shared Chat room (or an unknown opt-in): no request at all
        bot_server = server_of(scope.owner)  # the bot's server too: the new room does not federate
        rooms = self._rooms(scope)
        try:
            async with asyncio.timeout(RUN_BUDGET_S):
                return await self._verified(raw_args, source.message_id, source.chat_id, scope, rooms, bot_server,
                                            progress)
        except Exception:
            if progress.claim is not None:
                ledger, key, token = progress.claim
                with contextlib.suppress(Exception):
                    await asyncio.to_thread(ledger.release, key, token)  # only frees a claim that never sent
            raise
        finally:
            await rooms.client.aclose()

    async def _verified(self, raw_args: str, event_id: str, room: str, scope: Scope, rooms: MatrixRooms,
                        via: str, progress: _Progress) -> str | None:
        bot = await verified_owner_dm(rooms, scope, room)
        if bot is None or server_of(bot) != via:
            return self._quiet("not-owner-dm")  # a group, a stale DM, the owner absent, an unreadable roster
        progress.verified = True
        try:
            title = validate_title(raw_args)
        except NewRoomError as exc:
            return str(exc)
        key = request_key(event_id)
        ledger = await asyncio.to_thread(Ledger, self._ledger_path())
        state, value = await asyncio.to_thread(ledger.claim, key, now=time.time())
        if state == "created" and value:
            return f"Room ready: {room_link(value, via)}"  # a re-delivered event: same room, no create
        if state == "busy" or value is None:
            return BUSY  # an overlapping dispatch of the same event holds the claim: no create
        token = value
        progress.claim = (ledger, key, token)
        progress.may_exist = state == "reclaimed"  # a run that died while sending may have created it
        return await self._run(ledger, rooms, scope, room, title, key, event_id, token, via, bot, progress)

    async def _run(self, ledger: Ledger, rooms: MatrixRooms, scope: Scope, room: str, title: str, key: str,
                   event_id: str, token: str, via: str, bot: str, progress: _Progress) -> str | None:
        verdict = await rooms.owner_message(room, event_id, scope.owner, now=time.time())
        if verdict != "ok":
            if progress.may_exist:
                return UNSURE  # an earlier run's room may exist: say so, and keep the claim
            await asyncio.to_thread(ledger.release, key, token)  # only frees a claim that never sent
            return TOO_OLD if verdict == "late" else self._quiet("not-owner-event")  # spoofed or unknown: silent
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
