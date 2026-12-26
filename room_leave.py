"""When the configured owner leaves a room that was their DM with this bot, release that DM's route bindings (the room
route and its thread routes), the way Hermes handles a Telegram DM topic deleted in Telegram. No stored conversation is
deleted, ended, archived or relabelled; the returning owner's next prompt in that room starts a fresh conversation.
After every DM route of the room is unlinked (outcome ``unbound``), or when an encrypted, invite-only owner DM had
no DM route yet (outcome ``nothing``, on a core with ``SessionStore.unlink_route``), and unless disabled via
``plugins.entries.matrix-utils.settings.leave_unlinked_dm: false``, the bot itself leaves and then forgets the room
through the plain Matrix client API with its own token (after re-running the last-look checks and confirming the room
is invite-only via ``m.room.join_rules``).

Parity (pinned ``plugins/platforms/telegram/adapter.py::_prune_stale_dm_topic_binding`` ->
``hermes_state_telegram.py::delete_telegram_topic_binding``): once Telegram confirms a topic is gone, the exact
``(profile, chat, thread)`` binding row is deleted, best-effort, and nothing in ``sessions`` or ``messages`` changes; the
old conversation stays listable and resumable. Matrix keeps no binding table; its binding is the gateway route index
entry. A Matrix room id also survives a leave (the owner can come back to it, a Telegram topic id never comes back), and
a route key that is merely popped is re-adopted from the old open row on the next prompt (``SessionStore._route_recover``
-> ``find_latest_gateway_session_for_peer``). So each exact route key is unlinked with the store's own exact-route
operation, ``SessionStore.unlink_route``: a compare-and-swap against the validated entry (in memory and durably) that
drops the binding and persists a recovery barrier in one transaction, so neither key nor peer recovery, nor a stale
routing save, brings the old conversation back to that route; nothing is created, ended or relabelled, and the store
announces it through ``route_named`` (a live view of the old conversation detaches to the apps). The returning owner's
next prompt starts a fresh conversation; ``/resume`` still reaches the old one. Then the runner's own per-route
boundary funnels run for exactly that key (``_clear_conversation_scope``, ``_evict_cached_agent``), best-effort.

Wiring: ``ctx.register_platform_handler("matrix", watcher.factory)``. The Matrix adapter calls the factory with its
mautrix client once the initial sync is done, so membership changes that happened before this process was watching
are never seen as events; a departure must also be recent and no older than the wiring itself (``WIRING_GRACE_S``),
so nothing historical is ever acted on.

What counts: an ``m.room.member`` event whose ``state_key`` and ``sender`` are both the owner (a voluntary leave,
never a kick or a ban), with membership ``leave`` over a previous membership of ``join``. Invites, rejected invites,
kicks, bans, other members and the bot itself are ignored without a request. Then, after a short settle delay:

* the room is not an explicit Matrix Shared Chat room (``shared_chat_room``: never, with no request; re-read before
  each release);
* the homeserver must confirm it: the bot's own session is not the owner, the event exists in that room with the
  same shape, and its previous membership was ``join`` (``unsigned.prev_content``, or the replaced state event);
* the room was exactly the owner's DM with this bot at the leave (``prior_owner_bot_dm``: the room state at the leave
  event, from ``/context``, has the bot joined and nobody but the owner and the bot joined, invited or knocking);
  "the bot is alone now" is never taken as evidence, and no adapter or ``m.direct`` cache is trusted; a membership
  value other than the spec's five makes that state unknown (only ``leave``/``ban`` count as out);
* the current roster corroborates it (``current_view``: the owner's current member event is exactly this leave, the
  bot is joined, nobody else is joined, invited or knocking), checked again after everything else;
* each departure event acts at most once (a private ledger keeps only a hash of the event id and an outcome).

Which bindings (``_candidates``): the gateway's DM-typed routes for exactly that Matrix room whose origin is the owner,
in this adapter's profile, under the very key the store routes that origin to. Group-typed routes, other rooms, other
profiles, other platforms and detached keys are never touched, nor is any other route naming the same session id.

Kept, never retargeted: every allowed room (``MATRIX_ALLOWED_ROOMS``), the home room (``MATRIX_HOME_ROOM`` or the
adapter's home channel), a route whose database is unknown, and a room or route session (including any earlier segment
in its compression lineage) that operator config (``config.yaml``), cron jobs (``cron/jobs.json``), webhook
subscriptions (``webhook_subscriptions.json``), or wake-capable Kanban subscriptions (``kanban.db``
``kanban_notify_subs``) name; an unreadable file or database names everything. A route with running
or queued work (the runner's running slot, or the core's ``require_idle``: queued/started/unknown admissions, live
workers, a turn lease or compression lock) stays bound (``partial``). Right before each release, with no await in
between, the whole plan is re-derived and must still be the validated one (``changed`` otherwise).
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import hashlib
import logging
import sqlite3
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from . import newroom as _newroom
from .newroom import (_EVENT_ID, _ROOM_ID, ACTIVE_MEMBERSHIPS, ROOM_ENCRYPTION, MatrixRooms, Scope, member_roster,
                      membership_of, scope_from, shared_chat_room)

logger = logging.getLogger(__name__)

__all__ = ["LEAVE_SETTING", "LeaveWatcher", "leave_unlinked_dm_enabled", "owner_self_leave"]

PLUGIN_ID = "matrix-utils"
LEAVE_SETTING = "leave_unlinked_dm"
LEAVE_SETTLE_S = 5.0  # a quick rejoin inside this window keeps the binding
LEAVE_MAX_AGE_S = 600.0  # a departure older than this (by the server's clock) is never acted on
WIRING_GRACE_S = 5.0  # nor one from before the watcher was wired (beyond this much clock slack)
FUTURE_SKEW_S = 60.0
DB_BUSY_RETRY_DELAY_S = 0.25  # bounded pause before the single retry on SQLite write-lock contention


def _is_db_busy(exc: BaseException) -> bool:
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


def leave_unlinked_dm_enabled() -> bool:
    """Whether the bot should leave and forget an owner DM after every DM route of it is unlinked.

    Read from ``plugins.entries.matrix-utils.settings.leave_unlinked_dm`` (falling back to the legacy ``config``
    subtree), through the same read-only config loader the plugin uses for Shared Chat. Default is True (on).
    An unreadable config or a malformed setting value fails closed (False: do not leave)."""
    try:
        config = _newroom._load_config()
    except Exception:  # noqa: BLE001 - unreadable config: fail closed (do not leave)
        return False
    if not isinstance(config, Mapping) or _newroom._failed_read(config):
        return False
    plugins = config.get("plugins")
    if plugins is not None and not isinstance(plugins, Mapping):
        return False
    entries = plugins.get("entries") if isinstance(plugins, Mapping) else None
    if entries is not None and not isinstance(entries, Mapping):
        return False
    entry = entries.get(PLUGIN_ID) if isinstance(entries, Mapping) else None
    if entry is None:
        return True
    if not isinstance(entry, Mapping):
        return False
    settings = entry.get("settings")
    if settings is not None and not isinstance(settings, Mapping):
        return False
    value = _newroom._nested(settings, (LEAVE_SETTING,), _newroom._UNSET)
    if value is _newroom._UNSET:
        legacy = entry.get("config")
        if legacy is not None and not isinstance(legacy, Mapping):
            return False
        value = _newroom._nested(legacy, (LEAVE_SETTING,), _newroom._UNSET)
    if value is _newroom._UNSET:
        return True
    return value if isinstance(value, bool) else False


def _membership(content: Any) -> str | None:
    value = content.get("membership") if isinstance(content, Mapping) else None
    return value if isinstance(value, str) else None


def _is_owner_member_event(event: Mapping[str, Any], owner: str, membership: str) -> bool:
    return (event.get("type") == "m.room.member" and event.get("state_key") == owner and event.get("sender") == owner
            and _membership(event.get("content")) == membership)


def owner_self_leave(event: Any, owner: str) -> bool:
    """A voluntary ``join`` -> ``leave`` of ``owner`` by ``owner``, with well-formed room and event ids."""
    if not isinstance(event, Mapping):
        return False
    unsigned = event.get("unsigned")
    previous = unsigned.get("prev_content") if isinstance(unsigned, Mapping) else None
    room, event_id = event.get("room_id"), event.get("event_id")
    return (_is_owner_member_event(event, owner, "leave") and _membership(previous) == "join"
            and isinstance(room, str) and bool(_ROOM_ID.fullmatch(room))
            and isinstance(event_id, str) and bool(_EVENT_ID.fullmatch(event_id)))


def _fresh(event: Mapping[str, Any], *, now: float, wired_at: float) -> bool:
    stamp = event.get("origin_server_ts")
    if not isinstance(stamp, int) or isinstance(stamp, bool):
        return False
    sent = stamp / 1000
    return sent >= wired_at - WIRING_GRACE_S and now - sent <= LEAVE_MAX_AGE_S and sent - now <= FUTURE_SKEW_S


class LeaveLedger:
    """Departure key (a hash of the event id) -> outcome. One row per departure: a replay finds it and does nothing."""

    def __init__(self, path: Path) -> None:
        self.path = path
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        path.touch(mode=0o600, exist_ok=True)
        path.chmod(0o600)
        self._write("CREATE TABLE IF NOT EXISTS leave (event_key TEXT PRIMARY KEY, state TEXT NOT NULL,"
                    " updated_at REAL NOT NULL)")

    def _write(self, sql: str, args: tuple[Any, ...] = ()) -> int:
        with contextlib.closing(sqlite3.connect(self.path, timeout=2, isolation_level=None)) as db:
            return db.execute(sql, args).rowcount

    def claim(self, key: str) -> bool:
        return self._write("INSERT OR IGNORE INTO leave (event_key, state, updated_at) VALUES (?, 'claimed', ?)",
                           (key, time.time())) == 1

    def settle(self, key: str, state: str) -> None:
        self._write("UPDATE leave SET state = ?, updated_at = ? WHERE event_key = ?", (state, time.time(), key))


def departure_key(event_id: str) -> str:
    return hashlib.sha256(("leave:" + event_id).encode()).hexdigest()


def _others_active(roster: Mapping[str, Any], owner: str, bot: str) -> bool:
    return any(user not in (owner, bot) and membership_of(roster, user) in ACTIVE_MEMBERSHIPS for user in roster)


async def prior_owner_bot_dm(rooms: MatrixRooms, room: str, event_id: str, owner: str, bot: str) -> bool:
    """Positive evidence that, at the owner's leave, the room was exactly the owner's DM with this bot: the room
    state at that event (``/context/{leave}?limit=0``, no filter, so full state) has the bot joined, the owner
    joined (the state before the event) or left by exactly this event (the state after it), and nobody else
    joined, invited or knocking. The owner's own leave changes no one else's membership, so either reading of
    "the state at the event" gives the same answer for everyone else. Anything missing or malformed: False."""
    context = await rooms.context(room, event_id)
    event = context.get("event")
    if (not isinstance(event, Mapping) or event.get("event_id") != event_id or event.get("room_id", room) != room
            or not _is_owner_member_event(event, owner, "leave")):
        return False
    roster = member_roster(context.get("state"), room)
    if roster is None or owner not in roster:
        return False
    owner_then = membership_of(roster, owner)
    owner_ok = owner_then == "join" or (owner_then == "leave" and roster[owner].get("event_id") == event_id)
    return owner_ok and membership_of(roster, bot) == "join" and not _others_active(roster, owner, bot)


async def current_view(rooms: MatrixRooms, room: str, event_id: str, owner: str, bot: str) -> str:
    """The live roster corroborates the departure: ``ok`` when the owner's current member event is exactly this
    leave, the bot is still joined, and nobody else is joined, invited or knocking. ``rejoined``: the owner's
    current membership is another event (back in, or a later leave of its own). ``not-dm``: the room is not the
    bot's alone now. ``unconfirmed``: the roster is unknown or malformed."""
    roster = await rooms.members(room)
    if roster is None or owner not in roster:
        return "unconfirmed"
    if membership_of(roster, owner) != "leave" or roster[owner].get("event_id") != event_id:
        return "rejoined"
    if membership_of(roster, bot) != "join" or _others_active(roster, owner, bot):
        return "not-dm"
    return "ok"


async def confirm_departure(rooms: MatrixRooms, room: str, event_id: str, owner: str, bot: str) -> str:
    """``ok`` | ``unconfirmed`` (the homeserver does not vouch for an owner join -> leave) | ``not-dm`` (not
    positively the owner's DM with this bot at the leave, or not the bot's alone now) | ``rejoined`` (the owner's
    current membership is not this leave)."""
    if not bot or bot == owner:
        return "unconfirmed"
    event = await rooms.event(room, event_id)
    if (not _is_owner_member_event(event, owner, "leave") or event.get("room_id", room) != room
            or event.get("event_id", event_id) != event_id):
        return "unconfirmed"
    unsigned = event.get("unsigned") if isinstance(event.get("unsigned"), Mapping) else {}
    previous = unsigned.get("prev_content")
    if previous is None:
        replaced = unsigned.get("replaces_state")
        if isinstance(replaced, str) and _EVENT_ID.fullmatch(replaced):
            before = await rooms.event(room, replaced)
            if before.get("type") == "m.room.member" and before.get("state_key") == owner:
                previous = before.get("content")
    if _membership(previous) != "join":
        return "unconfirmed"
    if not await prior_owner_bot_dm(rooms, room, event_id, owner, bot):
        return "not-dm"
    return await current_view(rooms, room, event_id, owner, bot)


def _platform_name(value: Any) -> str:
    return str(getattr(value, "value", value) or "")


class Kept(Exception):
    """A route (or the whole cleanup) is kept; ``reason`` is an outcome-only label, never an id."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Route:
    """One DM route binding of the room, as validated: ``entry`` a snapshot of the store's entry (key, the session it
    names, origin), ``live`` the store's own entry object at that moment (what the release compares by identity),
    ``db`` the database owning the key."""

    entry: Any
    live: Any
    db: Any


@dataclass(frozen=True)
class Plan:
    """``routes``: the room's DM route bindings. ``unknown``: a route's database cannot be resolved (protected)."""

    routes: tuple[Route, ...] = ()
    unknown: bool = False


def _candidates(entries: list[Any], store: Any, adapter: Any, room: str, owner: str) -> list[Any]:
    targets = []
    for entry in entries:
        origin = getattr(entry, "origin", None)
        if (origin is None or _platform_name(getattr(origin, "platform", None)) != "matrix"
                or getattr(origin, "chat_id", None) != room or getattr(origin, "user_id", None) != owner
                or getattr(origin, "chat_type", None) != "dm" or getattr(origin, "detached_route", None)):
            continue
        try:
            if store._generate_session_key(origin) != entry.session_key:
                continue
            probe = adapter.build_source(chat_id=room, chat_type=origin.chat_type, user_id=owner,
                                         thread_id=origin.thread_id)
        except Exception as exc:  # noqa: BLE001 - an entry that cannot be re-derived is not provably this room's
            logger.debug("matrix-utils leave: route not re-derivable class=%s", type(exc).__name__, exc_info=True)
            continue
        if getattr(probe, "profile_route_rejected", False) or (probe.profile or None) != (origin.profile or None):
            continue
        targets.append(entry)
    return targets


def cleanup_plan(store: Any, adapter: Any, room: str, owner: str) -> Plan:
    """The room's DM route bindings (``_candidates``), each with the database owning its key."""
    routes, unknown = [], False
    for live in _candidates(list(store.list_sessions()), store, adapter, room, owner):
        db = store._db_for_key(live.session_key)
        if db is None:
            unknown = True
            continue
        routes.append(Route(copy.copy(live), live, db))
    return Plan(tuple(sorted(routes, key=lambda route: route.entry.session_key)), unknown)


def _signature(plan: Plan, done: set[str]) -> set[tuple[str, str]]:
    return {(r.entry.session_key, r.entry.session_id) for r in plan.routes if r.entry.session_key not in done}


def room_targets(store: Any, adapter: Any, room: str, owner: str) -> list[Any]:
    """The route entries ``cleanup_plan`` would release (see there)."""
    return [route.entry for route in cleanup_plan(store, adapter, room, owner).routes]


def _named_ids(paths: set[Path], ids: set[str]) -> bool:
    """Whether any of ``ids`` appears in any of the operator files (an unreadable one names everything)."""
    for path in paths:
        try:
            if not path.exists():
                continue
            text = path.read_text(encoding="utf-8", errors="replace")
        except Exception:  # noqa: BLE001 - fail closed
            return True
        if any(value in text for value in ids):
            return True
    return False


def _compression_lineage_on(conn: Any, sid: str) -> list[str]:
    """Every session id in ``sid``'s compression lineage on ``conn`` (root through tip), never following forks."""
    try:
        from hermes_state_route_unlink import compression_lineage_on

        return compression_lineage_on(conn, sid)
    except ImportError:
        from hermes_state_compression import _CHAIN_CAP
        from hermes_state_mutation_guards import _continuation_edges

        seen: dict[str, None] = {sid: None}
        frontier = [sid]
        for _ in range(_CHAIN_CAP):
            nxt_frontier: list[str] = []
            for cur in frontier:
                for nxt in _continuation_edges(conn, cur):
                    if nxt and nxt not in seen:
                        seen[nxt] = None
                        nxt_frontier.append(nxt)
            if not nxt_frontier:
                break
            frontier = nxt_frontier
        return list(seen)


def _has_remaining_room_route(store: Any, room: str) -> bool:
    """Whether any non-detached Matrix route for ``room`` is still bound in ``store`` (for example a group-typed
    route from when the room had more members, another user's route, another profile's route, or a fresh DM)."""
    for entry in list(store.list_sessions()):
        origin = getattr(entry, "origin", None)
        if (origin is not None and _platform_name(getattr(origin, "platform", None)) == "matrix"
                and getattr(origin, "chat_id", None) == room and not getattr(origin, "detached_route", None)):
            return True
    return False


async def private_room(rooms: MatrixRooms, room: str) -> bool:
    """True only when ``room`` has Megolm ``m.room.encryption`` AND ``m.room.join_rules`` ``invite``.
    Any other value, missing state, malformed body or request error fails closed (False)."""
    try:
        return (await rooms.encryption_algorithm(room) == ROOM_ENCRYPTION
                and await rooms.join_rule(room) == "invite")
    except Exception:  # noqa: BLE001 - unreadable/error: fail closed
        return False


def _operator_files(homes: set[Path]) -> set[Path]:
    paths = {path for home in homes
             for path in (home / "config.yaml", home / "cron" / "jobs.json", home / "webhook_subscriptions.json")}
    with contextlib.suppress(Exception):
        from cron.jobs import _current_cron_store

        paths.add(Path(_current_cron_store().jobs_file))
    with contextlib.suppress(Exception):
        from hermes_cli.webhook import _subscriptions_path

        paths.add(Path(_subscriptions_path()))
    return paths


def _kanban_db_paths(homes: set[Path]) -> set[Path]:
    """Existing ``kanban.db`` files under *homes* and the shared Kanban root (never creates a file)."""
    candidates: list[Path] = []
    for home in homes:
        candidates.append(home / "kanban.db")
        boards = home / "kanban" / "boards"
        if boards.is_dir():
            for child in boards.iterdir():
                if child.is_dir():
                    candidates.append(child / "kanban.db")
    with contextlib.suppress(Exception):
        from hermes_cli import kanban_db as _kb

        candidates.append(Path(_kb.kanban_db_path()))
        candidates.append(Path(_kb.kanban_home()) / "kanban.db")
        root = Path(_kb.boards_root())
        if root.is_dir():
            for child in root.iterdir():
                if child.is_dir():
                    candidates.append(child / "kanban.db")
    return {candidate.resolve() for candidate in candidates if candidate.exists()}


def _kanban_wake_protected(homes: set[Path], room: str, ids: set[str]) -> bool:
    """True when any Kanban DB has a wake-capable Matrix subscription (``delivery_mode`` in ``('wake',
    'notify+wake')``) targeting ``room`` or naming any of ``ids`` in ``delivery_metadata``. Legacy
    ``kanban_notify_subs`` tables without ``delivery_mode`` treat every Matrix row as wake-capable (matching
    stock migration's ``notify+wake`` backfill) without blocking unrelated rooms. Unreadable DBs fail closed."""
    try:
        db_paths = _kanban_db_paths(homes)
    except Exception:  # noqa: BLE001 - fail closed if boards directory cannot be listed
        return True
    for db_path in db_paths:
        try:
            with contextlib.closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True, timeout=1.0)) as conn:
                cols = {row[1] for row in conn.execute("PRAGMA table_info(kanban_notify_subs)").fetchall()}
                if not cols:
                    continue  # table does not exist in this kanban.db
                if "chat_id" not in cols or "platform" not in cols:
                    return True  # unrecognized schema: fail closed
                meta_col = "delivery_metadata" if "delivery_metadata" in cols else "NULL"
                if "delivery_mode" in cols:
                    sql = (f"SELECT chat_id, {meta_col} FROM kanban_notify_subs "
                           "WHERE LOWER(platform) = 'matrix' AND delivery_mode IN ('wake', 'notify+wake')")
                else:
                    # Pre-delivery_mode schema: stock migration backfills non-TUI rows to 'notify+wake'.
                    sql = f"SELECT chat_id, {meta_col} FROM kanban_notify_subs WHERE LOWER(platform) = 'matrix'"
                for chat_id, meta in conn.execute(sql).fetchall():
                    if chat_id == room:
                        return True
                    if isinstance(meta, str) and any(value in meta for value in ids):
                        return True
        except Exception:  # noqa: BLE001 - unreadable/corrupt kanban.db fails closed
            return True
    return False


def protected(room: str, scope: Scope, adapter: Any, get_secret: Callable[[str], str | None], plan: Plan) -> bool:
    """Any allowed room (``MATRIX_ALLOWED_ROOMS``), the home room, a route whose database is unknown, or a room or a
    route's session (including any earlier segment in its compression lineage) that operator config, cron jobs,
    webhook subscriptions or wake-capable Kanban subscriptions name."""
    home_channel = getattr(getattr(adapter, "config", None), "home_channel", None)
    if plan.unknown or room in scope.allowed_rooms or room in {(get_secret("MATRIX_HOME_ROOM") or "").strip(),
                                                               getattr(home_channel, "chat_id", None)}:
        return True
    from hermes_constants import get_hermes_home

    homes, ids = {Path(get_hermes_home())}, {room}
    for route in plan.routes:
        homes.add(Path(route.db.db_path).parent)
        sid = route.entry.session_id
        if sid:
            ids.add(sid)
            try:
                with route.db._read_ctx() as conn:
                    ids.update(_compression_lineage_on(conn, sid))
            except Exception:  # noqa: BLE001 - unreadable lineage: fail closed
                return True
    clean_ids = {value for value in ids if value}
    return _named_ids(_operator_files(homes), clean_ids) or _kanban_wake_protected(homes, room, clean_ids)


def busy(runner: Any, route: Route) -> bool:
    """A turn running on the route (the runner's running slot), or work the store tracks for the conversation it names
    across its entire compression lineage (root through tip): the core's own idle requirement ``require_idle`` (queued,
    started or unknown admissions, live workers, a transcript turn lease or compression lock), reclaiming any stale
    lock/lease left by a dead process on a writable connection. Unknown: busy."""
    if route.entry.session_key in (getattr(runner, "_running_agents", None) or {}):
        return True
    sid = route.entry.session_id
    checker = getattr(route.db, "conversation_idle_for_unlink", None)
    if callable(checker):
        try:
            return not checker(sid)
        except Exception as exc:  # noqa: BLE001 - busy, a guard, or unreadable: keep the binding
            if _is_db_busy(exc):
                raise  # let _release_all's bounded DB-busy retry handle write-lock contention
            logger.debug("matrix-utils leave: route kept as busy class=%s", type(exc).__name__)
            return True
    from hermes_state_mutation_guards import require_idle

    try:
        with route.db._read_ctx() as conn:
            row = conn.execute("SELECT end_reason FROM sessions WHERE id = ?", (sid,)).fetchone()
            if row is None:
                return True  # a route on a missing row: not provably idle, left as it is
            ids = _compression_lineage_on(conn, sid)
            require_idle(route.db, conn, [value for value in ids if value])
    except Exception as exc:  # noqa: BLE001 - busy, a guard, or unreadable: keep the binding
        logger.debug("matrix-utils leave: route kept as busy class=%s", type(exc).__name__)
        return True
    return False


def release(store: Any, route: Route) -> None:
    """Unlink exactly ``route``'s key with the store's own exact-route operation (``SessionStore.unlink_route``): one
    compare-and-swap against the validated entry, in memory and durably, that drops the binding and persists the
    store's recovery barrier. Nothing is created, ended or relabelled: the old conversation keeps every row, and any
    other route naming it keeps naming it. ``Kept(reason)``: the store left the route as it was (``changed``: another
    writer won the key; ``busy`` / ``scheduled``: work on that conversation; ``unsupported``, also when the pinned core
    has no such operation: never a placeholder conversation instead)."""
    unlink = getattr(store, "unlink_route", None)
    if not callable(unlink):
        raise Kept("unsupported")
    from gateway.session import RouteUnlinkRefused

    try:
        unlink(route.entry.session_key, expected_session_id=route.entry.session_id, expected_entry=route.live)
    except RouteUnlinkRefused as exc:
        raise Kept(exc.reason) from None


def _runner_cleanup_detailed(runner: Any, key: str) -> tuple[bool, bool]:
    """The runner's own per-route boundary funnels for exactly ``key`` (what ``/new`` runs): clear conversation-scoped
    state and evict the cached agent via ``_evict_cached_agent_at_boundary`` (or ``_evict_cached_agent(...,
    commit_memory=True)``) so external memory providers run ``on_session_end`` before clients close. Returns
    ``(cleanup_ok, evict_ok)``."""
    scope_ok, evict_ok = True, True
    clear_scope = getattr(runner, "_clear_conversation_scope", None)
    if callable(clear_scope):
        try:
            clear_scope(key, reason="matrix_owner_left")
        except Exception as exc:  # noqa: BLE001
            scope_ok = False
            logger.debug("matrix-utils leave: runner cleanup failed step=_clear_conversation_scope class=%s",
                         type(exc).__name__)
    evict_boundary = getattr(runner, "_evict_cached_agent_at_boundary", None)
    evict_plain = getattr(runner, "_evict_cached_agent", None)
    if callable(evict_boundary):
        try:
            evict_boundary(key)
        except Exception as exc:  # noqa: BLE001
            evict_ok = False
            logger.debug("matrix-utils leave: runner cleanup failed step=_evict_cached_agent_at_boundary class=%s",
                         type(exc).__name__)
    elif callable(evict_plain):
        try:
            evict_plain(key, commit_memory=True)
        except Exception as exc:  # noqa: BLE001
            evict_ok = False
            logger.debug("matrix-utils leave: runner cleanup failed step=_evict_cached_agent class=%s",
                         type(exc).__name__)
    return scope_ok and evict_ok, evict_ok


def runner_cleanup(runner: Any, key: str) -> bool:
    """Boolean wrapper over ``_runner_cleanup_detailed``."""
    return _runner_cleanup_detailed(runner, key)[0]


def _capture_secret_scope() -> tuple[dict[str, str] | None, str | None]:
    """Snapshot the active profile secret scope (and its stamped ``profile_home``), if one is installed.

    Called from ``LeaveWatcher.factory`` while ``adapter.connect()`` holds the profile scope under multiplexing;
    later Matrix sync-loop callbacks run with no scope installed. Returns ``(None, None)`` when no scope is active
    (stock Hermes without multiplexing, or an unscoped wiring call) or when ``agent.secret_scope`` lacks the
    accessors."""
    try:
        from agent import secret_scope as _ss
    except ImportError:
        return None, None
    get_current = getattr(_ss, "current_secret_scope", None)
    if not callable(get_current):
        return None, None
    mapping = get_current()
    if mapping is None:
        return None, None
    get_home = getattr(_ss, "current_secret_scope_home", None)
    profile_home = get_home() if callable(get_home) else None
    return dict(mapping), profile_home


def _is_secondary_adapter(adapter: Any) -> bool:
    """True when ``adapter`` explicitly declares a non-default owning multiplex profile."""
    owner = getattr(adapter, "_owner_profile", None)
    return isinstance(owner, str) and bool(owner.strip()) and owner.strip() != "default"


@contextlib.contextmanager
def _with_secret_scope(secrets: Mapping[str, str] | None, profile_home: str | None = None, *,
                       allow_launch_body: bool = True):
    """Install a captured profile secret scope around a native-handler run and always reset it on exit (normal
    return, exception, or cancellation). When no scope was captured on a primary (default-profile) adapter, enter
    ``tui_gateway.launch_profile_policy.launch_body()`` if available (matching how core wraps primary-adapter
    messages); a secondary adapter without a captured scope never falls back to the launch profile."""
    if secrets is None:
        if not allow_launch_body:
            yield
            return
        try:
            from tui_gateway.launch_profile_policy import launch_body
        except ImportError:
            yield
            return
        if not callable(launch_body):
            yield
            return
        with launch_body():
            yield
        return
    from agent import secret_scope as _ss

    set_scope = getattr(_ss, "set_secret_scope", None)
    reset_scope = getattr(_ss, "reset_secret_scope", None)
    if not callable(set_scope) or not callable(reset_scope):
        yield
        return
    try:
        token = set_scope(secrets, profile_home=profile_home)
    except TypeError:
        token = set_scope(secrets)
    try:
        yield
    finally:
        reset_scope(token)


def _is_unscoped_secret_error(exc: BaseException) -> bool:
    try:
        from agent.secret_scope import UnscopedSecretError
    except ImportError:
        return False
    return isinstance(exc, UnscopedSecretError)


class LeaveWatcher:
    """The ``register_platform_handler("matrix", ...)`` factory and the per-departure decision."""

    def __init__(self, ledger_path: Callable[[], Path], get_secret: Callable[[str], str | None] | None = None,
                 rooms: Callable[[Scope], MatrixRooms] = MatrixRooms, *, settle_s: float = LEAVE_SETTLE_S,
                 clock: Callable[[], float] = time.time, db_busy_retry_s: float | None = None) -> None:
        self._ledger_path = ledger_path
        self._get_secret = get_secret
        self._rooms = rooms
        self._settle_s = settle_s
        self._clock = clock
        self._db_busy_retry_s = (DB_BUSY_RETRY_DELAY_S if settle_s > 0 else 0.0) if db_busy_retry_s is None else db_busy_retry_s
        self._tasks: set[asyncio.Task] = set()

    def _secret(self, name: str) -> str | None:
        if self._get_secret is not None:
            return self._get_secret(name)
        from agent.secret_scope import get_secret

        return get_secret(name)

    def factory(self, native: Any, adapter: Any) -> None:
        from mautrix.types import EventType

        wired_at = self._clock()
        secret_scope, secret_scope_home = _capture_secret_scope()

        async def on_member(event: Any) -> None:
            raw = event.serialize() if hasattr(event, "serialize") else event
            if not isinstance(raw, Mapping) or _membership(raw.get("content")) != "leave":
                return  # the common case (joins, invites, profile changes): no task at all
            task = asyncio.create_task(self.handle(raw, adapter, wired_at=wired_at, secret_scope=secret_scope,
                                                   secret_scope_home=secret_scope_home))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

        native.add_event_handler(EventType.ROOM_MEMBER, on_member)

    async def drain(self) -> None:
        while self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)

    async def handle(self, event: Mapping[str, Any], adapter: Any, *, wired_at: float,
                     secret_scope: Mapping[str, str] | None = None,
                     secret_scope_home: str | None = None) -> str:
        key = None
        with _with_secret_scope(secret_scope, secret_scope_home,
                                allow_launch_body=not _is_secondary_adapter(adapter)):
            try:
                scope = scope_from(self._secret)
                if scope is None or not owner_self_leave(event, scope.owner):
                    return "ignored"
                if not _fresh(event, now=self._clock(), wired_at=wired_at):
                    return self._log("stale")
                ledger = await asyncio.to_thread(LeaveLedger, self._ledger_path())
                if not await asyncio.to_thread(ledger.claim, departure_key(event["event_id"])):
                    return self._log("replayed")  # an earlier delivery owns this departure
                key = departure_key(event["event_id"])
                outcome = await self._act(scope, event["room_id"], event["event_id"], adapter)
                await asyncio.to_thread(ledger.settle, key, outcome)
                return outcome
            except Exception as exc:  # noqa: BLE001 - never breaks the sync loop
                if _is_unscoped_secret_error(exc):
                    if key is not None:
                        with contextlib.suppress(Exception):
                            def _settle_unscoped() -> None:
                                LeaveLedger(self._ledger_path()).settle(key, "no-secret-scope")

                            await asyncio.to_thread(_settle_unscoped)
                    return self._log("no-secret-scope")
                logger.info("matrix-utils leave outcome=error class=%s", type(exc).__name__)
                if key is not None:  # the claim stays: a failed departure is never retried by a replay
                    with contextlib.suppress(Exception):
                        def _settle_error() -> None:
                            LeaveLedger(self._ledger_path()).settle(key, "error")

                        await asyncio.to_thread(_settle_error)
                return "error"

    async def _act(self, scope: Scope, room: str, event_id: str, adapter: Any) -> str:
        if self._settle_s > 0:
            await asyncio.sleep(self._settle_s)
        if await asyncio.to_thread(shared_chat_room, room):
            return self._log("shared")  # an explicit Shared Chat room (or an unknown opt-in): never a DM, no request
        rooms = self._rooms(scope)
        try:
            bot = await rooms.whoami()
            verdict = await confirm_departure(rooms, room, event_id, scope.owner, bot)
            if verdict != "ok":
                return self._log(verdict)
            runner = getattr(adapter, "gateway_runner", None)
            store = getattr(runner, "session_store", None)
            if store is None:
                return self._log("unrouted")
            plan = await asyncio.to_thread(cleanup_plan, store, adapter, room, scope.owner)
            if await asyncio.to_thread(protected, room, scope, adapter, self._secret, plan):
                return self._log("protected")
            verdict = await current_view(rooms, room, event_id, scope.owner, bot)  # the last look before acting
            if verdict != "ok":  # a rejoin, or someone else in the room, since the first look
                return self._log(verdict)
            if not await private_room(rooms, room):
                return self._log("not-private")
            if not plan.routes:
                if not callable(getattr(store, "unlink_route", None)):
                    return self._log("nothing")
                bot_leave = await self._leave_and_forget(rooms, scope, room, event_id, bot, adapter, store, plan)
                return self._log("nothing", 0, 0, True, bot_leave)
            outcome, released, kept, cleanup_ok, evict_ok = await self._release_all(
                rooms, scope, room, event_id, bot, adapter, store, runner, plan)
            if outcome != "unbound":
                return self._log(outcome, released, kept, cleanup_ok)
            if not evict_ok:
                return self._log(outcome, released, kept, cleanup_ok, "eviction-failed")
            bot_leave = await self._leave_and_forget(rooms, scope, room, event_id, bot, adapter, store, plan)
            return self._log(outcome, released, kept, cleanup_ok, bot_leave)
        finally:
            try:
                await rooms.client.aclose()
            except Exception as exc:  # noqa: BLE001 - teardown must never turn a completed outcome into error
                logger.debug("matrix-utils leave: http client close failed class=%s", type(exc).__name__)

    def _local_leave_guard(self, scope: Scope, room: str, adapter: Any, store: Any, plan: Plan) -> str | None:
        """Local (non-network) checks before leaving: setting on, not Shared Chat, not protected, no remaining
        Matrix route bound to ``room`` (neither a fresh DM route nor a group-typed or other-user route)."""
        if not leave_unlinked_dm_enabled():
            return "disabled"
        if shared_chat_room(room):
            return "shared"
        now = cleanup_plan(store, adapter, room, scope.owner)
        if protected(room, scope, adapter, self._secret, plan) or protected(room, scope, adapter, self._secret, now):
            return "protected"
        if now.routes:
            return "changed"
        if _has_remaining_room_route(store, room):
            return "other-route"
        return None

    async def _leave_and_forget(self, rooms: MatrixRooms, scope: Scope, room: str, event_id: str, bot: str,
                                adapter: Any, store: Any, plan: Plan) -> str:
        """After every DM route of ``room`` is unlinked, re-run the last-look checks (including confirming the room is
        invite-only), then leave and forget ``room`` with the bot's own token. Never retries, never re-joins, and
        never raises."""
        try:
            blocked = await asyncio.to_thread(self._local_leave_guard, scope, room, adapter, store, plan)
            if blocked is not None:
                return blocked
            verdict = await current_view(rooms, room, event_id, scope.owner, bot)
            if verdict != "ok":
                return verdict
        except Exception:  # noqa: BLE001 - fail closed: any recheck failure skips the leave
            return "check-failed"
        try:
            if await rooms.join_rule(room) != "invite":
                return "not-invite-only"
        except Exception:  # noqa: BLE001 - unreadable/missing/error on join_rules: fail closed
            return "not-invite-only"
        try:
            blocked = await asyncio.to_thread(self._local_leave_guard, scope, room, adapter, store, plan)
            if blocked is not None:
                return blocked
        except Exception:  # noqa: BLE001 - fail closed: any recheck failure skips the leave
            return "check-failed"
        try:
            await rooms.leave(room)
        except Exception:  # noqa: BLE001 - leave failed: do not forget and do not retry
            return "leave-failed"
        try:
            await rooms.forget(room)
        except Exception:  # noqa: BLE001 - left already: log it and never re-join
            return "forget-failed"
        return "forgotten"

    def _recheck_and_release(self, scope: Scope, room: str, adapter: Any, store: Any, runner: Any, route: Route,
                             validated: Plan, done: set[str]) -> str | None:
        """One worker-thread call, no await inside: the Shared Chat opt-in, the operator protections and the whole
        plan re-derived (it must equal the validated one, minus the keys already released), then the route's work
        check, then the release. Raises ``Kept`` when the route stays bound."""
        if shared_chat_room(room):
            raise Kept("shared")
        now = cleanup_plan(store, adapter, room, scope.owner)
        if protected(room, scope, adapter, self._secret, now):
            raise Kept("protected")
        if _signature(now, done) != _signature(validated, done):
            raise Kept("changed")
        if busy(runner, route):
            raise Kept("busy")
        return release(store, route)

    async def _release_all(
        self, rooms: MatrixRooms, scope: Scope, room: str, event_id: str, bot: str,
        adapter: Any, store: Any, runner: Any, plan: Plan, *, allow_db_busy_retry: bool = True,
        prior_done: int = 0, prior_kept: int = 0, prior_cleanup_ok: bool = True, prior_evict_ok: bool = True,
    ) -> tuple[str, int, int, bool, bool]:
        """Release each route in turn. Busy or scheduled routes stay bound and the others go on (``partial``). A change,
        a protection, a Shared Chat opt-in or an unsupported route stops everything (``changed`` / ``protected`` /
        ``shared`` / ``unsupported``, or ``partial`` once something was released); a SQLite write-lock contention gets
        one bounded retry with fresh safety gates, then stops (``error``, or ``partial``)."""
        done: set[str] = set()
        kept, cleanup_ok, evict_ok = prior_kept, prior_cleanup_ok, prior_evict_ok
        for route in plan.routes:
            key = route.entry.session_key
            try:
                await asyncio.to_thread(self._recheck_and_release, scope, room, adapter, store, runner, route, plan,
                                        done)
            except Kept as exc:
                if exc.reason in ("busy", "scheduled"):
                    kept += 1
                    continue
                total_done = prior_done + len(done)
                return ("partial" if total_done else exc.reason, total_done, kept, cleanup_ok, evict_ok)
            except Exception as exc:  # noqa: BLE001 - stop on the unexpected (one bounded retry on DB busy)
                total_done = prior_done + len(done)
                if allow_db_busy_retry and _is_db_busy(exc):
                    return await self._retry_after_db_busy(
                        rooms, scope, room, event_id, bot, adapter, store, runner, plan, done,
                        total_done=total_done, kept=kept, cleanup_ok=cleanup_ok, evict_ok=evict_ok)
                logger.info("matrix-utils leave: release failed class=%s", type(exc).__name__)
                return ("partial" if total_done else "error", total_done, kept, cleanup_ok, evict_ok)
            done.add(key)
            step_cleanup_ok, step_evict_ok = _runner_cleanup_detailed(runner, key)
            cleanup_ok = step_cleanup_ok and cleanup_ok
            evict_ok = step_evict_ok and evict_ok
        total_done = prior_done + len(done)
        if not total_done:
            return ("kept", 0, kept, cleanup_ok, evict_ok)
        return ("partial" if kept else "unbound", total_done, kept, cleanup_ok, evict_ok)

    async def _retry_after_db_busy(
        self, rooms: MatrixRooms, scope: Scope, room: str, event_id: str, bot: str,
        adapter: Any, store: Any, runner: Any, plan: Plan, done: set[str], *,
        total_done: int, kept: int, cleanup_ok: bool, evict_ok: bool,
    ) -> tuple[str, int, int, bool, bool]:
        """One bounded retry after SQLite write-lock contention: re-run every safety gate freshly before retrying."""
        if self._db_busy_retry_s > 0:
            await asyncio.sleep(self._db_busy_retry_s)
        try:
            if await asyncio.to_thread(shared_chat_room, room):
                return ("partial" if total_done else "shared", total_done, kept, cleanup_ok, evict_ok)
            fresh_plan = await asyncio.to_thread(cleanup_plan, store, adapter, room, scope.owner)
            if await asyncio.to_thread(protected, room, scope, adapter, self._secret, fresh_plan):
                return ("partial" if total_done else "protected", total_done, kept, cleanup_ok, evict_ok)
            if _signature(fresh_plan, set()) != _signature(plan, done):
                return ("partial" if total_done else "changed", total_done, kept, cleanup_ok, evict_ok)
            verdict = await current_view(rooms, room, event_id, scope.owner, bot)
            if verdict != "ok":
                return ("partial" if total_done else verdict, total_done, kept, cleanup_ok, evict_ok)
            if not await private_room(rooms, room):
                return ("partial" if total_done else "not-private", total_done, kept, cleanup_ok, evict_ok)
        except Exception as exc:  # noqa: BLE001
            logger.info("matrix-utils leave: retry recheck failed class=%s", type(exc).__name__)
            return ("partial" if total_done else "error", total_done, kept, cleanup_ok, evict_ok)
        return await self._release_all(
            rooms, scope, room, event_id, bot, adapter, store, runner, fresh_plan,
            allow_db_busy_retry=False, prior_done=total_done, prior_kept=0,
            prior_cleanup_ok=cleanup_ok, prior_evict_ok=evict_ok)

    @staticmethod
    def _log(outcome: str, released: int = 0, kept: int = 0, cleanup_ok: bool = True,
             bot_leave: str = "skipped") -> str:
        logger.info("matrix-utils leave outcome=%s released=%d kept=%d runner-cleanup=%s bot-leave=%s", outcome,
                    released, kept, "ok" if cleanup_ok else "failed", bot_leave)
        return outcome
