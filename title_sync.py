"""Mirror ``/title`` (``!title``) onto the Matrix room name in the owner's DM with this bot.

Telegram parity: Hermes already renames a Telegram DM topic when a session is titled. On Matrix the matching surface
is the room's ``m.room.name``. This module never sets a session title itself and never changes how ``/title`` is
handled: ``pre_gateway_dispatch`` only notices an owner's ``/title <name>`` in a room the adapter classified as a DM
and lets the gateway run it unchanged. A background task then waits (bounded) until the session database really holds
that title (so a refused title, a conflict, or a title with no session changes nothing), checks the live roster is
still exactly the owner and this bot, and sets the room name to the stored title. Failures are logged at debug level
and never reach the chat: no reply, no retry, nothing stored.

Not in group rooms, Shared Chat rooms, or for anyone but the configured owner; ``/title`` with no name (show the
title) does nothing here. If the bot lacks the power level to rename the room the homeserver refuses and nothing
happens.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import re
from typing import Any

logger = logging.getLogger(__name__)

_TITLE_TEXT = re.compile(r"\s*/title(?:\s+(.*\S))?\s*\Z", re.IGNORECASE | re.DOTALL)
WAIT_S = 15.0  # how long the title may take to land in the session database
POLL_S = 0.25
_tasks: set[asyncio.Task[Any]] = set()  # strong references: a fire-and-forget task must not be collected early


def title_argument(text: Any) -> str | None:
    """The name in ``/title <name>`` (the adapter already turned ``!title`` into ``/title``); None otherwise."""
    match = _TITLE_TEXT.fullmatch(text) if isinstance(text, str) else None
    return match.group(1) if match and match.group(1) else None


def sanitized(name: str) -> str | None:
    """The title exactly as ``/title`` would store it (Hermes' own sanitizer), or None if it would be refused."""
    try:
        from hermes_state import SessionDB

        return SessionDB.sanitize_title(name)
    except Exception:  # noqa: BLE001 - too long or unsanitizable: /title refuses it, so nothing to mirror
        return None


async def _maybe_await(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


async def _stored_title(gateway: Any, key: str) -> str | None:
    store = getattr(gateway, "session_store", None)
    db = getattr(gateway, "_session_db", None)
    if store is None or db is None:
        return None
    session_id = store.peek_session_id(key)
    if not session_id:
        return None
    return await _maybe_await(db.get_session_title(session_id))


async def mirror_when_stored(gateway: Any, source: Any, key: str, title: str, *, wait_s: float = WAIT_S,
                             poll_s: float = POLL_S) -> bool:
    """Set the room name to ``title`` once the session holds it. True only when the name was set."""
    try:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + wait_s
        while (await _stored_title(gateway, key)) != title:
            if loop.time() >= deadline:
                return False  # /title refused it, or it never landed: the room keeps its name
            await asyncio.sleep(poll_s)
        from . import command_discovery as cd

        scope = cd._owner_dm_scope(source)
        if scope is None:
            return False
        from .newroom import verified_owner_dm

        rooms = cd._matrix_rooms(scope)
        try:
            async with asyncio.timeout(cd.VERIFY_BUDGET_S):
                if await verified_owner_dm(rooms, scope, source.chat_id) is None:
                    return False
                await rooms.set_name(source.chat_id, title)
                return True
        finally:
            await rooms.client.aclose()
    except Exception:  # noqa: BLE001 - best effort, like Hermes' own topic rename
        logger.debug("matrix-utils title: room rename skipped", exc_info=True)
        return False


def schedule(gateway: Any, source: Any, key: str, title: str) -> None:
    task = asyncio.get_running_loop().create_task(mirror_when_stored(gateway, source, key, title))
    _tasks.add(task)
    task.add_done_callback(_tasks.discard)
