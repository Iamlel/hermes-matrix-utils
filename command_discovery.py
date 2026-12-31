"""Matrix command discovery: a bare ``/`` (or ``!``) lists the commands the owner may run, and ``/m`` (or ``!m``)
lists those starting with ``m``. Nothing is ever run from a listing, not even a single match, and no model turn is
taken. An exact command name always keeps its own meaning.

Only in the owner's DM with this bot: the hook and the listing act only for exactly the configured owner, in a room
the adapter classified as a DM, that is not an explicit Shared Chat room, and whose live roster is exactly the owner
and this bot (``owner_dm_verified``). In a Shared Chat room (or while that opt-in is unknown) the hook returns before
any request, whatever the hook order. Elsewhere it never rewrites: it drops (``skip``) only Utils' reserved forms that
would otherwise become a model turn, be queued for one, or be answered (see ``pre_gateway_dispatch``), with no room
API call for a room the adapter calls a group; and a listing typed by name says nothing.

How it fits the gateway (plugin extension points only; one optional gateway seam for the busy command lane):

* ``pre_gateway_dispatch`` (before auth, never a reply) turns exactly ``/``, ``/<letters>``, ``!`` or
  ``!<letters>`` that is not an exact command into ``/commands-matching <letters>`` in the owner's verified DM, and
  drops Utils' reserved forms outside it. It leaves the message alone when the sender is not authorized (the gateway
  then drops it, with no reply) and when a pending reply prompt would take
  it as its answer (``/update``, clarify, slash-confirm: ``!always`` / ``!cancel`` style answers keep their meaning;
  anything a prompt would not take is still a discovery request). A sender the slash-access policy does not let run
  the listing gets the built-in ``/help`` (always allowed) instead.
* ``/commands-matching`` is a plugin command: the idle gateway dispatches it before any model turn, and it replies with
  the permitted commands. Built-ins are filtered by the gateway's own slash-access policy, plugin commands by the same
  policy (and ``/newroom`` by its own owner scope), skills by the platform's enabled set and, like the
  gateway's own ``/help``, only for senders the policy treats as admins (everyone when gating is off).
* While a turn is running the gateway does not dispatch plugin commands, and it would feed text-type input into the
  running turn (steer / redirect). So a busy ``!`` or ``!m`` is rewritten to the built-in ``/help`` instead, which
  the busy lane dispatches deterministically and every sender may run (Hermes' own permission-filtered catalog,
  without plugin commands or the prefix filter). A bare ``/`` has an empty command word, so it takes that text lane
  too.
* A busy ``/m`` (or a typed ``/commands-matching``) that reaches the gateway while the base adapter's guard is free
  (the gateway-busy lane) passes this hook: ``/help`` in the verified DM, dropped elsewhere. On the adapter-busy lane
  the base adapter hands it to the gateway's busy handler, where the pinned gateway runs no plugin hook: it
  interrupts the running reply (default busy mode), queues the text as the next turn, and ``queued_discovery_block``
  vetoes that turn in ``pre_llm_call`` (no inference; a withheld row is recorded; the fixed notice is posted, in a
  group too: a known seam, see README "Queued commands"). With an optional gateway busy-lane seam, the busy lane
  offers it to this hook first, so nothing is interrupted, queued or recorded.
"""

from __future__ import annotations

import asyncio
import logging
import re
import weakref
from typing import Any

logger = logging.getLogger(__name__)

__all__ = ["LISTING", "ListingCommand", "discovery_token", "pre_gateway_dispatch", "queued_discovery_block"]

LISTING = "commands-matching"
BUILTIN_CATALOG = "help"  # always allowed (slash_access floor) and dispatched mid-run (busy_policy)
MAX_ENTRIES = 60
DESCRIPTION_MAX = 80
UNAVAILABLE = "The command list isn't available right now."
USAGE = f"Usage: /{LISTING} [letters]"
NOT_PERMITTED = "Send `{sign}help` for the commands you can use here."
NOT_HERE = "Command listing is only available in Matrix here; send /help."
QUEUED = "I was busy when that arrived, so nothing was listed or run. Send it again now that I've finished."
SKIP_REASON = "matrix-utils: not the owner's verified DM"
_TOKEN = r"[A-Za-z0-9_-]{0,64}"
_BARE = re.compile(rf"\s*[/!]({_TOKEN})\s*")
_ARGS = re.compile(rf"\s*({_TOKEN})\s*")
_LISTING_TEXT = re.compile(rf"\s*[/!]{LISTING.replace('-', '[-_]')}(?=\s|$)", re.IGNORECASE)  # the gateway accepts _

_gateway: weakref.ref[Any] | None = None  # the running GatewayRunner, as handed to pre_gateway_dispatch
VERIFY_BUDGET_S = 10.0  # the read-only DM check (whoami + the room's live roster), all requests included


def _matrix_rooms(scope: Any) -> Any:
    """The bot's own read-only Client-Server session for the DM check (a seam for offline tests)."""
    from .newroom import MatrixRooms

    return MatrixRooms(scope)


def _dm_source_scope(source: Any) -> Any:
    """The owner scope when ``source`` is the configured owner, native Matrix, in a room the adapter classified
    ``dm`` (no request; the room may still be a Shared Chat room or a stale DM). Else None."""
    from agent.secret_scope import get_secret

    from .newroom import is_owner_dm_source, scope_from

    scope = scope_from(get_secret)
    return scope if scope is not None and is_owner_dm_source(source, scope.owner) else None


def _owner_dm_scope(source: Any) -> Any:
    """The owner scope when ``source`` is, by everything known without a request, the owner's DM with this bot:
    ``_dm_source_scope``, and not an explicit Shared Chat room (nor any room while that opt-in is unknown). Else
    None."""
    from .newroom import shared_chat_room

    scope = _dm_source_scope(source)
    return scope if scope is not None and not shared_chat_room(getattr(source, "chat_id", None)) else None


async def owner_dm_verified(source: Any) -> bool:
    """Whether ``source`` is the owner's DM with this bot right now: the cheap checks above, then the homeserver's
    live roster (exactly the owner and this bot, nobody else joined, invited or knocking). Any doubt: False."""
    try:
        scope = _owner_dm_scope(source)
        if scope is None:
            return False
        from .newroom import verified_owner_dm

        rooms = _matrix_rooms(scope)
        try:
            async with asyncio.timeout(VERIFY_BUDGET_S):
                return await verified_owner_dm(rooms, scope, source.chat_id) is not None
        finally:
            await rooms.client.aclose()
    except Exception:  # noqa: BLE001 - an unreadable roster is not a DM
        logger.debug("matrix-utils discovery: DM check failed", exc_info=True)
        return False


def discovery_token(text: Any) -> str | None:
    """``""`` for a bare ``/`` or ``!``, the lowercased letters for ``/m`` or ``!m``, else None (anything with
    arguments, other characters, or more than one word is ordinary input)."""
    match = _BARE.fullmatch(text) if isinstance(text, str) else None
    return match.group(1).lower() if match else None


def is_exact_command(token: str, gateway: Any = None, *, unsure: bool = True) -> bool:
    """Whether ``token`` already means something to the gateway: a built-in or its alias, a plugin command, a quick
    command, a skill or bundle, or a disabled skill the gateway answers with a hint. When it cannot tell, ``unsure``
    (True for the rewrite: the gateway's own handling then applies unchanged)."""
    if not token:
        return False
    try:
        from agent.skill_bundles import resolve_bundle_command_key
        from agent.skill_commands import get_skill_commands, resolve_slash_key
        from gateway.run import _check_unavailable_skill
        from hermes_cli.commands import is_gateway_known_command, resolve_command
        from plugins.platforms.matrix.adapter import _resolve_matrix_bang_command

        if resolve_command(token) is not None or is_gateway_known_command(token):
            return True
        if gateway is not None and token in (gateway._hm_quick_commands() or {}):
            return True
        if resolve_slash_key(token, get_skill_commands()) is not None or _resolve_matrix_bang_command(token):
            return True
        if resolve_bundle_command_key(token) is not None:
            return True
        return _check_unavailable_skill(token) is not None
    except Exception:
        logger.debug("matrix-utils discovery: could not resolve a command name", exc_info=True)
        return unsure


def _platform(value: Any) -> str:
    return str(getattr(value, "value", value) or "")


def _reply_prompt_takes(gateway: Any, key: str, event: Any) -> bool:
    """Whether a pending reply prompt would consume this text (read-only: the same acceptance rules as the
    gateway's intercepts, ``gateway/run_inbound.py``): a pending ``/update`` takes any text that is no built-in;
    clarify ignores ``/`` text and otherwise takes what its coercion accepts or keeps it armed for (prose on a
    choice prompt cancels it instead); slash-confirm takes only its confirm words, and steps aside while a
    dangerous-command approval blocks."""
    state = gateway._peek_session_state(key)
    if state is not None and getattr(state.persistent, "update_prompt_pending", False):
        return True
    from tools import clarify_gateway, slash_confirm

    text = (getattr(event, "text", None) or "").strip()
    entry = clarify_gateway.get_pending_for_session(key, include_choice_prompts=True)
    if entry is not None and not text.startswith("/"):
        _value, reason = clarify_gateway._coerce_text_response_detailed(entry, text)
        if reason != "prose":
            return True  # answered, or a selection attempt the prompt keeps armed for
    if slash_confirm.get_pending(key):
        from tools.approval import has_blocking_approval

        if not has_blocking_approval(key):
            choice = (gateway._SLASH_CONFIRM_CMD_CHOICES.get(event.get_command())
                      or gateway._slash_confirm_text_choices().get(text.lstrip("!/").lower()))
            return choice is not None
    return False


def _utils_command(text: Any) -> bool:
    """Utils' own slash commands, with or without arguments: ``/newroom …`` and ``/commands-matching …`` (either
    spelling the gateway accepts)."""
    from .newroom import _COMMAND_TEXT

    return (isinstance(text, str) and text.lstrip().startswith("/")
            and bool(_COMMAND_TEXT.match(text) or _LISTING_TEXT.match(text)))


def _skip() -> dict[str, str]:
    return {"action": "skip", "reason": SKIP_REASON}


def _title_to_mirror(text: Any) -> str | None:
    """The sanitized name of a ``/title <name>`` message, or None (no name, refused, not ``/title``)."""
    from .title_sync import sanitized, title_argument

    name = title_argument(text)
    return sanitized(name) if name is not None else None


async def _schedule_title_mirror(event: Any, gateway: Any, source: Any, title: str) -> None:
    """Follow an owner's ``/title <name>`` in the adapter-DM with a room rename (``title_sync``). Never in a Shared
    Chat room, for an unauthorized sender, or when a pending reply prompt would take the text instead."""
    try:
        if _dm_source_scope(source) is None:
            return
        from .newroom import shared_chat_room

        if await asyncio.to_thread(shared_chat_room, getattr(source, "chat_id", None)):
            return
        if not gateway._is_user_authorized_for_source(source):
            return
        key = gateway._session_key_for_source(source)
        if _reply_prompt_takes(gateway, key, event):
            return
        from .title_sync import schedule

        schedule(gateway, source, key, title)
    except Exception:  # noqa: BLE001 - the rename is best effort; /title itself is untouched
        logger.debug("matrix-utils title: not scheduled", exc_info=True)


async def pre_gateway_dispatch(event: Any = None, gateway: Any = None, **_kwargs: Any) -> dict[str, str] | None:
    """In the owner's verified DM, rewrite a discovery request; outside it, drop (``skip``: no reply, no turn)
    exactly Utils' reserved forms that would otherwise become a model turn, be queued for one, or be answered.
    Never replies; leaves everything else (and anything in a Shared Chat room) alone.

    Reserved forms (Matrix text, gateway control allowed, no attachment), for a sender the gateway authorizes and
    no pending prompt would take: a ``/`` or ``/<letters>`` discovery request that is no exact command, and Utils'
    own ``/newroom …`` and ``/commands-matching …``; plus ``!`` and ``!<letters>`` only from the owner in a room the
    adapter classified as a DM (there it is Utils' DM syntax; in a group an unknown ``!`` word is chat text, as the
    adapter itself treats it). Outside the verified DM a reserved form is dropped; Utils' own commands only while a
    turn runs in the owner's adapter-DM (idle, the gateway dispatches them to Utils' handler, which verifies the DM
    itself and is silent elsewhere). A room the adapter calls a group gets no room API call."""
    global _gateway
    if gateway is not None:
        _gateway = weakref.ref(gateway)  # every message passes here first, so a typed /commands-matching finds it too
    try:
        source = getattr(event, "source", None)
        if (gateway is None or _platform(getattr(source, "platform", None)) != "matrix"
                or getattr(event, "internal", False) or getattr(event, "allow_gateway_control", True) is not True
                or getattr(event, "media_urls", None) or getattr(event, "media_types", None)):
            return None
        text = getattr(event, "text", None)
        title = _title_to_mirror(text)
        if title is not None:
            await _schedule_title_mirror(event, gateway, source, title)
            return None  # /title itself is always the gateway's: Utils only follows up on the room name
        token, command = discovery_token(text), _utils_command(text)
        if token is None and not command:
            return None  # ordinary input, or another command with arguments: untouched, no work at all
        slash = text.lstrip().startswith("/")
        dm_scope = _dm_source_scope(source)  # the owner in a room the adapter calls a DM (no request)
        if not slash and dm_scope is None:
            return None  # a "!" word in a group or from another sender: chat text, Utils stays out
        from .newroom import shared_chat_room

        if await asyncio.to_thread(shared_chat_room, getattr(source, "chat_id", None)):
            return None  # Shared Chat's room (or its opt-in is unknown): never Utils', whatever the hook order
        if not gateway._is_user_authorized_for_source(source):
            return None  # a sender the gateway will drop: no work, no rewrite
        key = gateway._session_key_for_source(source)
        if _reply_prompt_takes(gateway, key, event):
            return None  # the pending prompt's answer, not a discovery request
        if command:
            if dm_scope is None:
                return _skip()  # Utils' own command outside an owner DM: never Utils', never a turn
            if not gateway._is_session_running(key):
                return None  # dispatched now: Utils' own handler verifies the DM and is silent if it is not one
            return None if await owner_dm_verified(source) else _skip()  # verified: queued, its turn's veto tells
        if await asyncio.to_thread(is_exact_command, token, gateway):  # skill scans stay off the event loop
            return None
        if dm_scope is None or not await owner_dm_verified(source):
            return _skip()  # a group, another sender, a stale DM the live roster refutes, or an unknown roster
        if gateway._is_session_running(key):
            return {"action": "rewrite", "text": f"/{BUILTIN_CATALOG}"}  # dispatched by the busy lane, never steered
        from gateway.slash_access import policy_for_runner_source

        if not policy_for_runner_source(gateway, source).can_run(getattr(source, "user_id", None), LISTING):
            return {"action": "rewrite", "text": f"/{BUILTIN_CATALOG}"}  # its permitted catalog, not a refusal
        return {"action": "rewrite", "text": f"/{LISTING} {token}".rstrip()}
    except Exception:
        logger.debug("matrix-utils discovery: rewrite skipped", exc_info=True)
        return None


def queued_discovery_block(user_message: Any, platform: Any) -> dict[str, str] | None:
    """A ``pre_llm_call`` veto for a Matrix turn whose text is a discovery request the busy lane queued (``/``,
    ``/m``, or ``/commands-matching``), behind any prefix the gateway adds. None for anything else. Only the ``/``
    forms: a ``!`` request never becomes a turn (the rewrite runs on every text lane), so ``!m`` in a turn is a
    caption or a sentence, not a request."""
    from .newroom import _original_text_candidates

    if _platform(platform) != "matrix" or not isinstance(user_message, str):
        return None
    gateway = _gateway() if _gateway is not None else None
    # Every prefix the gateway adds opens the text with "[" (reply context, notes, attribution): other text is
    # considered only as a whole, so a line like "Done [x]\n\n!wow" in an ordinary message is left alone.
    candidates = _original_text_candidates(user_message) if user_message.startswith("[") else [user_message]
    for candidate in candidates:
        token = discovery_token(candidate) if candidate.lstrip().startswith("/") else None
        if _LISTING_TEXT.match(candidate) or (token is not None and not is_exact_command(token, gateway,
                                                                                         unsure=False)):
            return {"action": "block", "message": QUEUED}
    return None


def _clean(text: Any) -> str:
    """One short line of plain text for a list entry (no newlines, no backticks)."""
    flat = " ".join(str(text or "").replace("`", "'").split())
    return flat if len(flat) <= DESCRIPTION_MAX else flat[:DESCRIPTION_MAX - 1].rstrip() + "…"


def _newroom_allowed(source: Any) -> bool:
    """/newroom is listed only where it would act: the owner's DM with this bot (thread or not). The listing that
    calls this has already confirmed the DM on the homeserver."""
    try:
        return _owner_dm_scope(source) is not None
    except Exception:
        return False


def permitted_commands(gateway: Any, source: Any) -> list[tuple[str, str, str]]:
    """``(name, args_hint, description)`` for every command ``source``'s sender may run here, sorted by name."""
    from agent.skill_commands import get_skill_commands
    from gateway.slash_access import policy_for_runner_source
    from hermes_cli.commands import COMMAND_REGISTRY, _is_gateway_available, _resolve_config_gates
    from hermes_cli.plugins import get_plugin_commands

    policy = policy_for_runner_source(gateway, source)
    user = getattr(source, "user_id", None)
    entries: dict[str, tuple[str, str, str]] = {}
    gates = _resolve_config_gates()
    for cmd in COMMAND_REGISTRY:
        if _is_gateway_available(cmd, gates) and policy.can_run(user, cmd.name):
            entries[cmd.name] = (cmd.name, cmd.args_hint, cmd.describe())
    for name, meta in (get_plugin_commands() or {}).items():
        if not isinstance(name, str) or not isinstance(meta, dict) or name == LISTING or name in entries:
            continue
        if policy.can_run(user, name) and (name != "newroom" or _newroom_allowed(source)):
            entries[name] = (name, str(meta.get("args_hint") or ""), str(meta.get("description") or ""))
    for name, meta in (getattr(gateway, "_hm_quick_commands", dict)() or {}).items():
        if isinstance(name, str) and name not in entries and policy.can_run(user, name):
            description = meta.get("description") if isinstance(meta, dict) else ""
            entries[name] = (name, "", str(description or "Quick command"))
    if policy.is_admin(user):  # as /help: skills and bundles are hidden from gated non-admins
        from agent.skill_bundles import get_skill_bundles
        from agent.skill_utils import get_disabled_skill_names

        disabled = {str(name).casefold() for name in get_disabled_skill_names(platform="matrix")}
        for kind, table in (("skill", get_skill_commands()), ("skill bundle", get_skill_bundles())):
            for key, meta in (table or {}).items():
                name = str(key).lstrip("/")
                declared = str(meta.get("name") or "") if isinstance(meta, dict) else ""
                if (name and name not in entries and declared.casefold() not in disabled
                        and name.casefold() not in disabled and name.replace("-", "_").casefold() not in disabled):
                    description = meta.get("description") if isinstance(meta, dict) else ""
                    entries[name] = (name, "", f"{description or kind.capitalize()} ({kind})")
    return [entries[name] for name in sorted(entries)]


class ListingCommand:
    """The ``/commands-matching [letters]`` handler: lists, never runs. On Matrix it answers only in the owner's
    verified DM with this bot; anywhere else (a group, a Shared Chat room, a stale DM, another sender) it says
    nothing."""

    async def __call__(self, raw_args: str = "", *, source: Any = None, **_context: Any) -> str | None:
        if _platform(getattr(source, "platform", None)) != "matrix":
            return NOT_HERE  # registered for the profile, scoped to Matrix (CLI and Telegram keep /help)
        if not await owner_dm_verified(source):
            logger.info("matrix-utils discovery outcome=not-owner-dm")
            return None
        try:
            return self._list(raw_args, source)
        except Exception as exc:  # noqa: BLE001 - a listing failure is a reply, never a fall-through to a model turn
            logger.info("matrix-utils discovery outcome=error class=%s", type(exc).__name__)
            return UNAVAILABLE

    def _list(self, raw_args: str, source: Any) -> str:
        gateway = _gateway() if _gateway is not None else None
        if gateway is None:
            return UNAVAILABLE  # fail closed: without the gateway's policy nothing is known to be permitted
        match = _ARGS.fullmatch(raw_args or "")
        if match is None:
            return USAGE
        prefix = match.group(1).lower()
        sign = "!"  # Matrix clients reserve "/": the adapter's typed command prefix
        from gateway.slash_access import policy_for_runner_source

        if not policy_for_runner_source(gateway, source).can_run(getattr(source, "user_id", None), LISTING):
            return NOT_PERMITTED.format(sign=sign)  # whatever the spelling (the gateway's gate keys the hyphen only)
        found = [entry for entry in permitted_commands(gateway, source) if entry[0].startswith(prefix)]
        if not found:
            return (f"No command you can use here starts with `{sign}{prefix}`. Send `{sign}` alone for the full list."
                    if prefix else "There are no commands you can use here.")
        footer = "Type them with `!` (your client may also accept `/`). Nothing here was run."
        if not prefix:  # everything: names only, so the whole set fits one message
            names = ", ".join(f"`{sign}{name}`" for name, _args, _description in found)
            return "\n".join([f"Commands you can use here ({len(found)}): {names}",
                              f"Send `{sign}` and a few letters (for example `{sign}m`) for what each one does.", footer])
        lines = [f"Commands starting with `{sign}{prefix}` that you can use here:"]
        for name, args, description in found[:MAX_ENTRIES]:
            usage = f"{sign}{name}{' ' + _clean(args) if args else ''}"
            lines.append(f"- `{usage}` — {_clean(description)}" if description else f"- `{usage}`")
        if len(found) > MAX_ENTRIES:
            lines.append(f"…and {len(found) - MAX_ENTRIES} more; add letters to narrow it.")
        lines.append(footer)
        return "\n".join(lines)
