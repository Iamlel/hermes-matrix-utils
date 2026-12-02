"""Matrix command discovery: a bare ``/`` (or ``!``) lists the commands the sender may run here, and ``/m`` (or
``!m``) lists those starting with ``m``. Nothing is ever run from a listing, not even a single match, and no model
turn is taken. An exact command name always keeps its own meaning.

How it fits the gateway (plugin extension points only; one optional gateway seam for the busy command lane):

* ``pre_gateway_dispatch`` (before auth, rewrite only, never a reply) turns exactly ``/``, ``/<letters>``, ``!`` or
  ``!<letters>`` that is not an exact command into ``/commands-matching <letters>``. It leaves the message alone when
  the sender is not authorized (the gateway then drops it, with no reply) and when a pending reply prompt would take
  it as its answer (``/update``, clarify, slash-confirm: ``!always`` / ``!cancel`` style answers keep their meaning;
  anything a prompt would not take is still a discovery request). A sender the slash-access policy does not let run
  the listing gets the built-in ``/help`` (always allowed) instead.
* ``/commands-matching`` is a plugin command: the idle gateway dispatches it before any model turn, and it replies with
  the permitted commands. Built-ins are filtered by the gateway's own slash-access policy, plugin commands by the same
  policy (and ``/newroom`` by its own owner-and-main-room scope), skills by the platform's enabled set and, like the
  gateway's own ``/help``, only for senders the policy treats as admins (everyone when gating is off).
* While a turn is running the gateway does not dispatch plugin commands, and it would feed text-type input into the
  running turn (steer / redirect). So a busy ``!`` or ``!m`` is rewritten to the built-in ``/help`` instead, which
  the busy lane dispatches deterministically and every sender may run (Hermes' own permission-filtered catalog,
  without plugin commands or the prefix filter). A bare ``/`` has an empty command word, so it takes that text lane
  too.
* A busy ``/m`` (or a typed ``/commands-matching``) takes the busy command lane. On the pinned gateway no plugin hook
  runs there: the gateway interrupts the running reply (default busy mode), queues the text as the next turn, and
  ``queued_discovery_block`` vetoes that turn in ``pre_llm_call`` (no inference; a withheld row is recorded). With an
  optional gateway busy-lane seam, the busy lane offers it to this
  hook first, so it gets ``/help`` too and nothing is interrupted, queued or recorded.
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
_TOKEN = r"[A-Za-z0-9_-]{0,64}"
_BARE = re.compile(rf"\s*[/!]({_TOKEN})\s*")
_ARGS = re.compile(rf"\s*({_TOKEN})\s*")
_LISTING_TEXT = re.compile(rf"\s*[/!]{LISTING.replace('-', '[-_]')}(?=\s|$)", re.IGNORECASE)  # the gateway accepts _

_gateway: weakref.ref[Any] | None = None  # the running GatewayRunner, as handed to pre_gateway_dispatch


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


async def pre_gateway_dispatch(event: Any = None, gateway: Any = None, **_kwargs: Any) -> dict[str, str] | None:
    """Rewrite a discovery request (Matrix only, text only, authorized sender, no pending prompt); never replies, and
    leaves everything else alone."""
    global _gateway
    if gateway is not None:
        _gateway = weakref.ref(gateway)  # every message passes here first, so a typed /commands-matching finds it too
    try:
        source = getattr(event, "source", None)
        if (gateway is None or _platform(getattr(source, "platform", None)) != "matrix"
                or getattr(event, "internal", False) or getattr(event, "allow_gateway_control", True) is not True
                or getattr(event, "media_urls", None) or getattr(event, "media_types", None)):
            return None
        token = discovery_token(getattr(event, "text", None))
        if token is None or not gateway._is_user_authorized_for_source(source):
            return None  # not a request, or a sender the gateway will drop: no work, no rewrite
        key = gateway._session_key_for_source(source)
        if _reply_prompt_takes(gateway, key, event):
            return None  # the pending prompt's answer, not a discovery request
        if await asyncio.to_thread(is_exact_command, token, gateway):  # skill scans stay off the event loop
            return None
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
    """/newroom is listed only where it would act: the configured owner, in the configured main room."""
    try:
        from agent.secret_scope import get_secret

        from .newroom import scope_from

        scope = scope_from(get_secret)
    except Exception:
        return False
    return (scope is not None and getattr(source, "user_id", None) == scope.owner
            and getattr(source, "chat_id", None) == scope.main_room and not getattr(source, "thread_id", None))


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
    """The ``/commands-matching [letters]`` handler: lists, never runs."""

    def __call__(self, raw_args: str = "", *, source: Any = None, **_context: Any) -> str:
        try:
            return self._list(raw_args, source)
        except Exception as exc:  # noqa: BLE001 - a listing failure is a reply, never a fall-through to a model turn
            logger.info("matrix-utils discovery outcome=error class=%s", type(exc).__name__)
            return UNAVAILABLE

    def _list(self, raw_args: str, source: Any) -> str:
        if _platform(getattr(source, "platform", None)) != "matrix":
            return NOT_HERE  # registered for the profile, scoped to Matrix (CLI and Telegram keep /help)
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
