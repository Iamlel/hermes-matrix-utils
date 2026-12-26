"""Text-only Matrix utilities plugin for the owner's DM with this bot: ``/newroom`` (``!newroom``), command discovery
(``!``), and releasing a DM's route bindings when the owner leaves that DM (Telegram deleted-topic parity: the next
prompt there starts fresh; no stored conversation is deleted). Once every DM route of an encrypted, invite-only owner
DM is unlinked, the bot also leaves and forgets the room via the plain Matrix client API (controlled by
``plugins.entries.matrix-utils.settings.leave_unlinked_dm``, default on). No action in group rooms or rooms opted into
Matrix Shared Chat; outside the DM its own reserved command forms are dropped silently.

No voice, calling, audio or RTC code lives here. ``register`` wires two hooks, two commands and one Matrix platform
handler (membership events, through ``ctx.register_platform_handler``), no tools.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

PLUGIN_NAME = "matrix-utils"


def _data_dir() -> Path:
    try:
        from plugins.plugin_storage import plugin_data_dir

        return Path(plugin_data_dir(PLUGIN_NAME))
    except Exception:
        from hermes_constants import get_hermes_home

        return Path(get_hermes_home()) / "plugin-data" / PLUGIN_NAME


def pre_llm_call(session_id: str = "", **kwargs: Any) -> Any:
    """Only the two text vetoes: a busy-queued /newroom and a busy-queued discovery listing never reach the model.
    Fail-closed and room-blind (this hook has no room): its fixed notice is posted wherever the queued turn runs."""
    from .command_discovery import queued_discovery_block
    from .newroom import queued_command_block

    user_message, platform = kwargs.get("user_message"), kwargs.get("platform")
    veto = queued_command_block(user_message, platform)
    if veto is not None:
        return veto
    return queued_discovery_block(user_message, platform)


def register(ctx: Any) -> None:
    from .command_discovery import LISTING, ListingCommand, pre_gateway_dispatch
    from .newroom import COMMAND, TITLE_MAX, NewRoomCommand

    ctx.register_hook("pre_gateway_dispatch", pre_gateway_dispatch)
    ctx.register_hook("pre_llm_call", pre_llm_call)
    ctx.register_command(COMMAND, NewRoomCommand(lambda: _data_dir() / "newroom.db"),
                         description=f"Create a new private encrypted room with Hermes (name: 1-{TITLE_MAX} characters)",
                         args_hint="<name>")
    ctx.register_command(LISTING, ListingCommand(), description="List the commands you can use here",
                         args_hint="[letters]")
    register_platform_handler = getattr(ctx, "register_platform_handler", None)
    if callable(register_platform_handler):  # absent on a Hermes without the seam: the cleanup is simply off
        from .room_leave import LeaveWatcher

        register_platform_handler("matrix", LeaveWatcher(lambda: _data_dir() / "leave.db").factory)
