# hermes-matrix-utils

A text-only Hermes plugin (`matrix-utils`) that adds two Matrix utilities without invoking an LLM:

1. **`/newroom <name>` (or `!newroom <name>`)**: lets the configured Matrix owner create a new private, encrypted, non-federating Matrix room with the bot from the configured main room.
2. **Command discovery (`!` / `/` and `!<letters>` / `/<letters>`)**: lists commands the sender is allowed to run in the current Matrix room, filtered by Hermes's slash-access policy and optional prefix. Nothing is ever executed from a listing and no model turn is taken.

This plugin contains no voice, calling, audio, or RTC code. It registers two hooks (`pre_gateway_dispatch`, `pre_llm_call`) and two commands (`newroom`, `commands-matching`), and zero LLM tools.

## Install

Install from GitHub using Hermes's plugin installer (the plugin manifest `plugin.yaml` sits at the repository root):

```bash
hermes plugins install Iamlel/hermes-matrix-utils
```

Enable `matrix-utils` in `~/.hermes/config.yaml`:

```yaml
plugins:
  enabled:
    - matrix-utils
```

Restart the Hermes gateway after enabling the plugin.

## Configuration (Environment Variables and Settings)

`matrix-utils` reads **no** custom keys under `plugins.entries.matrix-utils.settings`.

For `/newroom`, `newroom.py` (`scope_from`) reads five Matrix variables via Hermes's `agent.secret_scope.get_secret` (from the active profile's `.env` or environment). If any condition is not met, `/newroom` fails closed and replies `"Room creation isn't available here."`:

| Variable | Requirement |
|---|---|
| `MATRIX_ALLOWED_USERS` | Exactly **one** Matrix user ID (`@localpart:server`), treated as the owner. |
| `MATRIX_ALLOWED_ROOMS` | Exactly **one** Matrix room ID (`!...`), treated as the main typed room. |
| `MATRIX_E2EE_MODE` | Must be `"required"`. |
| `MATRIX_HOMESERVER` | Must be a valid `https://` origin URL (no credentials, path, query, or fragment; trailing `/` is stripped). |
| `MATRIX_ACCESS_TOKEN` | Non-empty bot access token used for Client-Server API calls. |

Additional Hermes runtime state read via Hermes APIs:

- **Plugin data directory**: `plugins.plugin_storage.plugin_data_dir("matrix-utils")` (falling back to `<HERMES_HOME>/plugin-data/matrix-utils`), storing `newroom.db` (mode `0600`).
- **Gateway command & access policy**: read from the running `GatewayRunner` via `gateway.slash_access.policy_for_runner_source`, `hermes_cli.commands`, `hermes_cli.plugins`, and `agent.skill_*` (`allow_admin_from`, `user_allowed_commands`, quick commands, and enabled/disabled skills for platform `matrix`).

## Security Model

### Owner-only `/newroom`
- Acts only on a native Matrix message (`platform == "matrix"`, `is_bot` false, non-threaded, event ID starting with `$`) sent by the sole `MATRIX_ALLOWED_USERS` owner in the sole `MATRIX_ALLOWED_ROOMS` main room.
- Before creating anything, verifies via the homeserver API:
  - `/account/whoami` identifies a bot user distinct from the owner on the **same homeserver domain** (`server_of(bot) == server_of(owner)`).
  - The main room is encrypted (`m.megolm.v1.aes-sha2`), invite-only (`join_rule: invite`), and has exact joined members `{owner, bot}`.
  - The triggering event exists in the main room, was sent by the owner (`m.room.message` or `m.room.encrypted`), and is at most 600 seconds old (`EVENT_MAX_AGE_S`).
- Titles are validated to one line of 1–64 printable characters (rejecting all Unicode control/format characters, including newlines, tabs, NUL, and bidi overrides).
- If `/newroom` or a discovery command arrives while the bot is mid-turn and gets queued as a model turn, the `pre_llm_call` hook vetoes it before any LLM inference occurs.

### Created room shape & no federation
Rooms are created via `POST /_matrix/client/v3/createRoom` with:
- `preset: "private_chat"`, `visibility: "private"`, `is_direct: false`, `invite: [owner]` (only the owner is invited).
- `creation_content: {"m.federate": false, "org.matrix_caller.newroom_request": "<sha256>"}` — federation is disabled permanently at creation time.
- `initial_state`:
  - `m.room.encryption`: `m.megolm.v1.aes-sha2`
  - `m.room.history_visibility`: `joined`
  - `m.room.guest_access`: `forbidden`
- `power_level_content_override`: `{"invite": 50, "events": {"org.matrix.msc3401.call.member": 0}}` — no elevated power is granted to the invited user beyond sending MSC3401 call membership state events.

### Why `org.matrix.msc3401.call.member: 0` is set
In a newly created Matrix room, the bot holds power level 100 and the invited owner joins at power level 0, while Synapse defaults `state_default` to 50. MatrixRTC calls (Element X / Element Call) require participants to write their own `org.matrix.msc3401.call.member` state event. Without `"events": {"org.matrix.msc3401.call.member": 0}` in `power_level_content_override`, the invited user gets `M_FORBIDDEN` when publishing call membership and Element X hangs on **"Connecting..."** indefinitely. Setting only this one event type to level 0 allows MatrixRTC calls without granting general room-state permissions (`state_default` stays 50, `invite` stays 50).

### Idempotent room creation
One native Matrix event ID can create at most one room:
- The event ID is hashed (`sha256("newroom:" + event_id)`) into an opaque `request_key` stored in a private SQLite ledger (`newroom.db`, mode `0600`; no title, event ID, or user ID is stored).
- Claims use a `BEGIN IMMEDIATE` transaction (`pending` → `sending` → `created`) with a 120-second lease (`CLAIM_LEASE_S`) and a 45-second per-run timeout (`RUN_BUDGET_S`), preventing concurrent dispatches or retries from issuing duplicate `/createRoom` requests.
- The `request_key` hash is stamped into `m.room.create` (`org.matrix_caller.newroom_request`). Once a run marks `sending`, no later run ever calls `/createRoom` again for that event ID; it only searches joined rooms (up to `MAX_ROOMS_SCANNED = 200`) for a matching stamped room and re-verifies its private encrypted non-federating shape.
- On `4xx` refusal, the claim is released only if a stamp lookup confirms no room was persisted (Synapse persists a room before running invite checks). On ambiguous timeout/`5xx` where no stamped room is found, the command replies that it is unsure rather than risking a duplicate room.

## Limits

- **Hermes version**: Tested only against **Hermes v0.23.0**.
- **Private Hermes internals**: This plugin imports private, undocumented Hermes internals and relies on internal `GatewayRunner` methods. A Hermes upgrade can break it without notice:
  - `gateway.slash_access` (`policy_for_runner_source`)
  - `gateway.run._check_unavailable_skill`
  - `tools.*` (`tools.clarify_gateway`, `tools.slash_confirm`, `tools.approval.has_blocking_approval`)
  - `plugins.platforms.matrix.adapter._resolve_matrix_bang_command` and `_re` (the gateway test suite also exercises the Matrix adapter's bang-command normalization)
  - `hermes_cli.*` (`hermes_cli.commands`, `hermes_cli.plugins`)
  - `agent.secret_scope` (`get_secret`), plus `agent.skill_commands`, `agent.skill_bundles`, and `agent.skill_utils`
  - `plugins.plugin_storage` (`plugin_data_dir`)
  - `hermes_constants` (`get_hermes_home`)
  - Private `GatewayRunner` helpers (`_peek_session_state`, `_is_user_authorized_for_source`, `_session_key_for_source`, `_is_session_running`, `_hm_quick_commands`, `_SLASH_CONFIRM_CMD_CHOICES`, `_slash_confirm_text_choices`).
- **Single-owner / single-main-room scope**: `/newroom` deliberately refuses configurations with multiple `MATRIX_ALLOWED_USERS` or multiple `MATRIX_ALLOWED_ROOMS`.

## Running Tests

The full test suite requires `pytest`, `httpx`, and a **Hermes checkout on `PYTHONPATH`** (the gateway and command-discovery tests run against the real Hermes gateway classes offline with synthetic IDs):

```bash
PYTHONPATH=/path/to/hermes pytest tests/
```

The registration and manifest tests can also be run standalone with the Python standard library only (no Hermes checkout or `httpx` required):

```bash
python3 -m unittest tests/test_registration.py
```

## License

MIT — Copyright (c) 2026 Iamlel. See [LICENSE](LICENSE).
