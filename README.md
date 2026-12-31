# Hermes Matrix Utils

Create private rooms, find commands, and keep room names in sync with conversation titles in your Matrix DM with [Hermes Agent](https://github.com/NousResearch/hermes-agent).

[![Hermes Agent plugin](https://img.shields.io/badge/Hermes%20Agent-plugin-536DFE)](plugin.yaml)
[![MIT license](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

[Quick start](#quick-start) · [Usage](#usage) · [Configuration](#configuration) · [Scope and limits](#scope-and-limits) · [Development](#development)

Matrix Utils (`matrix-utils`) is a text-only plugin for a DM with exactly one configured owner and the Hermes bot. Its utilities make no model calls, and the plugin adds no LLM tools or voice features.

| Feature | What it does |
| --- | --- |
| `!newroom <name>` | Creates a private, encrypted, non-federating room and invites only you. |
| `!` or `!<letters>` | Lists the commands you can use here, optionally filtered by prefix. It does not run them. |
| `!title <name>` | Mirrors a title saved by Hermes to the Matrix room name, if the bot can rename the room. |
| Leave cleanup | When you voluntarily leave an eligible DM, unlinks its room and thread routes without deleting the conversation. **Requires a core patch.** |

> [!IMPORTANT]
> Room creation, command discovery, and title sync work on stock Hermes v0.23.0. Automatic leave cleanup needs `SessionStore.unlink_route`, a core feature [requested upstream](https://github.com/NousResearch/hermes-agent/issues/166404). Installing Matrix Utils does not patch Hermes. On stock Hermes, send `!new` when you return to a room to start a fresh conversation.

## Quick start

1. Set up [Hermes with Matrix](https://hermes-agent.nousresearch.com/docs/user-guide/messaging/matrix). Use a separate bot account and check the [configuration](#configuration) for the profile that runs the gateway.
2. Install and enable the plugin for that profile:

   ```bash
   hermes plugins install Iamlel/hermes-matrix-utils --enable
   ```

3. Restart your Hermes gateway. Open a DM with just you and the bot and send `!`. Hermes should reply with the commands available to you in that DM.

## Usage

Send these as Matrix messages, not shell commands. Use `!` if your Matrix client reserves `/` for its own commands; the slash spellings work when the client sends them through.

| Send in your DM | What to expect |
| --- | --- |
| `!newroom Project notes` | The bot invites you to the new room and replies with a link in the DM where you sent the command. Use a single line of 1–64 printable characters. You can also send it from a thread in that DM. |
| `!` | A list of permitted command names. |
| `!m` | Usage and descriptions for permitted commands beginning with `m`, unless `!m` is already an exact command. Exact commands such as `!help` keep their usual behavior. |
| `!title Project notes` | Hermes handles the title as usual. The plugin waits for the saved title and then tries to rename the room. If the title isn't saved or the bot lacks permission, there is no additional reply. |

For room creation, your account and the bot must use the same Matrix server name. If a command is blocked while Hermes is replying, send it again after the reply finishes. If room creation is reported as uncertain, check your invites before sending a new command.

### Leaving and returning

On a compatible patched core, leave cleanup can unlink the room and thread routes of an encrypted, invite-only owner/bot DM. A route tells Hermes which saved conversation to continue in a room or thread. If you return to an unlinked route, the next message starts a fresh conversation. Titles, messages, transcripts, and routes in other chats stay intact. To deliberately resume the old conversation in Matrix, use `!resume --cross-room <title>`.

By default, the bot also leaves and forgets the room after all eligible routes are unlinked (or when there was no route), provided its final checks pass. If both accounts leave, you cannot simply rejoin that empty, invite-only room. To keep the bot in the room, set [`leave_unlinked_dm: false`](#configuration). See [Leave cleanup](docs/leave-cleanup.md) for protected rooms, busy routes, and what happens on stock Hermes.

## Configuration

Matrix Utils reads the gateway's existing Matrix settings from the active profile's `.env` or environment through Hermes's secret scope. It does not change who the gateway admits.

| Variable | Requirement |
| --- | --- |
| `MATRIX_ALLOWED_USERS` | Exactly one Matrix user ID, such as `@owner:example.org`. This is the owner. |
| `MATRIX_ALLOWED_ROOMS` | Optional; every entry must be a valid Matrix room ID. The list grants no plugin privileges, and cleanup never unlinks routes for rooms on it. |
| `MATRIX_E2EE_MODE` | `required` |
| `MATRIX_HOMESERVER` | An HTTPS origin, such as `https://matrix.example.org`, without credentials, a path, a query, or a fragment. A trailing `/` is accepted. |
| `MATRIX_ACCESS_TOKEN` | A non-empty access token for the bot, not the owner's account. |
| `MATRIX_HOME_ROOM` | Optional; leave cleanup protects this room. |

The only plugin setting is `plugins.entries.matrix-utils.settings.leave_unlinked_dm`. It defaults to `true`. To disable the bot's leave and forget requests without disabling route unlinking, merge this into the active profile's `config.yaml`:

```yaml
plugins:
  entries:
    matrix-utils:
      settings:
        leave_unlinked_dm: false
```

An unreadable configuration or a non-boolean value blocks the bot from leaving. The legacy `config` subtree is accepted in place of `settings`.

## Scope and limits

- **The DM must be verified.** Gateway admission and cached DM labels are not proof. The plugin checks the bot's identity and the homeserver's membership state. A third account that is joined, invited, or knocking rules out the DM, including another bot. Missing or ambiguous information blocks the action.
- **Shared Chat stays separate.** A room configured for Matrix Shared Chat remains excluded even after the last guest leaves or Shared Chat is disabled. Once read, that exclusion lasts until the gateway restarts. If the plugin cannot read the opt-in reliably, it does not act in any room.
- **Some notices are not room-scoped.** Hermes's pre-model hook lacks room and attachment context. A queued utility command in a group, or an attachment captioned with only `/`, can get a fixed notice instead of a model turn. The notice does not repeat the message or run the command. For an attachment, resend it with a different caption or none. See [Queued commands](docs/matrix-behavior.md#queued-commands) for the exact cases.
- **Only Hermes v0.23.0 was tested.** Matrix Utils uses [private Hermes internals](docs/development.md#hermes-internals); upgrades can break it. Leave cleanup also requires in-process plugin loading and does not unlink named routes in a multiplexed gateway.

See [Matrix behavior](docs/matrix-behavior.md) for verification, command routing, and room creation. Report vulnerabilities privately using the instructions in [SECURITY.md](SECURITY.md).

## Development

Run the registration and manifest checks from the repository root with Python's standard library:

```bash
python3 -m unittest tests/test_registration.py
```

See the [development guide](docs/development.md) for the full offline suite and source layout. For bugs and changes, use [GitHub Issues](https://github.com/Iamlel/hermes-matrix-utils/issues) or [pull requests](https://github.com/Iamlel/hermes-matrix-utils/pulls). Include your Hermes version and whether your core is stock or patched. Keep access tokens, private room IDs, and personal user IDs out of reports.

## License

[MIT](LICENSE) © 2026 Iamlel.
