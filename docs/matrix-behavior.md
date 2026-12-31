# Matrix behavior

[Back to the README](../README.md)

This reference describes the behavior on Hermes v0.23.0. For departure events and session routing, see [Leave cleanup](leave-cleanup.md).

## How the plugin verifies a DM

The gateway decides which messages reach the plugin. Its sender and room allowlists, mention gating, and Matrix DM detection are unchanged. The adapter treats rooms with at most two members in its cached roster as DMs. With no cached count, it can use `m.direct` for an unnamed room. DMs bypass the room allowlist. Neither admission nor that DM label gives a room plugin privileges.

For a command or title change to act, two checks must agree:

1. **Validate the source without a network request.** It must be native Matrix, not a relay or a bot sender, from the configured owner's exact user ID, with a valid room ID and, if present, an event ID for the thread root. The adapter must have classified it as a DM. The label alone is insufficient: the adapter caches membership for up to 60 seconds, `m.direct` can be stale, and `SessionSource.chat_type` defaults to `dm`.
2. **Check the homeserver.** `/account/whoami` must identify a bot distinct from the owner. `GET /rooms/{id}/members` must show exactly those two joined, with nobody else joined, invited, or knocking. Previous members who left or were banned are fine. A duplicate entry, unknown membership value, entry for another room, or missing or unreadable roster blocks the action. Only the five Matrix membership values (`join`, `invite`, `knock`, `leave`, `ban`) are accepted.

The message hooks do not look up a roster for rooms the adapter classifies as groups. The actions depend on the bot's homeserver returning complete and correct membership state. Leave cleanup has its own proof at the time of departure and checks the current roster again.

## Shared Chat rooms

The plugin reads `plugins.entries.matrix-shared-chat.settings.policy.rooms` (falling back to the legacy `config` subtree) using Hermes's read-only config loader. It does not call Shared Chat or change its configuration.

- Every room key, with surrounding whitespace stripped, counts even if its policy entry is invalid, the guest list is empty, or the Shared Chat plugin is not loaded. Once a room is seen, it stays excluded for the life of the gateway process. This preserves the exclusion when Shared Chat quarantines its last good rooms after a bad config edit.
- If the file cannot be read or parsed, or `policy` or `rooms` is present but not a mapping, the opt-in is unknown. Utils actions are unavailable in all rooms until it can be read again.
- In a Shared Chat room, or while the opt-in is unknown, the discovery hook does not rewrite or drop the message. Command actions and title sync make no room requests there. This holds in either hook order. Leave cleanup also skips room requests and rechecks the exclusion before unlinking each route.
- `MATRIX_ALLOWED_ROOMS` is separate. A valid DM on that list can still use the text commands; leave cleanup protects the room's routes.

### When the opt-in is unknown or Shared Chat is unloaded

When the opt-in is unknown, or the room is configured for Shared Chat but Shared Chat is disabled or not loaded, the owner sees the gateway's normal routing plus the pre-model veto described below. The plugin does not create a room or list commands in either case.

| Owner sends | Idle | While a turn runs, on the gateway's busy path in default mode |
| --- | --- | --- |
| `/` | Fixed discovery notice; no model turn | Stock interrupt, then the fixed discovery notice when replayed |
| `/m` (not an exact command) | Stock unknown-command reply | Stock interrupt, then the fixed discovery notice when replayed |
| `/newroom <name>` or `!newroom <name>` | Silent handler | Stock interrupt, then the fixed `/newroom` notice when replayed |
| `/commands-matching …` | Silent handler | Stock interrupt, then the fixed discovery notice when replayed |
| `!`, `!m` (not an exact command), or other plain text | Ordinary model turn | Redirected into the running turn as ordinary text |

The fixed notices never quote the input. The gateway's own unknown-command reply can name the word that was typed. For the adapter's busy path, see [Queued commands](#queued-commands).

## Command discovery

In a verified owner/bot DM, `pre_gateway_dispatch` rewrites bare `!` or `/`, or a command prefix such as `!m`, to `/commands-matching`. Exact commands take priority. If a turn is already running or the slash-access policy disallows the listing command, the hook uses Hermes's built-in `/help` instead when it sees the request. The `/commands-matching` handler independently verifies the DM, including when called by name. It consults the running gateway's slash-access policy and the available built-in, plugin, quick, and skill commands. The bare form lists names; a prefix includes usage and descriptions, capped at 60 matches with a prompt to narrow the prefix. The listing runs nothing.

Outside an eligible DM, the hook silently drops only reserved forms when needed. It leaves unauthorized senders to gateway auth, leaves pending reply prompts alone, and stands aside for Shared Chat or unknown opt-in as described above:

- A bare `/` or an unrecognized `/<letters>` used for discovery.
- Utils' own `/newroom …` and `/commands-matching …` forms outside an adapter-classified owner DM. In such a DM the handlers decide at idle; while busy, the hook drops the forms if verification fails.
- Bare `!` or `!<letters>` from the owner in a stale DM that cannot be verified. An unknown `!` word in a room the adapter classifies as a group remains ordinary chat.

The hook does not intercept ordinary text, unrelated commands with arguments, or exact built-in, skill, quick, or other plugin commands.

## Queued commands

`pre_llm_call` is a backstop for a Matrix message that slips past command dispatch and reaches the model path. It has no room, chat type, attachment, or queue-path field. For a queued `/newroom`, `/commands-matching`, bare `/`, or `/<letters>` that is not an exact command, it blocks inference even when the gateway added a message prefix. It returns one of two fixed notices: the `/newroom` command was not run, or nothing was listed or run. Neither notice repeats user text.

| Path | What to expect |
| --- | --- |
| Idle or gateway busy, when `pre_gateway_dispatch` sees the message | Reserved forms can be dropped silently outside the verified DM, subject to the exclusions above. A busy `/newroom` in the verified DM may be queued; the notice tells the owner to send it again. |
| Adapter busy | The adapter can hand an unrecognized slash word directly to `GatewayRunner._handle_active_session_busy_message`, which interrupts in default mode and queues it without running a plugin hook. Replay through `_run_agent_drain_pending` and `_run_agent_queued_followup` reaches the veto, which requires a non-empty notice. That notice can appear in a group, but no utility runs and the command does not reach a model. |
| Attachment | The ingress hook does not drop, rewrite, or answer attachments. The gateway can still dispatch the caption as a command: `/help` gets its ordinary answer, `/m` gets the stock unknown-command response if unrecognized, and `/newroom …` gets the normal DM check. An attachment captioned only `/` (including a `[x] /`-shaped caption) can become a model turn indistinguishable from the queued command. The veto blocks it in any room. Resend with a different caption or none. Ordinary captions such as `look at this`, `what about /m?`, or `!m` are unaffected. |

There is no supported plugin interface on the tested gateway that makes the adapter-busy replay both silent and model-free. The gateway would need to offer a busy unrecognized slash word to `pre_gateway_dispatch` before interrupting or queueing it. The plugin does not patch that path. A caption exemption would also be unsafe: `merge_pending_message_event` can merge an attachment into an already queued `/newroom` turn.

The gateway keeps its normal busy acknowledgment (`display.busy_ack_enabled`, exposed as `HERMES_GATEWAY_BUSY_ACK_ENABLED`), which is on by default, limited to one per 30 seconds, and built from its own status templates. Its default interrupt and `_interrupt_message` replay behavior also remain in place for commands the hook does not drop. Plain text can be steered into the running turn as usual.

## Room creation

`/newroom <name>` and `!newroom <name>` work from the verified DM, including in a thread. The source DM itself need not be encrypted. Before creating a room, the plugin checks that the owner and bot have the same Matrix server name and that the triggering event is a native `m.room.message` or `m.room.encrypted` event from the owner in that room, no more than 600 seconds old. Missing, untrusted, or future-dated events do not trigger creation. An otherwise valid old event gets a notice asking the owner to retry. Room names must be one line of 1–64 printable characters; control and format characters are rejected.

A successful reply links to the new room from the verified source DM. Even a replay of a successful event gets no link if that DM has since become a group. The creation request uses the Matrix Client-Server API:

| Field | Value |
| --- | --- |
| Preset and visibility | `private_chat`, `private`; `is_direct: false` |
| Invitation | Owner only |
| Federation | `m.federate: false`, set at creation and not changeable afterward |
| Encryption | `m.megolm.v1.aes-sha2` |
| History and guest access | `joined`, `forbidden` |
| Power levels | `invite: 50`; `org.matrix.msc3401.call.member: 0` |

The last override allows a participant at power level 0 to publish their own MatrixRTC call membership (for example, in Element X or Element Call). Without it, Synapse's default state-event power level of 50 can leave a call stuck on “Connecting…”. No general room-state permission is granted, and the plugin contains no calling or media code.

### Duplicate delivery and uncertain responses

The private SQLite ledger `newroom.db` tracks a hash of the triggering event ID, request state, and the created room ID, not the raw event ID, owner ID, or title. The plugin claims a request in a `BEGIN IMMEDIATE` transaction (`pending` → `sending` → `created`) with a 120-second lease and a 45-second run budget. The request key is also written to `m.room.create` as `org.matrix_caller.newroom_request`.

An event does not create a second room on replay. If a create may have been sent, another run looks for the stamped room among joined rooms (up to 200) and verifies its shape before linking it. With an ambiguous timeout or server error and no confirmed room, the plugin reports uncertainty instead of retrying the create. It can release a claim if the request provably never left, or if the server refused it and a stamp lookup confirms no room was persisted. A rejection alone is not proof: Synapse can create a room before checking invites.

## Title sync

The plugin observes `/title <name>` (including `!title` after Matrix adapter normalization), then lets Hermes handle it unchanged. A background task waits up to 15 seconds for the sanitized title to appear on the bound session. It checks the live DM roster before writing `m.room.name`. A display-only `/title`, an unsaved title, or insufficient room permissions leaves the room name alone. The plugin sends no extra reply and does not retry a failed rename.
