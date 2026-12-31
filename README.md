# hermes-matrix-utils

A text-only Hermes plugin (`matrix-utils`) that adds four Matrix utilities without invoking an LLM. **All four work
only in a DM consisting of exactly the configured owner and this bot** ("owner+bot DM"). In any other room (a group, a
room on `MATRIX_ALLOWED_ROOMS`, a stale DM) the plugin acts in no way and makes no reply; it only drops its own
reserved command forms there, silently. A room explicitly opted into Matrix Shared Chat is never Utils', even after every
guest has left. Where the pinned gateway can still show one of Utils' two fixed, content-free notices outside the DM
(a busy-queued Utils word on the adapter-busy lane, an attachment whose caption is a bare `/`, and a bare `/` while
the Shared Chat opt-in is unknown or Shared Chat is not loaded) is described under "Queued commands" and "Shared Chat
rooms" below:

1. **`/newroom <name>` (or `!newroom <name>`)**: lets the owner create a new private, encrypted, non-federating Matrix room with the bot, from any owner+bot DM (in or out of a thread), whether or not that DM is on `MATRIX_ALLOWED_ROOMS`.
2. **Command discovery (`!` / `/` and `!<letters>` / `/<letters>`)**: lists the commands the owner may run, filtered by Hermes's slash-access policy and an optional prefix. Nothing is ever executed from a listing and no model turn is taken.
3. **Leave cleanup**: when the owner voluntarily leaves a room that was, positively verified, an owner+bot DM at that moment, Utils releases that room's **route bindings** (the room route and each thread route), the way Hermes handles a Telegram DM topic that was deleted in Telegram: the next prompt in that room, if the owner comes back, starts a **fresh conversation**. Once every DM route of the room is unlinked (`unbound`), or when the private owner DM had no conversation route yet (`nothing`), the bot itself also leaves and forgets the room via the plain Matrix Client-Server API (unless turned off with `leave_unlinked_dm: false`), so nobody remains in the room. Nothing stored in Hermes is erased: the Hermes conversation, its title, messages and transcript files stay (listable and resumable), and no Matrix event is redacted, kicked, or admin-purged (see "Leave cleanup"). This feature **needs a patched Hermes core** that provides `SessionStore.unlink_route`; on a stock core it changes nothing and reports `unsupported` (or `nothing` with `bot-leave=skipped` when no route exists; see "Core seam, durability and late work").
4. **Room name follows `/title` (`!title <name>`)**: when the owner titles the session in an owner+bot DM, the room's name is set to the same title, the way Hermes renames a Telegram DM topic. `/title` itself is untouched: Utils waits until Hermes has actually stored that title (a refused or conflicting title changes nothing), re-checks the live roster, then sets `m.room.name`. Best effort and silent: if the bot lacks the power level to rename the room (for example a DM the owner created, where the bot is not a moderator), the room keeps its name and nothing is posted.

**Works on current Hermes:** `/newroom`, command discovery and the room-name follow. **Leave cleanup needs a Hermes feature that is not in Hermes yet** (a way to unlink one chat from its conversation, `SessionStore.unlink_route`; requested in [NousResearch/hermes-agent#166404](https://github.com/NousResearch/hermes-agent/issues/166404)). On current Hermes, leaving a room does nothing and the plugin reports `unsupported`; send `!new` in the room to start a fresh conversation instead.

This plugin contains no voice, calling, audio, or RTC code. It registers two hooks (`pre_gateway_dispatch`, `pre_llm_call`), two commands (`newroom`, `commands-matching`), one Matrix platform handler (`ctx.register_platform_handler("matrix", ...)`, membership events), and zero LLM tools.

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

`matrix-utils` reads one optional boolean setting under `plugins.entries.matrix-utils.settings` (falling back to the legacy `config` subtree), through `hermes_cli.config.load_config_readonly()`, the same way it reads the Shared Chat opt-in:

| Setting | Default | Meaning |
|---|---|---|
| `leave_unlinked_dm` | `true` | After leave cleanup fully unlinks an owner+bot DM (`outcome=unbound`) or confirms the owner left an empty private owner+bot DM with no routes (`outcome=nothing`), have the bot leave and then forget the room via the plain Matrix Client-Server API. Set to `false` to unlink routes only and keep the bot in the room. An unreadable `config.yaml` or a non-boolean value fails closed (does not leave). |

Example (`~/.hermes/config.yaml`) to turn the bot leave off while keeping route unlinking on:

```yaml
plugins:
  entries:
    matrix-utils:
      settings:
        leave_unlinked_dm: false
```

`newroom.py` (`scope_from`) reads five Matrix variables via Hermes's `agent.secret_scope.get_secret` (from the active profile's `.env` or environment). If any condition is not met, every feature fails closed: nothing is done and nothing is replied:

| Variable | Requirement |
|---|---|
| `MATRIX_ALLOWED_USERS` | Exactly **one** Matrix user ID (`@localpart:server`), treated as the owner. |
| `MATRIX_ALLOWED_ROOMS` | Any number of room IDs (none, one or several), each a well-formed `!...` ID (a malformed entry fails closed). This is the gateway's **admission** list only: it grants no Utils privilege, adding a room neither disables Utils nor enables it there, and every listed room is a protected route for leave cleanup. |
| `MATRIX_E2EE_MODE` | Must be `"required"`. |
| `MATRIX_HOMESERVER` | Must be a valid `https://` origin URL (no credentials, path, query, or fragment; trailing `/` is stripped). |
| `MATRIX_ACCESS_TOKEN` | Non-empty bot access token used for Client-Server API calls. |

Additional Hermes runtime state read via Hermes APIs:

Command discovery and leave cleanup use the same five variables (same fail-closed rule); leave cleanup also reads the optional `MATRIX_HOME_ROOM`.

All three features also read **Matrix Shared Chat's own room opt-in** (read-only, never written): `plugins.entries.matrix-shared-chat.settings.policy.rooms` (or the legacy `config` subtree), through `hermes_cli.config.load_config_readonly()`, exactly as the pinned `PluginContext.get_config("policy")` serves it to Shared Chat. See "Shared Chat rooms" below.

- **Plugin data directory**: `plugins.plugin_storage.plugin_data_dir("matrix-utils")` (falling back to `<HERMES_HOME>/plugin-data/matrix-utils`), storing `newroom.db` and `leave.db` (mode `0600`).
- **Gateway command & access policy**: read from the running `GatewayRunner` via `gateway.slash_access.policy_for_runner_source`, `hermes_cli.commands`, `hermes_cli.plugins`, and `agent.skill_*` (`allow_admin_from`, `user_allowed_commands`, quick commands, and enabled/disabled skills for platform `matrix`).

## Security Model

### Gateway admission is not plugin privilege
Which rooms and senders reach the plugin at all is decided by the gateway and the Matrix adapter, unchanged: `MATRIX_ALLOWED_USERS`, `MATRIX_ALLOWED_ROOMS`, mention gating, and the adapter's DM classification (a room with at most two members, by its cached member list, or an unnamed `m.direct` room when the count is unknown, is a DM and bypasses the room allowlist). The plugin widens nothing. On top of admission, every Utils action requires an **owner+bot DM**, checked twice:

1. **Without a request** (`is_owner_dm_source`): a native Matrix source (`platform == "matrix"`, `is_bot` false, not delivered over an upstream relay), from exactly the owner's user ID, in a room ID `!...` (optionally a thread whose root is an event ID), that the adapter classified `chat_type == "dm"`. Necessary but never sufficient: the adapter's classification is cached (up to 60 s), can come from stale `m.direct` data, and `SessionSource.chat_type` defaults to `"dm"`.
2. **Live, on the homeserver** (`verified_owner_dm`): `/account/whoami` names a bot distinct from the owner, and the room's current roster (`GET /rooms/{id}/members`, every member's current `m.room.member` state) has exactly the owner and this bot joined and nobody else joined, invited or knocking. Former members who left or were banned do not count. Another bot in the room is a member like any other: the room is a group. A missing, unreadable, malformed or ambiguous roster (a user listed twice, an entry for another room) is "not a DM".

The live roster check is run only for a room the adapter classified as a DM; a room it calls a group gets no room API call at all. The roster must be exactly well formed: every entry's `membership` must be one of the spec's five values (`join`, `invite`, `knock`, `leave`, `ban`). Only `leave` and `ban` count as "not in the room"; any other value (`joined`, `JOIN`, empty, unknown) makes the whole roster unknown, so "not a DM". A third member who is joined, invited or knocking always refuses.

Anything else (a group, a Shared Chat room, a stale DM, the owner absent, another sender, a lookup failure) is a **silent no-op**: no reply, no room change, no ledger write; only the outcome (no IDs) is logged. The queued-command veto is the one exception (see "Queued commands").

### Shared Chat rooms
A room the owner explicitly opted into Matrix Shared Chat is never an owner+bot DM for Utils, whatever the adapter and the live roster say. This matters once every guest has left: the adapter then classifies the room `dm` (at most two members) and its roster is exactly owner + bot. The check is Utils' own, so it holds in either plugin hook order and whether or not Shared Chat consumes the message. It runs before any request: no `/newroom`, no listing, no rewrite or drop by the discovery hook (Shared Chat or the gateway decides), and no leave cleanup (`shared`; re-checked just before each release).
- **Which rooms**: every key of the policy's `rooms` mapping, as written and stripped, whatever its guest list (an emptied one included), whether its entry is valid or not (Shared Chat quarantines an invalid room: still its room), and whether or not the Shared Chat plugin is loaded.
- **Sticky for the process**: Shared Chat keeps quarantining its last good rooms when an edit makes its policy invalid, and Utils cannot judge that validity. So a room named by any read in this gateway process stays excluded until the gateway restarts. This only ever adds exclusion.
- **Unknown opt-in**: if `config.yaml` cannot be read or parsed (the loader's `FailedConfigRead` fallback), or the policy (or its `rooms`) is present but not a mapping, Utils cannot tell which rooms are shared. It is then unavailable everywhere (no action, no request), and its discovery hook stands aside entirely.
- A DM on the generic admission allowlist (`MATRIX_ALLOWED_ROOMS`) is still a valid DM for `/newroom` and discovery; only leave cleanup keeps allowlisted rooms (its existing protected-room guard).
- **Unknown or unloaded opt-in: exact routing.** With the opt-in unknown (anywhere, even in the owner's genuine DM) or in a room named by a Shared Chat policy while the plugin is disabled or not loaded (as a group, or guest-empty and classified `dm`), Utils stands aside: no rewrite or drop, no homeserver request, no ledger row, no Utils reply. The owner then sees only the pinned gateway's stock routing and Utils' generic veto:

  | Owner sends | Idle | While a turn runs (gateway-busy lane, default mode) |
  |---|---|---|
  | `/` | generic veto notice ("…nothing was listed or run…"), no model | stock interrupt; the re-queued turn gets the generic veto |
  | `/m` | the gateway's stock "Unknown command `/m`…" reply | stock interrupt; the re-queued turn gets the generic veto |
  | `/newroom <name>`, `!newroom <name>` | nothing (Utils' handler is silent, no request) | stock interrupt; the re-queued turn gets the `/newroom` veto ("…was not run…") |
  | `/commands-matching …` | nothing (the listing is silent) | stock interrupt; the re-queued turn gets the generic veto |
  | `!`, `!m`, other text | an ordinary model turn on that text | redirected into the running turn as ordinary text |

  No room is created and nothing is listed; a notice is one of the two fixed strings and never repeats the owner's text (only the gateway's own unknown-command reply names the typed word). On the adapter-busy lane the same words follow "Known seam" (in "Queued commands" below).

### Owner-only `/newroom`
- Runs only after the owner+bot DM is verified (above). Then, via the homeserver API:
  - the bot is on the **same homeserver domain** as the owner (`server_of(bot) == server_of(owner)`; the new room does not federate), else silent;
  - the triggering event exists in **that** room, was sent by the owner (`m.room.message` or `m.room.encrypted`), and is at most 600 seconds old (`EVENT_MAX_AGE_S`); a spoofed or unknown event is silent, a late one gets "too old".
- Replies (the usage text, "too old", the link to the new room, failures) go only to the verified DM the owner typed the command in. A re-delivered event whose DM has since become a group gets nothing. The source DM itself need not be encrypted; the **created** room always is (below).
- Titles are validated to one line of 1–64 printable characters (rejecting all Unicode control/format characters, including newlines, tabs, NUL, and bidi overrides).
- A `/newroom` the gateway queued as a model turn is vetoed before inference (see "Queued commands").

### Queued commands (the `pre_llm_call` veto)
`pre_llm_call` carries no room or chat type, so its veto cannot be room-scoped. It is a fail-closed backstop: a Matrix turn whose text is `/newroom …`, `/commands-matching …`, `/`, or `/<letters>` that is no exact command (behind any prefix the gateway adds) ends before any inference with one fixed notice ("…was not run…" / "…nothing was listed or run…"). It reveals nothing and runs nothing.
- **Kept off every lane the plugin can see**: idle, and on the gateway-busy lane (a turn running while the adapter's own guard is not held), the discovery hook drops these forms outside the verified DM before any turn (above). So an idle bare `/` in a group or a stale DM, or a busy `/m` / `/newroom` there that reaches the gateway, posts nothing and reaches no model. In the verified DM a busy `/newroom` is still queued and its veto tells the owner to send it again.
- **Known seam (pinned gateway)**: on the adapter-busy lane, the base adapter hands a busy slash word (`/m`, `/newroom …`, `/commands-matching …`) to `GatewayRunner._handle_active_session_busy_message`. That method interrupts (default busy mode) and queues it **without running any plugin hook**. Its replay (`_run_agent_drain_pending` → `_run_agent_queued_followup`) reaches only `pre_llm_call`, whose veto must carry a non-empty message, and that message is delivered. In a group such a queued Utils word therefore still gets the fixed notice. It never reaches a model, and nothing is run. No supported plugin interface can make that replay both silent and model-free. The minimal fix is in the gateway: offer the busy unrecognized slash word to `pre_gateway_dispatch` before interrupting or queueing it (the anticipated "exact-miss" change the skipped tests document).
- **Stock busy behavior is kept** (no gateway patch): while a turn runs, the gateway's own busy acknowledgment (on by default: `display.busy_ack_enabled`, carried as `HERMES_GATEWAY_BUSY_ACK_ENABLED`; at most one per 30 s; built from its own status templates such as the elapsed time, not from the owner's text) and its default-mode interrupt still happen for a slash word Utils does not drop; the interrupt's message is what the gateway re-queues as the next turn (the pinned `_interrupt_message` contract), and that turn is the one the veto withholds. Plain text mid-run is steered or redirected into the running turn as the gateway does for any text.
- **Attachments (known limit, documented, not changed)**: Utils' ingress hook never drops, rewrites or answers a message that carries an attachment, so ordinary attachment chat is untouched (a caption such as `look at this`, `what about /m?` or `!m` reaches the model with the attachment). The gateway itself dispatches a caption whose command word it knows, as it does typed text (`/help` answered, `/m` its stock unknown-command reply, `/newroom …` Utils' handler with the same DM verification). A caption whose command word is empty (exactly `/`, or text shaped like `[x] /`) becomes a model turn whose text is the bare caption (natively routed images) or an attachment note then the caption (files). `pre_llm_call` has no attachment, room or lane field, and that text is exactly what a busy-queued `/` turn carries, so the veto withholds it with the generic notice: no model, nothing run, nothing echoed. Exempting attachment turns elsewhere is not safe on the pinned gateway: an attachment that arrives while a command is queued is merged into it (`merge_pending_message_event`), so a queued `/newroom …` would reach the model as a "caption". Resend the attachment with another caption, or none.

### Command discovery
- `pre_gateway_dispatch` rewrites `!`, `!<letters>`, `/`, `/<letters>` only for the owner in a verified owner+bot DM.
- In a Shared Chat room (or while that opt-in is unknown) it returns before any request, whatever the hook order, so Shared Chat's own handling is never pre-empted.
- Elsewhere it drops (`skip`: no reply, no turn) only Utils' reserved forms that would otherwise become a model turn, be queued for one, or be answered. It does this only for a sender the gateway authorizes, and not when a pending reply prompt would take the text (an unauthorized sender is left to the gateway's auth). The reserved forms are:
  - a `/` or `/<letters>` discovery request that is no exact command;
  - Utils' own `/newroom …` and `/commands-matching …`. These are dropped outside an owner adapter-DM. In the owner's adapter-DM they are dropped only while a turn runs there and the live roster refutes the DM; idle, Utils' own handler decides;
  - `!` and `!<letters>`, only from the owner in a room the adapter classified as a DM whose live roster refutes it (a stale DM). In a room the adapter calls a group, an unknown `!` word is chat text, as the adapter itself treats it.
- Everything else is untouched: plain text, anything with arguments, exact built-in, skill, quick and other plugins' commands (`/help`, `/mood`, `!help`, …), and `!` words in groups. A room the adapter calls a group gets no room API call.
- The `commands-matching` listing re-verifies the DM itself (it can be typed by name) and says nothing anywhere else. `/newroom` appears in it only there.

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

### Leave cleanup (owner leaves a room)
Wired through the supported `ctx.register_platform_handler("matrix", factory)` seam: the Matrix adapter calls the factory with its mautrix client after its initial sync, and the plugin adds an `m.room.member` handler. Nothing is patched.

**What disappears, and what does not.** Only the room's route bindings change: the gateway's route-index entries that make the room (and each of its threads) continue a given Hermes conversation. Each one is **unlinked**: the route names no conversation any more, and no placeholder conversation is created. A prompt the returning owner sends in that room (or thread) starts a fresh conversation instead of silently continuing the old one. Nothing else changes:
- every Hermes session row, its title, its messages and its transcript files stay exactly as they were. Nothing is created, deleted, ended, archived or relabelled. The old conversation stays in listings and can be resumed explicitly. In Matrix that means `/resume --cross-room <title>` in that room: stock Matrix `/resume` finds a target's room only from a live route, so any conversation no route names (after `/new`, or after this unlink) needs the flag;
- every other route stays as it was, including any route of another room, group, thread, profile or platform that names the very same session ID (for example a group that resumed the conversation with `/resume --cross-room`);
- no Matrix event is redacted, kicked, or admin-purged; after a full unlink (`unbound`) or on an empty private owner DM (`nothing`), and unless `leave_unlinked_dm: false`, the bot itself leaves and forgets the room with its own token (below).

**Telegram parity.** In the pinned source, `TelegramAdapter._prune_stale_dm_topic_binding` calls `SessionDB.delete_telegram_topic_binding` once Telegram confirms a DM topic is gone. That deletes exactly one `(profile, chat, thread)` row of `telegram_dm_topic_bindings`, best-effort, and never touches `sessions` or `messages`. Matrix has no binding table: its binding is the route-index entry. Two Matrix differences shape the mechanism:
- A Telegram topic ID never comes back, but a Matrix room ID survives a leave and the owner can rejoin it.
- An entry that is only popped is re-adopted from the still-open old row on the next prompt (`SessionStore._route_recover` → `find_latest_gateway_session_for_peer`, which matches by route key).

So each exact route key is unlinked with the patched core's own exact-route operation, `SessionStore.unlink_route(key, expected_session_id=..., expected_entry=...)`:
- it is a compare-and-swap under the store lock: the key must still hold exactly the validated entry object, and its durable routing row must still name the same conversation;
- in one `state.db` transaction it deletes that one routing row and writes a durable per-key **recovery barrier** (`state_meta` key `gateway.route_unlinked.v1.<key>`) naming every conversation bound to that route at that moment. Key recovery, peer-tuple recovery and every routing save (stale snapshots, delayed upserts, another process, the legacy `sessions.json` import) honour the barrier, so pruning the fresh conversation, losing the routing index or a restart does not bring the old conversation back;
- it is announced through the store's `route_named(key, None, ...)`, so a live view of the old conversation detaches to the apps;
- unlike `/new`, it never ends the predecessor (the same ID can be another chat's conversation).

Then the runner's own per-route boundary funnels run for exactly that key (`_clear_conversation_scope`, and `_evict_cached_agent` as a soft release). This step is **best-effort**: a failure is logged as `runner-cleanup=failed` and the route stays released. The pinned agent cache re-reads the transcript of whichever session the route names on every turn.

- **Not a Shared Chat room**: a room opted into Matrix Shared Chat (see "Shared Chat rooms") is never cleaned (`shared`), with no homeserver request. Neither is any room while that opt-in is unknown. The opt-in is read again right before each release.
- **Trigger**: only an `m.room.member` event whose `state_key` **and** `sender` are the owner, with membership `leave` over a previous membership of `join`. Invites, rejected invites, kicks (sender is not the owner), bans, unbans, other members and the bot are ignored without any request.
- **No history**: the departure must be at most 600 seconds old, and no older than the moment the handler was wired (5 s clock slack). Departures from before the gateway started are never acted on. An adapter reconnect wires the handler again; a re-delivered departure is `replayed`.
- **Confirmation** (after a 5 s settle delay), read-only via the homeserver:
  - the bot session is not the owner;
  - the event exists in that room with the same shape;
  - its previous membership was `join` (`unsigned.prev_content`, or the `replaces_state` event).
- **Prior owner+bot DM, positively verified**: the room state at the leave (`GET /rooms/{id}/context/{leave}?limit=0`, unfiltered, so full state) must show:
  - the bot joined;
  - the owner joined (state before the event) or left by exactly this event (state after it);
  - nobody else joined, invited or knocking.

  Either reading of "state at the event" gives the same answer, because the owner's leave changes no one else's membership. Nothing is inferred from "the bot is alone now", and no adapter or `m.direct` cache is trusted. Missing, malformed or ambiguous state refuses the cleanup (`not-dm`). So does any membership value other than the spec's five; only `leave` and `ban` count as inactive, so known inactive history never blocks a real DM.
- **Current corroborating view**: the live roster (`/members`) must show:
  - the owner's current member event is **exactly this leave** (no rejoin, and no later leave that is its own departure);
  - the bot is still joined;
  - nobody else is joined, invited or knocking.

  It is checked once after the prior-DM proof, and again after everything else, just before releasing. An unknown membership value there is `unconfirmed`.
- **Encrypted and invite-only gate (`not-private`)**: before the first route is unlinked, the room must have Megolm encryption (`GET /_matrix/client/v3/rooms/{roomId}/state/m.room.encryption/` with `algorithm == "m.megolm.v1.aes-sha2"`) **and** be invite-only (`GET /_matrix/client/v3/rooms/{roomId}/state/m.room.join_rules/` with `join_rule == "invite"`). An unencrypted room, any other join rule (`public`, `knock`, `restricted`, `knock_restricted`), missing or malformed state, or a lookup error stops immediately with `not-private`: nothing is unlinked and the bot does not leave.
- **Once**: each departure event acts at most once. `leave.db` keeps only a hash of the event ID and an outcome. A failure is not retried.
- **Exact bindings**: the room route and its thread routes. Each must be:
  - a DM-typed gateway route (`origin.chat_type == "dm"`) on Matrix for exactly that room ID;
  - one whose origin user is the owner, in the adapter's own profile;
  - under the key the session store itself derives for that origin.

  Never touched: a group-typed route of the same room (from a time it was a group), other rooms, other platforms, other profiles, other users' routes, and detached app keys.
- **Running or queued work keeps that binding** (`partial`; the other routes go on). This covers:
  - a turn in the runner's running slot for the route;
  - anything the core's own idle requirement (`hermes_state_mutation_guards.require_idle`, read-only here) refuses across the conversation's entire compression lineage (its root session ID, every intermediate segment, and the compression tip): queued, started or unknown admissions, live workers, a transcript turn lease or a compression lock;
  - a route whose row is missing;
  - inside the core's unlink itself (`busy`): an async delegation of that conversation still running in this gateway process, or one the durable delegation ledger records as running, or as finished with its completion still queued for delivery (within the ledger's 48 h replay window; across the whole compression lineage). Its result still needs the binding;
  - an active `/loop`, `/heartbeat` or `/goal` across the conversation's compression lineage (`scheduled`).
- **Re-checked right before each release** (one worker-thread call, no await before the release), and the whole cleanup stops if anything changed:
  - the Shared Chat opt-in;
  - the operator protections;
  - the whole set of the room's bindings (key → session ID) must still equal the validated one, less what was already released.

  A change stops everything (`changed` / `protected` / `shared`, or `partial` once something was released). The release itself publishes only if the key still holds exactly the validated entry object; if another writer (a `/resume`, a reset) won the key meanwhile, that writer's choice stands (`changed`). A relabel of the conversation by another chat (`switch_session` from a group) is not a change of this binding: the group keeps the conversation, and only the DM key is released.
- **Committed or nothing**: the unlink is one transaction. If the core refuses it, the route stays exactly as it was (`busy`/`scheduled`: kept, the others go on; `changed`/`unsupported`: stop). If the transaction fails, the outcome is `error` with nothing changed.
- **Outcomes** (`leave.db` and the log):
  - `unbound`: every DM route of the room was released;
  - `partial`: some released, some kept as busy, or a stop after a release;
  - `kept`: every route busy;
  - `nothing`: no DM route;
  - `not-private`: room is not Megolm-encrypted and invite-only (or its encryption/join-rule state could not be confirmed); nothing was unlinked and the bot did not leave;
  - `changed` / `protected` / `shared`: a check stopped before anything was released;
  - `unrouted`: no session store;
  - `unsupported`: the core has no `unlink_route` (stock Hermes), or the route is a shape it refuses (see "Core seam, durability and late work"); nothing changed;
  - `error`;
  - plus the confirmation outcomes above.
- **Protected routes** (kept, never retargeted; the plugin never edits home, cron, webhook or call settings):
  - every allowed room (`MATRIX_ALLOWED_ROOMS`);
  - the home room (`MATRIX_HOME_ROOM` or the adapter's home channel);
  - a route whose database cannot be resolved;
  - any room or route session ID (including any earlier segment in its compression lineage) named in `config.yaml`, `cron/jobs.json`, `webhook_subscriptions.json`, or a wake-capable Kanban subscription (`kanban.db` `kanban_notify_subs` with `delivery_mode` in `wake` / `notify+wake`) of the active Hermes home, the route's profile home, or the shared Kanban root.

  An unreadable file or database of these (or an unreadable compression lineage) counts as naming everything.
- **Bot leave and forget (`unbound`, or `nothing` on an empty private owner DM)**: once every DM route of the room has been unlinked (`outcome=unbound`) with cached-agent eviction succeeding (a failed eviction keeps the bot in the room with `bot-leave=eviction-failed`), or when a verified private owner+bot DM had no DM route yet (`outcome=nothing`, on a patched core with `SessionStore.unlink_route`), and `plugins.entries.matrix-utils.settings.leave_unlinked_dm` is enabled (default `true`):
  - Immediately before posting `/leave`, Utils re-runs the last-look checks: the `leave_unlinked_dm` setting, the Shared Chat opt-in, operator protections (`protected()`), that no non-detached Matrix route remains bound to the room (neither a fresh DM route nor a `group`-typed or other-user route from when the room had more members), the live roster (`current_view`: owner still on this exact leave, bot joined, nobody else joined, invited, or knocking), and `m.room.join_rules` (`join_rule == "invite"`).
  - If `m.room.join_rules` changed away from `"invite"` or became unreadable between unlink and `/leave`, Utils skips the leave (`bot-leave=not-invite-only`). Together with `current_view` confirming the bot is the sole remaining member with no pending invites or knocks, requiring `join_rule == "invite"` closes the rejoin/third-member race between the last `/members` check and `POST /leave`: nobody can join without an invite only the bot could send.
  - If any remaining Matrix route for the room is still bound (for example a `group`-typed route from a room that shrank to two members), the bot does not leave (`bot-leave=other-route`).
  - If the owner rejoined, anyone else is joined/invited/knocking, or any check fails or blocks, the bot does not leave.
  - Using the bot's own access token over the plain Matrix Client-Server API, it sends `POST /_matrix/client/v3/rooms/{roomId}/leave` and then `POST /_matrix/client/v3/rooms/{roomId}/forget` (never an admin API, purge, kick, or redact).
  - If `/leave` fails, `/forget` is not called, no retry loop runs, the routes remain unlinked (a later return starts fresh), and one outcome line (`bot-leave=leave-failed`) is logged. If `/forget` fails after a successful `/leave`, it is logged (`bot-leave=forget-failed`) and the bot never re-joins.
  - A replay of the same departure event hits the ledger (`replayed`) and makes no second request.
  - On any other outcome (`not-private`, `partial`, `kept`, `protected`, `shared`, `changed`, `unrouted`, `unsupported` on a stock core, `nothing` on a stock core or when another route remains bound to the room, `error`, or confirmation failure) or when `leave_unlinked_dm: false`, neither `/leave` nor `/forget` is called.
  - With both owner and bot gone, nobody remains in the room so it cannot be rejoined; whether and when the homeserver purges empty rooms is up to the operator's homeserver configuration.
- Logs stay a single line carrying only the outcome, counts, runner-cleanup status, and `bot-leave` status (`forgotten`, `disabled`, `skipped`, `not-invite-only`, `other-route`, `eviction-failed`, `check-failed`, `leave-failed`, `forget-failed`, or the blocking check label `rejoined`, `not-dm`, `unconfirmed`, `shared`, `protected`, `changed`): no room, event, user, or session IDs, and no message text.

### Core seam, durability and late work
Leave cleanup calls exactly one core operation, `SessionStore.unlink_route`, and treats its `RouteUnlinkRefused(reason)` as "route kept". That operation, its barrier and the rules below exist only in a **patched Hermes core** (`gateway/session.py`, `gateway/session_persistence.py`, `gateway/session_transcript.py`, `gateway/session_detached.py`, `gateway/session_route_recovery.py`, `gateway/run_notifications.py`, `gateway/run_notifications_ownership.py`, `gateway/run_turn_prepare.py`, `gateway/run_startup.py`, `gateway/slash_commands_session.py`, `hermes_state_compression.py`, `hermes_state_gateway.py`, `hermes_state_mutation_retirement.py`, `hermes_state_sessions.py`, and the new `hermes_state_route_unlink.py`). This README makes no claim that any released or deployed Hermes contains it.

- **Stock (unpatched) Hermes**: the plugin finds no `unlink_route` and reports `unsupported`. Nothing is changed, and no placeholder conversation is created. The owner's next prompt in that room continues the old conversation, as without this plugin; `/new` is the manual alternative.
- **Durability**: the routing-row delete and the barrier commit together in `state.db`. Both survive restarts and reloads, and the routing index cannot be restored onto an unlinked conversation by a stale snapshot, a delayed write, another process or the legacy `sessions.json` import. A restarted gateway still sees the route as unlinked, and the returning owner still gets a fresh conversation.
- **Only an explicit `/resume` re-links**: the barrier is lifted only by the owner's explicit, room-checked `/resume` of that route (in Matrix, `/resume --cross-room <title>` in that room, see above). The lift and the new routing row commit in **one** transaction, after the in-memory compare-and-swap and before anything is published, ended or reopened. A failed or refused write (a concurrent writer, another retirement fence, a database error) keeps the barrier, the route and every row as they were. Every automatic repoint onto the unlinked conversation is refused with nothing changed: a late async-delegation completion, the Telegram topic-binding heal, a compression advance, and a CLI `/handoff` to that chat (refused before the route is provisioned).
- **Late work after the leave**: an async delegation that finishes after the unlink, pinned to the unlinked conversation (directly, through a delegate child, or through compression), is **terminal for that chat**. Its durable delivery is dropped, the result stays in the delegation records, nothing is sent to the room, and no route is provisioned (no placeholder conversation). The pre-delivery check applies this, and so does the turn path before it can create a route. This holds whether or not the owner has returned and started a fresh conversation, and across a restart. Ordinary completions of routes that were never unlinked, and completions after an explicit `/resume`, deliver as before. Work the core can see at unlink time refuses the unlink instead (`busy`, see above); this rule covers what it cannot see.
- **Profiles**: only routes whose session rows and routing index are in one database are unlinked (the default profile, and any non-multiplexed gateway, whose keys are `agent:main:…`). A multiplexed named-profile route keeps its rows in the profile's `state.db` and its routing index in the launch home's, so the unlink cannot be one transaction and is refused (`unsupported`, nothing changed). `hermes profile rename` (`rekey_profile_routing`) does not carry a barrier to a new key. It moves only `agent:<named>:…` keys, which exist only under multiplexing, where the unlink is refused anyway; supported keys and their barriers are never moved.
- **Plugin isolation**: the leave watcher is wired through `ctx.register_platform_handler`, which Hermes refuses under `plugins.isolation: host` (the handler factory receives the native Matrix client). Under host isolation, leave cleanup is not wired at all and nothing is released; it needs in-process plugin loading.
- **Residuals**:
  - A barrier is permanent per key until an explicit `/resume` onto fenced history. One `state_meta` row per unlinked key, never pruned. That `/resume` removes the key's whole barrier, including conversations from earlier leaves of the same key.
  - The fence follows compression lineage only. Other descendants of an unlinked conversation are not fenced (a branch is a new conversation). Misreading errs toward a fresh conversation for that key only.
  - Live delegation knowledge is per gateway process (in memory), plus the shared durable ledger. A completion this gateway cannot see at unlink time is handled by the late-work rule above, not by a refusal.
  - Any automatic event pinned to the unlinked conversation is dropped on that route, not only delegation completions: a background-process notice, or a plugin injection without a strict pin. Background processes still running refuse the unlink in the first place.
  - Rolling back to a stock core ignores the barrier rows: the old resurrection behaviour returns (the old conversation can be re-adopted by recovery), but no data is damaged.
  - A gateway that is down during the leave, or a confirmation that fails, never acts later (see "Leave cleanup gaps").

## Limits

- **Hermes version**: Tested only against **Hermes v0.23.0**.
- **Private Hermes internals**: This plugin imports private, undocumented Hermes internals and relies on internal `GatewayRunner` methods. A Hermes upgrade can break it without notice:
  - `gateway.slash_access` (`policy_for_runner_source`)
  - `gateway.run._check_unavailable_skill`
  - `tools.*` (`tools.clarify_gateway`, `tools.slash_confirm`, `tools.approval.has_blocking_approval`)
  - `plugins.platforms.matrix.adapter._resolve_matrix_bang_command` and `_re` (the gateway test suite also exercises the Matrix adapter's bang-command normalization)
  - Leave cleanup: the platform-handler `adapter` (`gateway_runner`, `build_source`, `config.home_channel`), `GatewayRunner.session_store`, `_running_agents`, `_clear_conversation_scope`, `_evict_cached_agent_at_boundary` and `_evict_cached_agent`, `SessionStore.list_sessions` / `unlink_route` and `gateway.session.RouteUnlinkRefused` (patched core only) / `_generate_session_key` / `_db_for_key`, `SessionDB.conversation_idle_for_unlink` (patched core only) / `_read_ctx` / `db_path`, `hermes_state_route_unlink.compression_lineage_on` (stock fallback: `hermes_state_compression._CHAIN_CAP` and `hermes_state_mutation_guards._continuation_edges`), `hermes_state_mutation_guards.require_idle`, the `sessions.end_reason` column, `cron.jobs._current_cron_store`, `hermes_cli.webhook._subscriptions_path`, `hermes_cli.kanban_db` (`kanban_db_path`, `kanban_home`, `boards_root`), and `mautrix.types.EventType`
  - `hermes_cli.*` (`hermes_cli.commands`, `hermes_cli.plugins`)
  - `agent.secret_scope` (`get_secret`, `current_secret_scope`, `current_secret_scope_home`, `set_secret_scope`, `reset_secret_scope`, `UnscopedSecretError`), `tui_gateway.launch_profile_policy` (`launch_body`), plus `agent.skill_commands`, `agent.skill_bundles`, and `agent.skill_utils`
  - `plugins.plugin_storage` (`plugin_data_dir`)
  - `hermes_constants` (`get_hermes_home`)
  - `hermes_cli.config.load_config_readonly` and `hermes_cli.config_read_errors.FailedConfigRead` (the Shared Chat opt-in, read-only)
  - Private `GatewayRunner` helpers (`_peek_session_state`, `_is_user_authorized_for_source`, `_session_key_for_source`, `_is_session_running`, `_hm_quick_commands`, `_SLASH_CONFIRM_CMD_CHOICES`, `_slash_confirm_text_choices`).
- **Single-owner scope, DM-only**: every feature deliberately refuses configurations with more than one `MATRIX_ALLOWED_USERS` entry, and acts only in owner+bot DMs. The number of `MATRIX_ALLOWED_ROOMS` entries does not matter. This is not a clearance to run other features (such as Shared Chat) on the same bot: that topology needs its own decision.
- **Trust in the homeserver**: the DM check and the prior-DM proof are only as good as the bot's homeserver's `/members` and `/context` answers (the spec'd Client-Server API, unfiltered). A homeserver that returned partial state there would be believed.
- **Queued Utils words in a group (gateway seam)**: see "Queued commands": on the adapter-busy lane a queued `/m` or `/newroom …` in a group still ends in the fixed veto notice (never a model turn), and the default busy mode also interrupts the running reply, as it does for any unrecognized slash word mid-run. Closing this needs the gateway to offer that lane to `pre_gateway_dispatch`.
- **Shared Chat opt-in**: Utils mirrors Shared Chat's documented configuration contract (`plugins.entries.matrix-shared-chat.settings.policy.rooms` and its legacy `config` subtree fallback), not its code. A room once named stays excluded until restart. While the opt-in is unknown (or in a configured room while Shared Chat is not loaded), Utils stands aside and the owner gets the gateway's stock routing plus the generic veto notice; see "Unknown or unloaded opt-in: exact routing".
- **Attachments with a slash caption**: see "Queued commands": a file or image whose caption is exactly a bare `/` (or a `[x] /`-shaped text) gets the generic veto notice instead of a model reply, in any room. The pinned `pre_llm_call` cannot tell it from a busy-queued `/` turn.
- **Leave cleanup needs the patched core**: see "Core seam, durability and late work" above for what the core provides, what a stock core does (nothing: `unsupported`), the profile and plugin-isolation limits, and the residuals.
- **Leave cleanup gaps**:
  - A departure while the gateway is down, or one whose confirmation fails (homeserver error, including a homeserver that does not serve `/context` state), is never acted on later. The binding stays; the owner can run `/new` after coming back.
  - Protection is by ID occurrence in `config.yaml` / `cron/jobs.json` / `webhook_subscriptions.json` and wake-capable Kanban subscriptions (`kanban.db` `kanban_notify_subs`, including named boards) only. References kept elsewhere (another plugin's own database) are not consulted.
  - For the route unlink itself, the pre-unlink `/members` look is a network call (a rejoin after it only moves the binding; no stored conversation is lost). For the bot leave, requiring `m.room.join_rules` to be `"invite"` together with `current_view` (bot alone, no pending invite or knock) closes the rejoin/third-member window between the last `/members` look and `POST /leave`, because nobody can join an invite-only room without an invite only the bot could send. A homeserver administrator force-joining a user out-of-band is outside this guarantee. A failed `/leave` or `/forget` is logged once and never retried automatically; the routes stay unlinked.
  - A writer that repoints the key after the final identity check is caught by the unlink's own compare-and-swap (the exact entry object in memory, the conversation id durably): the newer binding stands (`changed`).
  - A concurrent membership change on another DAG branch, not yet resolved into the leave's state or the current roster by the homeserver, is not seen.
  - The prior-DM proof covers only the state at the leave event. Earlier history is not examined, by design.
  - If the unlink barrier cannot be read when a local app opens a conversation that was unlinked (and whose route has no entry), cold recovery keeps stock non-detached mounting without re-checking later, so prompts from that app view could land in a fresh session on the chat route.
  - If the unlink barrier cannot be read, `/resume` and `/handoff` fail closed and refuse the switch even for never-unlinked chats until retried once the database is readable.
- **Room-type changes inside a DM route**: a DM-typed route is the adapter's classification at message time, and the adapter caches room identity for 60 s. A message sent just after a third member joined can therefore land in the DM-typed route, and that route is released with the DM's. Its conversation and messages stay, as always.

## Running Tests

The full test suite requires `pytest`, `pytest-asyncio`, `httpx`, `mautrix`, and a **Hermes checkout on `PYTHONPATH`** (the gateway, command-discovery and leave-cleanup tests run against the real Hermes gateway, session store and session database classes offline with synthetic IDs; the homeserver is an `httpx.MockTransport` fake):

```bash
PYTHONPATH=/path/to/hermes pytest -o asyncio_mode=auto --rootdir=tests tests/
```

Use an absolute `PYTHONPATH` and `--rootdir=tests`: this plugin directory is a Python package named `utils`, and without the narrower collection root pytest imports it as the top-level `utils`, shadowing Hermes's own `utils.py` (`ImportError: cannot import name ... from 'utils'`). The leave-cleanup tests need the patched core described above.

The registration and manifest tests can also be run standalone with the Python standard library only (no Hermes checkout or `httpx` required):

```bash
python3 -m unittest tests/test_registration.py
```

## License

MIT — Copyright (c) 2026 Iamlel. See [LICENSE](LICENSE).
