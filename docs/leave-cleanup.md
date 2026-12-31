# Leave cleanup

[Back to the README](../README.md)

A **route** is Hermes's binding from a chat or thread to a saved conversation. Leave cleanup removes eligible routes when the owner voluntarily leaves an encrypted, invite-only DM with the bot. If the owner returns to an unlinked route, the next message starts a fresh conversation. As with Hermes's cleanup of a deleted Telegram DM topic, the saved conversation is not deleted.

[Core requirement](#core-requirement) · [Eligibility](#eligibility) · [Protected routes and active work](#protected-routes-and-active-work) · [When the bot leaves](#when-the-bot-leaves) · [Outcomes](#outcomes) · [How unlinking works](#how-unlinking-works)

## Core requirement

Leave cleanup requires the patched `SessionStore.unlink_route` operation ([upstream request #166404](https://github.com/NousResearch/hermes-agent/issues/166404)). Installing the plugin does not patch Hermes. On stock Hermes, an eligible leave with routes to unlink reports `unsupported`; if there are no routes it reports `nothing` with `bot-leave=skipped`. In both cases the plugin leaves the routes and the bot's membership alone. Use `!new` when you return if you want a fresh conversation.

The watcher uses `ctx.register_platform_handler("matrix", ...)` to subscribe to `m.room.member` events on the adapter's native Matrix client after initial sync. It is not registered with `plugins.isolation: host`; use in-process loading if you need leave cleanup. The core also requires the session rows and routing index to be in the same database. Default and non-multiplexed gateways use `agent:main:…` routes; multiplexed named-profile routes split their session and routing data across databases and are refused as `unsupported`.

## What changes

- Only the eligible room route and its thread routes are unlinked. No placeholder session is created, and no session is ended, archived, renamed, or deleted. Titles, messages, and transcript files stay available. Routes in other chats or profiles stay bound even if they point to the same conversation.
- You can deliberately resume the old conversation with `/resume --cross-room <title>` (or `!resume --cross-room <title>`) in Matrix. The flag is needed if no live route identifies the old conversation's room, as can happen after unlinking or `/new`.
- The plugin does not redact Matrix events, kick anyone, or use an admin purge. The bot may leave and forget the room using its own token, subject to the checks below.

## Eligibility

1. **A fresh self-leave.** The membership event must change `join` to `leave`, with the owner as both `sender` and `state_key`. Kicks, rejected invites, bans, unbans, bot departures, and other members' departures are ignored. The event must be at most 600 seconds old and no older than the watcher registration time (with 5 seconds of clock slack). Reconnects register the watcher again. Events missed while the gateway is down are not acted on later.
2. **A verified departure.** After a 5-second settle delay, the bot's token must identify a different account from the owner. The homeserver must return the same event from that room and confirm the previous `join` membership via `unsigned.prev_content` or `replaces_state`. A Shared Chat room, or unknown Shared Chat opt-in, stops cleanup without a homeserver request. See [Shared Chat rooms](matrix-behavior.md#shared-chat-rooms).
3. **A DM at the time of the leave.** Unfiltered state from `GET /rooms/{id}/context/{leave}?limit=0` must show the bot joined and the owner either joined (pre-event state) or left by this exact event (post-event state). No one else may be joined, invited, or knocking. The watcher does not infer earlier membership from the bot being alone now or from the adapter's DM label. Missing, malformed, or ambiguous state, including nonstandard membership values, blocks cleanup.
4. **The same departure now.** The live roster must show that the owner's current membership event is still this exact leave, the bot is still joined, and nobody else is joined, invited, or knocking. A rejoin, later departure, or unreadable roster stops cleanup. The watcher checks the roster after the prior-DM proof and again before making changes.
5. **Encryption and invite-only admission.** Current state must confirm `m.room.encryption` with algorithm `m.megolm.v1.aes-sha2` and `m.room.join_rules` with `join_rule: invite`. Missing or unreadable state, no encryption, or any other join rule means `not-private`: no routes are unlinked and the bot stays.

Each departure gets one attempt. The private `leave.db` ledger stores a hash of the event ID and an outcome. A failed check or a homeserver without usable `/context` state is not retried on replay. Use `!new` on return if the old route is still bound.

## Protected routes and active work

Only DM-typed Matrix routes for that exact room, owner, and adapter profile are eligible, and the session store must derive their exact keys from their origins. Group-typed routes, other users' routes, detached app keys, and routes of other rooms, platforms, or profiles are not touched.

The watcher protects every room in `MATRIX_ALLOWED_ROOMS`, the home room (`MATRIX_HOME_ROOM` or the adapter's home channel), and routes whose database cannot be resolved. It also protects a room or session ID referenced in `config.yaml`, `cron/jobs.json`, `webhook_subscriptions.json`, or wake-capable Kanban subscriptions (`kanban.db`, `kanban_notify_subs`, `wake` or `notify+wake`, including named boards). This includes earlier sessions in the route's compression lineage. The watcher checks the active Hermes home, the route's profile home, and the shared Kanban root as applicable. An unreadable protection file, database, or lineage blocks cleanup. References stored elsewhere, such as a different plugin's database, are not checked. Matrix Utils never retargets home, cron, webhook, or call settings.

A route is kept if it has active or queued work, a missing session row, or an active `/loop`, `/heartbeat`, or `/goal`. The checks cover the runner's active slot and the core's idle guard across the conversation's compression lineage, including queued, started, or unknown admissions, live workers, a transcript lease, or a compression lock. The core also refuses an unlink for active async delegation or a completion queued for delivery in the durable delegation ledger (within its 48-hour replay window). Work on one route does not prevent other eligible routes from being unlinked.

Immediately before each unlink, one worker-thread call rechecks Shared Chat, operator protections, and the entire room binding plan (keys and session IDs), minus routes already released. A changed plan stops cleanup. The unlink itself compares the exact in-memory entry and the durable session ID, so a concurrent `/resume` or reset wins rather than having its new binding removed. Renaming the conversation in another chat does not change the binding; the other chat retains the conversation.

## When the bot leaves

The bot leaves only after all eligible routes have been unlinked and cached-agent eviction succeeds, or when a verified private DM had no eligible route and the core supports unlinking. This is on by default. Set [`leave_unlinked_dm: false`](../README.md#configuration) to keep the bot in the room while still unlinking eligible routes.

Before sending `POST /_matrix/client/v3/rooms/{roomId}/leave`, the watcher rechecks the setting, Shared Chat opt-in, operator protections, and that no non-detached Matrix route remains bound to the room. A fresh DM route, a group route, or another user's route keeps the bot in the room. It also confirms the bot is the sole remaining member with no pending invites or knocks, the owner's current membership event is still the same leave, and the room remains invite-only. With the bot alone in an invite-only room, no one can normally rejoin without its invitation. An administrator force-joining someone out of band is outside this guarantee.

Only a successful leave is followed by `POST /_matrix/client/v3/rooms/{roomId}/forget`. If either request fails, the plugin logs the status once; it does not retry or rejoin the room. Routes already unlinked stay unlinked. An empty invite-only room cannot be rejoined through normal membership flow; whether the homeserver purges an empty room is up to its operator.

## Outcomes

| Cleanup outcome | Meaning |
| --- | --- |
| `unbound` | All eligible room and thread routes were released. |
| `partial` | Some routes were released, but others were kept or cleanup stopped mid-plan. |
| `kept` | No eligible route was idle or safe to unlink. |
| `nothing` | No eligible routes existed. Stock Hermes skips the bot leave in this case. |
| `not-private` | Encryption or invite-only state did not pass verification. |
| `protected`, `shared`, `changed` | A protection, Shared Chat exclusion, or a concurrent binding change stopped cleanup before any release. |
| `unsupported`, `unrouted` | The core does not support unlinking the route, or no session store was available. |
| `stale`, `replayed`, `not-dm`, `unconfirmed`, `rejoined`, `no-secret-scope`, `error` | The departure could not be processed or verified. A failed route transaction leaves that route unchanged. |

The leave outcome log records status, counts, `runner-cleanup`, and `bot-leave`, without room, event, owner, or session IDs or message text. `bot-leave` distinguishes `forgotten`, `disabled`, `skipped`, `not-invite-only`, `other-route`, `eviction-failed`, `check-failed`, `leave-failed`, and `forget-failed`, or names the blocking check (`rejoined`, `not-dm`, `unconfirmed`, `shared`, `protected`, `changed`).

## How unlinking works

A deleted Telegram topic ID does not return. A Matrix room ID persists after a leave, and Hermes's normal recovery can reconnect a route to a still-open conversation. Removing an index entry alone is therefore insufficient.

The patched core compares the validated route entry and expected session ID under the store lock. In one `state.db` transaction it deletes the routing row and records a durable recovery barrier for the exact route key (`gateway.route_unlinked.v1.<key>` in `state_meta`). Recovery and routing saves honor the barrier across restarts, delayed writes, stale snapshots, other processes, and legacy `sessions.json` import. The store publishes the detached binding to live app views with `route_named(key, None, ...)`. The gateway clears the route's conversation scope and evicts its cached agent on a best-effort basis. If this cleanup fails, the route stays unlinked and the failure is logged; failed eviction blocks the bot leave.

Only an explicit, authorized `/resume` onto the fenced history removes the barrier for that key, in the same transaction as the new routing row. If the compare-and-swap or database write fails, the route and barrier stay as they were. Automatic recovery, Telegram binding repair, compression advances, and CLI `/handoff` cannot reattach the old conversation. Late work pinned to the old conversation, including an async delegation or background-process notice, is dropped for that route without sending a message or creating a placeholder. A dropped delegation result remains in the delegation records. This holds across restarts and after a fresh conversation is started. Other routes and work after a deliberate resume are unaffected.

### Limits of these checks

- Verification depends on complete membership state from the homeserver. It covers the state at the leave event and the current roster, not earlier membership history or concurrent events on an unresolved room-state branch. A rejoin after the final roster check can affect the routing decision; no conversation data is deleted. Because the adapter caches DM classification for up to 60 seconds, a message just after a third person joins can land in an existing DM-typed route and be unlinked with it. Its messages remain saved.
- The barrier retains one row per unlinked route key until explicit resume onto fenced history, which clears the whole barrier for that key. It follows compression lineage, not independent branches. `hermes profile rename` moves only multiplexed named-profile keys, which the unlink operation already refuses; it does not move supported keys or barriers.
- A rollback to stock Hermes ignores the barrier rows and can recover the old binding again; it does not destroy saved data. If a local app opens an unlinked conversation while the barrier is unreadable, stock cold recovery may mount a non-detached view whose prompts land in a fresh session. `/resume` and `/handoff` refuse a switch while the barrier is unreadable, even for a never-unlinked route; retry after the database is readable.

See [Development](development.md#hermes-internals) for the internal interfaces used by the plugin.
