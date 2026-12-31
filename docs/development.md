# Development

[Back to the README](../README.md)

## Run the tests

The standalone registration and manifest checks need only the Python standard library:

```bash
python3 -m unittest tests/test_registration.py
```

For the full offline suite, use a Hermes v0.23.0 source checkout on `PYTHONPATH` and an environment with Hermes's dependencies plus `pytest`, `pytest-asyncio`, `httpx`, and `mautrix`. From this repository's root:

```bash
PYTHONPATH=/path/to/hermes pytest -o asyncio_mode=auto --rootdir=tests tests/
```

Use an absolute `PYTHONPATH` and keep `--rootdir=tests`. If the plugin checkout is named `utils`, collecting it as a top-level package can shadow Hermes's own `utils.py`.

The suite uses real Hermes gateway, session-store, and session-database classes with synthetic IDs and an `httpx.MockTransport` homeserver. Tests that exercise unlinking require a Hermes core with `SessionStore.unlink_route`; stock coverage checks the fallback without unlinking. See [Leave cleanup](leave-cleanup.md#core-requirement) for the core contract.

## Source layout

| File | Responsibility |
| --- | --- |
| [`plugin.yaml`](../plugin.yaml), [`__init__.py`](../__init__.py) | Manifest and registration: `pre_gateway_dispatch`, `pre_llm_call`, `newroom`, `commands-matching`, and a native Matrix membership handler. No LLM tools. |
| [`newroom.py`](../newroom.py) | Shared owner/DM verification, Matrix API requests, room creation, and its request ledger. |
| [`command_discovery.py`](../command_discovery.py) | Command rewriting, access-policy filtering, and the discovery veto. |
| [`title_sync.py`](../title_sync.py) | Observes stored Hermes titles and mirrors them to Matrix room names. |
| [`room_leave.py`](../room_leave.py) | Departure verification, route planning, leave/forget checks, and the departure ledger. |

The plugin uses `plugins.plugin_storage.plugin_data_dir("matrix-utils")`, falling back to `<HERMES_HOME>/plugin-data/matrix-utils`. The SQLite files `newroom.db` and `leave.db` are kept at mode `0600`.

## Hermes internals

Only Hermes v0.23.0 was tested. The plugin uses internal interfaces and data layout that Hermes does not promise to keep stable. Check these when updating the compatibility target:

| Area | Dependencies |
| --- | --- |
| Command catalog and policy | `gateway.slash_access.policy_for_runner_source`, `gateway.run._check_unavailable_skill`, `hermes_cli.commands`, `hermes_cli.plugins`, `agent.skill_commands`, `agent.skill_bundles`, and `agent.skill_utils`. These supply access policy (`allow_admin_from`, `user_allowed_commands`), quick commands, and Matrix skill availability. |
| Dispatch and prompts | Matrix adapter `_resolve_matrix_bang_command` and `_re`; `tools.clarify_gateway`, `tools.slash_confirm`, `tools.approval.has_blocking_approval`; `GatewayRunner` helpers `_peek_session_state`, `_is_user_authorized_for_source`, `_session_key_for_source`, `_is_session_running`, `_hm_quick_commands`, `_SLASH_CONFIRM_CMD_CHOICES`, `_slash_confirm_text_choices`. The suite also exercises the adapter's bang-command normalization. |
| Title sync | `SessionDB.sanitize_title` and `get_session_title`, `SessionStore.peek_session_id`, and the runner's `_session_db`. |
| Config and profile scope | `hermes_cli.config.load_config_readonly`, `hermes_cli.config_read_errors.FailedConfigRead`, `hermes_constants.get_hermes_home`, `plugins.plugin_storage.plugin_data_dir`, `agent.secret_scope` (`get_secret`, `current_secret_scope`, `current_secret_scope_home`, `set_secret_scope`, `reset_secret_scope`, `UnscopedSecretError`), and `tui_gateway.launch_profile_policy.launch_body`. |
| Leave handler and route planning | The native platform-handler adapter (`gateway_runner`, `build_source`, `config.home_channel`) and `mautrix.types.EventType`; `GatewayRunner.session_store`, `_running_agents`, `_clear_conversation_scope`, `_evict_cached_agent_at_boundary`, and `_evict_cached_agent`; `SessionStore.list_sessions`, `_generate_session_key`, `_db_for_key`; `SessionDB._read_ctx`, `db_path`, and the `sessions.end_reason` column. |
| Leave guards and integrations | `hermes_state_mutation_guards.require_idle`, `cron.jobs._current_cron_store`, `hermes_cli.webhook._subscriptions_path`, and `hermes_cli.kanban_db` (`kanban_db_path`, `kanban_home`, `boards_root`). |
| Patched-core unlinking | `SessionStore.unlink_route`, `gateway.session.RouteUnlinkRefused`, `SessionDB.conversation_idle_for_unlink`, and `hermes_state_route_unlink.compression_lineage_on`. Stock lineage lookup uses `hermes_state_compression._CHAIN_CAP` and `hermes_state_mutation_guards._continuation_edges`. |

For everyday bug reports, see the [README](../README.md#development). For security issues, follow the [security policy](../SECURITY.md).
