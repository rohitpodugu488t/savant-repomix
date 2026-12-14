Audit of the provided tree. Where a file isn't in this snapshot (the pack is explicitly a subset), I say so rather than assume its contents.

---

## 1. End-to-end execution lifecycle: `compile` → superstep loop → channels → checkpointing → interrupt/resume

**1.1 Compilation (`libs/langgraph/langgraph/graph/state.py`)**
- `StateGraph.compile()` calls `self.validate()`, resolves output/stream channels, applies `_NodeDefaults` (error handler, retry, cache, timeout), and builds `CompiledStateGraph(builder=self, channels={**self.channels, **self.managed, START: EphemeralValue(...)}, input_channels=START, stream_mode="updates", checkpointer=ensure_valid_checkpointer(checkpointer), node_error_handler_map=..., stream_transformers=...)`.
- When `LANGGRAPH_STRICT_MSGPACK` is on it computes a serde allowlist (`_serde.build_serde_allowlist`) and wraps the saver with `_serde.apply_checkpointer_allowlist` (→ `BaseCheckpointSaver.with_allowlist`).
- Nodes are attached by `attach_node`: each becomes a `PregelNode` with `triggers=[branch:to:<name>]`, `channels` (ROOT if single input), a `mapper`, writers, and `bound=node.runnable`. Edges become `ChannelWrite`s to `branch:to:<target>`; waiting edges create `join:...` channels backed by `NamedBarrierValue` / `NamedBarrierValueAfterFinish` (`channels/named_barrier_value.py`). Branches become `BranchSpec.run` writers, with static writes exposed via `ChannelWrite.get_static_writes`.
- `compiled.validate()` runs `validate_graph` (`pregel/_validate.py`) and builds `trigger_to_nodes`.

**1.2 Invocation and the loop (`libs/langgraph/langgraph/pregel/main.py`, `_loop.py`)**
- `Pregel.invoke()`/`ainvoke()` drive `stream()`/`astream()`. `_defaults()` resolves the saver via `_resolve_checkpointer()` (config `CONFIG_KEY_CHECKPOINTER` inheritance for subgraphs; `checkpointer=True` raises at root), plus store/cache/durability/interrupt sets.
- `SyncPregelLoop.__enter__` / `AsyncPregelLoop.__aenter__`:
  1. `checkpointer.get_tuple/aget_tuple(checkpoint_config)` (or `ReplayState.get_checkpoint` for subgraph time-travel, `_replay.py`).
  2. `channels_from_checkpoint`/`achannels_from_checkpoint` (`pregel/_checkpoint.py`) rebuild channels. For `DeltaChannel` it batches all channels needing replay into one `saver.get_delta_channel_history(...)` call; transcript pointers go through `saver.get_transcript(...)`.
  3. `_first()` decides `is_resuming`, `is_time_traveling`, `_addressed_checkpoint_superseded`, forks, maps `Command` via `map_command`, applies input writes with `apply_writes`, and writes an input checkpoint (`_put_checkpoint({"source": "input"})`).

**1.3 A superstep**
- `tick()` → `_prepare_tasks_and_emit_checkpoint()` → `prepare_next_tasks` (`pregel/_algo.py`): `prepare_single_task` for PUSH (`Send`) and PULL tasks, computes triggers, task id (`_xxhash_str`), scratchpad (`_scratchpad`), `Runtime` with `ExecutionInfo`, and the task config (`CONFIG_KEY_SEND`, `CONFIG_KEY_READ` = `partial(local_read, ...)`, `CONFIG_KEY_CHECKPOINT_NS`, `CONFIG_KEY_RUNTIME`). `interrupt_before` is checked by `should_interrupt()` comparing channel versions against `versions_seen[INTERRUPT]`.
- `PregelRunner.tick()`/`atick()` (`_runner.py`) runs tasks through `run_with_retry`/`arun_with_retry` (`_retry.py`), which applies retry policies, the idle/run timeout scope (`_TimedAttemptScope`), and converts user-raised `CancelledError` to `NodeCancelledError`. On completion, `commit()` appends `ERROR` or `NO_WRITES` and calls `loop.put_writes(...)`.
- `put_writes` (`_loop.py`) persists writes through `checkpointer_put_writes` (submitted to the executor), records futures for delta-channel writes, and applies message-id stamping (`ensure_message_ids`, `pregel/_messages.py`).
- `after_tick()` → `apply_writes(checkpoint, channels, tasks, get_next_version, trigger_to_nodes)`: tasks are sorted by `writes_sort_key(task_path_str(t.path))`, `versions_seen` is updated, each channel's `update(vals)` runs (e.g. `BinaryOperatorAggregate` with the `add_messages` indexed cache in `channels/binop.py`, `DeltaChannel.replay_writes` in `channels/delta.py`), versions bump, and `finish()`/triggers are evaluated.
- `_put_checkpoint({"source": "loop"})` → `create_checkpoint` (`pregel/_checkpoint.py`) writes `_DeltaSnapshot` blobs for channels selected by `delta_channels_to_snapshot`, then `_checkpointer_put_after_previous(prev_fut, delta_write_futs, ...)` waits on delta writes and the previous save, calls `TranscriptForks.put` → `checkpointer.put(config, checkpoint, metadata, new_versions)`, and advances `CONFIG_KEY_CHECKPOINT_ID`.

**1.4 Persistence shapes**
- `InMemorySaver` (`libs/checkpoint/langgraph/checkpoint/memory/__init__.py`) splits blobs from checkpoint JSON; `get_tuple` reloads blobs and orders writes by `writes_sort_key`.
- `PostgresSaver`/`AsyncPostgresSaver` (`libs/checkpoint-postgres/.../__init__.py`, `aio.py`) use `SELECT_SQL` (`base.py`) to join `checkpoint_blobs` and `pending_writes`, `UPSERT_CHECKPOINT_BLOBS_SQL`/`UPSERT_CHECKPOINTS_SQL`, and a two-stage `get_delta_channel_history`.
- `SqliteSaver`/`AsyncSqliteSaver` store checkpoint and writes inline (`checkpoint-sqlite/.../sqlite/__init__.py`, `aio.py`), with a recursive-CTE delta walk in `_delta.py`.

**1.5 Interrupt / resume**
- `interrupt()` (`types.py`) reads the scratchpad, returns a saved resume value if present, else raises `GraphInterrupt(Interrupt(...))`.
- `PregelLoop._suppress_interrupt` saves the checkpoint and pending writes and reads final output; `Pregel` surfaces `__interrupt__`.
- Resume: `Command(resume=...)` → `_first` → `map_command` → `RESUME` writes. `_reapply_writes_to_succeeded_nodes` restores finished tasks from `read_task_statuses` (`pregel/_task_status.py`), unfinished tasks rerun, `interrupt()` consumes the stored resume, and the next `after_tick` persists the new checkpoint.

---

## 2. Three non-obvious cross-package couplings

**(a) The `counters_since_delta_snapshot` string is a silent contract between core and Postgres pruning.**
- Written by `libs/langgraph/langgraph/pregel/_checkpoint.py` (`_put_checkpoint`, `create_metadata_for_update_state_api`) and consumed by `PRUNE_DELTA_THREADS_SQL` in `libs/checkpoint-postgres/langgraph/checkpoint/postgres/base.py`, which also sniffs the inline `true` marker for `_DeltaSnapshot`.
- Rename the metadata key (or change the inline marker) in core and `keep_latest` stops refusing delta threads. It then prunes ancestors a live `DeltaChannel` needs, and reconstruction silently returns empty rather than erroring. Nothing imports anything across that boundary; only a JSON key ties them.

**(b) `versions_seen` snapshot bumps feed both interrupt re-firing and `update_state`'s `as_node` inference.**
- `_mark_bumps_seen` stores composite keys under `SNAPSHOT_BUMPS`; `versions_seen_without_bumps` is used by `_infer_as_node` in `pregel/main.py`; `should_interrupt` in `pregel/_algo.py` compares raw versions.
- A change in delta snapshot cadence (`delta_channels_to_snapshot`) changes which nodes' seen versions advance. If the restoration logic drifts, `interrupt_before` re-fires on an already-consumed step, or a bare `update_state` attributes the update to the wrong node. Covered indirectly by `test_update_state_after_an_exit_snapshot_infers_the_last_writer` and the `SNAPSHOT_BUMPS` comments.

**(c) Subgraph namespace matching is shared string-prefix logic across four modules.**
- `Pregel.get_subgraphs` (`namespace.startswith(name + NS_SEP)`), `ReplayState._is_first_visit` (`rsplit(NS_END)`), `_checkpoint_ns_for_parent_command` (`_retry.py`, drops numeric selector segments), and `checkpoint_map` patching all parse the same `|`/`:` syntax.
- Change where `_loop.subgraph_counter` inserts the numeric segment and `checkpointer=True` subgraphs invoked twice in one node can replay from the wrong ancestor, or the second call gets treated as a first visit. `test_second_call_of_a_checkpointer_true_subgraph_reads_its_own_history` pins `"node"` vs `"node|1"`.

---

## 3. Serialization / deserialization security audit

### Findings

| # | Sev | Location | Issue |
|---|-----|----------|-------|
| 1 | High (given DB write access + config) | `libs/checkpoint/.../serde/jsonplus.py::loads_typed` | If `pickle_fallback` is enabled, a `"pickle"` blob is passed to `pickle.loads`. `SerdeConfig.pickle_fallback` in `libs/cli/langgraph_cli/schemas.py` documents a default of true when unconfigured, while `JsonPlusSerializer`'s own default is false. Anyone who can write checkpoint bytes gets code execution. |
| 2 | High (default behaviour) | `jsonplus.py::_create_msgpack_ext_hook.ext_hook` | Unless `LANGGRAPH_STRICT_MSGPACK` is set, `allowed_msgpack_modules` defaults to permissive (`True`), and any importable `(module, name)` constructor is imported and called. A poisoned checkpoint can trigger arbitrary module-level side effects. Strict mode limits this to `SAFE_MSGPACK_TYPES`. |
| 3 | Medium | `jsonplus.py::ext_hook`, `_msgpack_ext_hook_to_json` | Nested `Ext` payloads recurse through `ext_hook` with no depth bound, so a deeply nested crafted blob crashes with `RecursionError`/CPU burn (availability, not RCE). |
| 4 | Medium | `libs/sdk-py/langgraph_sdk/sse.py::{BytesLineDecoder,SSEDecoder}` | Line and event buffers are unbounded. A hostile or broken server that never sends a newline (or one huge event) grows client memory without limit. There is no max-line/max-event cap. |
| 4b | Medium | `libs/cli/langgraph_cli/templates.py::_download_repo_with_requests` | Downloads a remote ZIP and calls `ZipFile.extractall(path)` with no member validation: zip-slip via `../` names, absolute paths, or symlink entries. (`archive.py`'s tar path is correctly filtered by `_tar_filter`, which drops symlinks/hardlinks and `..` components.) |
| 5 | Medium | `jsonplus.py::_reconstruction_fallback` | A type that fails to reconstruct returns its serialized payload into state instead of being dropped, which poisons state with a dict where a message/model was expected. Documented, but easy to miss. |
| 6 | Low | `jsonplus.py::_reviver` / `_is_safe_json_type` | Legacy `lc=2` JSON revives types in `SAFE_MSGPACK_TYPES` without an explicit `allowed_json_modules` entry. Intended backwards compatibility, but it widens the implicit allowlist; adding a class to the safe set now changes JSON revival too. `method` dispatch is correctly ignored (GHSA-fjqc-hq36-qh5p regression tests present). |
| 7 | Low | `langgraph/channels/binop.py::_get_overwrite` | The serialized `{"type": "__overwrite__", "value": ...}` form is indistinguishable from a legitimate channel value with those keys, so a user-supplied dict can be treated as an `Overwrite` and bypass a reducer. The `{"__overwrite__": ...}` sentinel has the same collision. |
| 8 | Low | `libs/sdk-py/.../_sync/stream.py` | Several blocking waits (`_BlockingResult.result()`, `handle.output`) have no timeout. A missing terminal event blocks the caller forever unless it goes through `thread.output.with_timeout(...)`. Tests use bounded waits specifically to catch this class of regression. |
| 9 | Info | `libs/checkpoint/.../memory/__init__.py::PersistentDict` | Uses `pickle` for on-disk persistence. Fine for the documented test/debug use of `InMemorySaver`; unsafe if lifted into production. |

### Verified controls (keep these)
- `ToolNode._inject_tool_args` strips caller/LLM-supplied values for every injected arg (`all_injected_keys`), then re-adds only trusted values.
- `ToolNode` re-raises `is_invalid_resume` errors regardless of `handle_tool_errors`, so a bad resume value can't be "fixed" by the model.
- `_validate_reconnect_location` refuses cross-origin reconnect `Location` headers (credential leak).
- `_quote_path_param` closes the path-pivot class (GHSA-w39p-vh2g-g8g5), including dot-segments.
- `validate_op_namespace` blocks dot-joined namespace collisions in store ops.
- `_orjson_default` deliberately rejects class objects, and `subp_exec` never echoes stdin (push tokens).

---

## 4. Breaking-change impact: async tenant-scoped encryption keys on every `put()` / `get_tuple()`

This is a **public API break on `BaseCheckpointSaver`**, so every saver, every caller, and every test doubles as an affected site.

### Core contracts
- `libs/checkpoint/langgraph/checkpoint/base/__init__.py` — `BaseCheckpointSaver`: `put`/`aput`, `get`/`aget`, `get_tuple`/`aget_tuple`, `list`/`alist`, `put_writes`/`aput_writes`, plus `get_transcript`, `get_delta_channel_history` and their async forms. Also decide whether `delete_thread`, `delete_for_runs`, `copy_thread`, `prune` need the key (they don't decrypt, but `copy_thread` across tenants and `prune keep_latest` read checkpoint JSON, see below).
- A key passed as a parameter has to reach methods called *internally* by savers (`self.get_tuple` from `get`, `_load_checkpoint_tuple`, `_load_blobs`, `_ordered_writes`). Otherwise the public surface accepts a key that the internal reads ignore.
- `get_checkpoint_metadata()` copies configurable scalars into metadata. If tenant id rides in `config["configurable"]`, it leaks into checkpoint metadata and search filters unless added to `EXCLUDED_METADATA_KEYS`.

### Sayer implementations
| Package | Files / classes |
|---|---|
| `libs/checkpoint` | `checkpoint/memory/__init__.py::InMemorySaver` (put, get_tuple, list, put_writes, get_transcript, get_delta_channel_history, `_load_blobs`, `_parent_refs`, `_put_transcripts`); `serde/encrypted.py::EncryptedSerializer` and `serde/base.py::CipherProtocol` (encrypt/decrypt currently take no context, so a tenant key can't be threaded without changing this protocol too) |
| `libs/checkpoint-postgres` | `checkpoint/postgres/__init__.py::PostgresSaver`, `aio.py::AsyncPostgresSaver`, `shallow.py::{Shallow,AsyncShallow}PostgresSaver`, `base.py::BasePostgresSaver` (`SELECT_SQL`, `_load_checkpoint_tuple`, `get_delta_channel_history`, `_dump_blobs`, `_dump_writes`) |
| `libs/checkpoint-sqlite` | `checkpoint/sqlite/__init__.py::SqliteSaver`, `aio.py::AsyncSqliteSaver`, `_delta.py` helpers, `utils.py::load_pending_writes` |
| Third-party savers (outside repo) | Any `BaseCheckpointSaver` subclass: public breaking change requiring a deprecation window, since `with_allowlist` already shows the pattern for compatible extension. |

### Callers in `libs/langgraph`
- `pregel/_loop.py`: `SyncPregelLoop`/`AsyncPregelLoop` (`__enter__`/`__aenter__` get_tuple, `put_writes`, `_put_checkpoint_after_previous`, `_put_pending_writes`, `_suppress_interrupt`).
- `pregel/main.py`: `_resolve_checkpointer`, `_state_checkpointer`, `_subgraph_for_namespace`, `get_state`/`aget_state`, `get_state_history`/`aget_state_history`, `update_state`/`aupdate_state`, `bulk_update_state`/`abulk_update_state`, `_store_or_fork_delta_writes`, `_astore_or_fork_delta_writes`.
- `pregel/_checkpoint.py`: `channels_from_checkpoint`, `achannels_from_checkpoint`, `TranscriptForks.put/aput`, `checkpoint_superseded`/`acheckpoint_superseded`.
- `pregel/_replay.py`: `ReplayState.get_checkpoint`/`aget_checkpoint` (calls `checkpointer.list`/`get_tuple`).
- `pregel/_draw.py`: `channels_from_checkpoint` is called without a saver, so it is fine, but any change that makes the key mandatory would break graph drawing.
- `types.py::Checkpointer` alias and `ensure_valid_checkpointer` stay unchanged.

### The architectural trap (why this is harder than a signature change)
- `PostgresSaver.SELECT_SQL` joins `jsonb_each_text(checkpoint -> 'channel_versions')` to `checkpoint_blobs` by version, and stage-1 delta SQL reads `checkpoint -> 'channel_versions' ->> %s` plus inline `channel_values`. `PRUNE_HEADS_SQL` and `PRUNE_REFERENCED_BLOBS_SQL` also read checkpoint JSON in SQL. **If those fields are tenant-encrypted, all of this server-side reconstruction and pruning stops working in SQL**: you must either decrypt whole checkpoints in Python (losing the paging/delta design) or leave structural fields (versions, parent ids, labels) unencrypted and encrypt only values/metadata.
- Sync `put`/`get_tuple` run in executor threads and cannot `await` a key fetch. If key acquisition is async, the sync saver surface (used by `SyncPregelLoop`, `SqliteSaver`, and every sync test) becomes unusable unless the key is pre-resolved into the config (e.g. a `CONFIG_KEY` carried by the run) or cached per run. The alternative is async-only APIs, which breaks the sync half of both saver packages.
- Background saves: `_put_checkpoint_after_previous` waits on `delta_write_futs` before `put`. Both the writes and the checkpoint must use the same tenant key, or a checkpoint becomes durable ahead of writes encrypted under another key.
- `copy_thread` and `delete_for_runs`/TTL sweeps need explicit tenant semantics: copy across tenants must re-encrypt or be refused; deletion doesn't decrypt but `keep_latest` does.

### Conformance suite (`libs/checkpoint-conformance`)
- Every `spec/test_*.py` (`test_put`, `test_put_writes`, `test_get_tuple`, `test_list`, `test_delete_thread`, `test_delete_for_runs`, `test_copy_thread`, `test_prune`, `test_delta_channel_history`, `test_transcript`), `spec/_delta_fixtures.py::build_delta_chain`, and `capabilities.py` (if a capability method signature changes) must pass a tenant/key provider. `tests/test_validate_memory.py` must be updated for the new fixture shape.

### Test suites (all checkpointer fixtures and direct calls)
- `libs/langgraph/tests/conftest_checkpointer.py` (every factory), `tests/memory_assert.py` (`MemorySaverAssertImmutable.put`, `MemorySaverNeedsPendingSendsMigration.get_tuple`), `test_checkpoint_migration.py`, `test_pregel.py`/`test_pregel_async.py` (direct `saver.put`/`put_writes`, `Faulty*Checkpointer` subclasses), `test_prune_postgres.py`, and all delta/time-travel/subgraph/interrupt/strict-resume suites through the fixtures.
- `libs/checkpoint/tests/test_memory.py`, `test_encrypted.py`; `libs/checkpoint-postgres/tests/test_{async,sync,prune,conformance_delta,delta_pagination,delta_plain_value_seed}.py`; `libs/checkpoint-sqlite/tests/test_{sqlite,aiosqlite,conformance_delta,delta_channel_migration,delta_parent_walk,get_delta_channel_history,writes_task_path_migration}.py`.
- `libs/prebuilt/tests/conftest_checkpointer.py`, `tests/memory_assert.py`, and the React agent suites that consume those fixtures.

### Adjacent packages
- `libs/cli/langgraph_cli/schemas.py` (`CheckpointerConfig`, `SerdeConfig`, `EncryptionConfig`), `libs/cli/langgraph_cli/config.py` (`_build_runtime_env_vars`, `_update_checkpointer_path`), plus regenerated `schemas/schema.json`/`schema.v0.json` via `generate_schema.py` and the `check-schema` workflow.
- `libs/sdk-py/langgraph_sdk/auth/types.py::AuthContext`/`BaseAuthContext` and `runtime.py::ServerRuntime` if the tenant is derived from the authenticated user; `langgraph_sdk/encryption/types.py::EncryptionContext` already has `model`/`field`/`metadata`, which is where a tenant claim would naturally ride.
- `examples/delta-channel-dump/dump.py` reads Postgres directly; it already declares AES/custom encryption out of scope, and would need the tenant key derivation to keep that promise.
- `langgraph_api` (not in this repo) is the main production consumer; the change cannot ship without it.