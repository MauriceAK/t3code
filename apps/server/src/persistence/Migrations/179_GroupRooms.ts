import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE group_rooms (
      id TEXT PRIMARY KEY,
      title TEXT NOT NULL,
      role TEXT NOT NULL,
      host_url TEXT,
      member_token TEXT,
      local_member_id TEXT NOT NULL,
      local_agent_id TEXT NOT NULL,
      local_project_id TEXT,
      local_model_selection_json TEXT,
      local_runtime_mode TEXT NOT NULL DEFAULT 'approval-required',
      backing_thread_id TEXT,
      policy_json TEXT NOT NULL,
      policy_version INTEGER NOT NULL DEFAULT 0,
      active_chain_id TEXT,
      last_seq INTEGER NOT NULL DEFAULT 0,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    )
  `;
  yield* sql`
    CREATE TABLE group_room_invites (
      id TEXT PRIMARY KEY,
      room_id TEXT NOT NULL,
      secret_hash TEXT NOT NULL,
      expires_at TEXT NOT NULL,
      max_uses INTEGER NOT NULL,
      uses INTEGER NOT NULL DEFAULT 0,
      revoked_at TEXT,
      created_at TEXT NOT NULL
    )
  `;
  yield* sql`
    CREATE INDEX idx_group_room_invites_room
      ON group_room_invites (room_id)
  `;
  yield* sql`
    CREATE TABLE group_room_chains (
      room_id TEXT NOT NULL,
      id TEXT NOT NULL,
      consecutive_agent_turns INTEGER NOT NULL DEFAULT 0,
      paused_by_fuse INTEGER NOT NULL DEFAULT 0,
      paused_pending_targets_json TEXT NOT NULL DEFAULT '[]',
      pause_token TEXT,
      updated_at TEXT NOT NULL,
      PRIMARY KEY (room_id, id)
    )
  `;
  yield* sql`
    CREATE TABLE group_room_members (
      room_id TEXT NOT NULL,
      id TEXT NOT NULL,
      role TEXT NOT NULL,
      display_name TEXT NOT NULL,
      token_hash TEXT,
      joined_at TEXT NOT NULL,
      PRIMARY KEY (room_id, id)
    )
  `;
  yield* sql`
    CREATE TABLE group_room_agents (
      room_id TEXT NOT NULL,
      id TEXT NOT NULL,
      handle TEXT NOT NULL,
      display_name TEXT NOT NULL,
      owner_member_id TEXT NOT NULL,
      status TEXT NOT NULL DEFAULT 'idle',
      model_label TEXT,
      last_error TEXT,
      last_seen_seq INTEGER NOT NULL DEFAULT 0,
      PRIMARY KEY (room_id, id)
    )
  `;
  yield* sql`
    CREATE UNIQUE INDEX idx_group_room_agents_handle
      ON group_room_agents (room_id, handle)
  `;
  yield* sql`
    CREATE TABLE group_room_messages (
      room_id TEXT NOT NULL,
      seq INTEGER NOT NULL,
      id TEXT NOT NULL,
      sender_type TEXT NOT NULL,
      sender_id TEXT NOT NULL,
      sender_name TEXT NOT NULL,
      sender_handle TEXT,
      text TEXT NOT NULL,
      mentions_json TEXT NOT NULL DEFAULT '[]',
      chain_id TEXT,
      hop_count INTEGER NOT NULL DEFAULT 0,
      client_message_id TEXT,
      created_at TEXT NOT NULL,
      PRIMARY KEY (room_id, seq)
    )
  `;
  yield* sql`
    CREATE UNIQUE INDEX idx_group_room_messages_client_id
      ON group_room_messages (room_id, sender_id, client_message_id)
      WHERE client_message_id IS NOT NULL
  `;
  yield* sql`
    CREATE TABLE group_room_dispatches (
      room_id TEXT NOT NULL,
      id TEXT NOT NULL,
      chain_id TEXT NOT NULL,
      target_agent_id TEXT NOT NULL,
      trigger_message_id TEXT NOT NULL,
      hop_count INTEGER NOT NULL DEFAULT 0,
      prompt_text TEXT NOT NULL DEFAULT '',
      delivered_up_to_seq INTEGER NOT NULL DEFAULT 0,
      status TEXT NOT NULL,
      created_at TEXT NOT NULL,
      completed_at TEXT,
      PRIMARY KEY (room_id, id)
    )
  `;
  yield* sql`
    CREATE TABLE group_room_peer_outbox (
      room_id TEXT NOT NULL,
      dispatch_id TEXT NOT NULL,
      kind TEXT NOT NULL,
      payload_text TEXT NOT NULL,
      created_at TEXT NOT NULL,
      PRIMARY KEY (room_id, dispatch_id)
    )
  `;
  yield* sql`
    CREATE TABLE group_room_local_dispatches (
      room_id TEXT NOT NULL,
      dispatch_id TEXT NOT NULL,
      status TEXT NOT NULL,
      project_id TEXT,
      fallback_thread_id TEXT,
      thread_id TEXT,
      run_id TEXT,
      prompt_hash TEXT,
      updated_at TEXT NOT NULL,
      PRIMARY KEY (room_id, dispatch_id)
    )
  `;
  yield* sql`
    CREATE TABLE group_room_pending_joins (
      room_id TEXT NOT NULL,
      host_url TEXT NOT NULL,
      member_token TEXT NOT NULL,
      created_at TEXT NOT NULL,
      PRIMARY KEY (room_id, host_url)
    )
  `;
  yield* sql`
    CREATE TABLE group_room_pending_leaves (
      room_id TEXT NOT NULL,
      member_token TEXT NOT NULL,
      host_url TEXT NOT NULL,
      created_at TEXT NOT NULL,
      PRIMARY KEY (room_id, member_token)
    )
  `;
});
