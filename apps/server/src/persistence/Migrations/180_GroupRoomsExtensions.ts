import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

interface TableInfoRow {
  readonly name: string;
}

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  const hasColumn = (table: string, column: string) =>
    sql<TableInfoRow>`SELECT name FROM pragma_table_info(${table})`.pipe(
      Effect.map((rows) => rows.some((row) => row.name === column)),
    );

  if (!(yield* hasColumn("group_rooms", "policy_version"))) {
    yield* sql`ALTER TABLE group_rooms ADD COLUMN policy_version INTEGER NOT NULL DEFAULT 0`;
  }

  if (!(yield* hasColumn("group_room_messages", "client_message_id"))) {
    yield* sql`ALTER TABLE group_room_messages ADD COLUMN client_message_id TEXT`;
  }

  if (!(yield* hasColumn("group_room_messages", "is_truncated"))) {
    yield* sql`ALTER TABLE group_room_messages ADD COLUMN is_truncated INTEGER NOT NULL DEFAULT 0`;
  }

  yield* sql`
    CREATE UNIQUE INDEX IF NOT EXISTS idx_group_room_messages_client_id
      ON group_room_messages (room_id, sender_id, client_message_id)
      WHERE client_message_id IS NOT NULL
  `;

  if (!(yield* hasColumn("group_room_local_dispatches", "project_id"))) {
    yield* sql`ALTER TABLE group_room_local_dispatches ADD COLUMN project_id TEXT`;
  }

  if (!(yield* hasColumn("group_room_local_dispatches", "fallback_thread_id"))) {
    yield* sql`ALTER TABLE group_room_local_dispatches ADD COLUMN fallback_thread_id TEXT`;
  }

  if (!(yield* hasColumn("group_room_local_dispatches", "prompt_hash"))) {
    yield* sql`ALTER TABLE group_room_local_dispatches ADD COLUMN prompt_hash TEXT`;
  }

  yield* sql`
    CREATE TABLE IF NOT EXISTS group_room_pending_joins (
      room_id TEXT NOT NULL,
      host_url TEXT NOT NULL,
      member_token TEXT NOT NULL,
      created_at TEXT NOT NULL,
      PRIMARY KEY (room_id, host_url)
    )
  `;

  yield* sql`
    CREATE TABLE IF NOT EXISTS group_room_pending_leaves (
      room_id TEXT NOT NULL,
      member_token TEXT NOT NULL,
      host_url TEXT NOT NULL,
      created_at TEXT NOT NULL,
      PRIMARY KEY (room_id, member_token)
    )
  `;
});
