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

  if (!(yield* hasColumn("group_room_members", "online"))) {
    yield* sql`ALTER TABLE group_room_members ADD COLUMN online INTEGER NOT NULL DEFAULT 1`;
  }

  // Backfill previously clipped joined-room messages so reconnect repair can fetch full copies.
  yield* sql`
    UPDATE group_room_messages
    SET is_truncated = 1
    WHERE text LIKE '%[Truncated to fit peer message limit]'
      AND room_id IN (SELECT id FROM group_rooms WHERE role = 'joined')
  `;
});
