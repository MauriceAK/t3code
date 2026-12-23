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

  if (!(yield* hasColumn("group_rooms", "state_version"))) {
    yield* sql`ALTER TABLE group_rooms ADD COLUMN state_version INTEGER NOT NULL DEFAULT 1`;
  }

  // Binary-safe byte-suffix backfill so legacy clipped joined-room messages containing
  // embedded NUL bytes (which SQLite LIKE ignores past the first NUL) are marked truncated.
  yield* sql`
    UPDATE group_room_messages
    SET is_truncated = 1
    WHERE is_truncated = 0
      AND room_id IN (SELECT id FROM group_rooms WHERE role = 'joined')
      AND SUBSTR(
        CAST(text AS BLOB),
        -LENGTH(CAST('[Truncated to fit peer message limit]' AS BLOB))
      ) = CAST('[Truncated to fit peer message limit]' AS BLOB)
  `;
});
