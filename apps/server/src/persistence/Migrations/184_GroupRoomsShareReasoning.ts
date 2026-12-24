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

  if (!(yield* hasColumn("group_rooms", "share_reasoning"))) {
    yield* sql`ALTER TABLE group_rooms ADD COLUMN share_reasoning INTEGER NOT NULL DEFAULT 0`;
  }
  if (!(yield* hasColumn("group_room_messages", "attachments_json"))) {
    yield* sql`ALTER TABLE group_room_messages ADD COLUMN attachments_json TEXT NOT NULL DEFAULT '[]'`;
  }
  if (!(yield* hasColumn("group_room_peer_outbox", "attachments_json"))) {
    yield* sql`ALTER TABLE group_room_peer_outbox ADD COLUMN attachments_json TEXT NOT NULL DEFAULT '[]'`;
  }
});
