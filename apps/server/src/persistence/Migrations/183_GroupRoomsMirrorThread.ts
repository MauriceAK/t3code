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

  if (!(yield* hasColumn("group_rooms", "mirror_thread_id"))) {
    yield* sql`ALTER TABLE group_rooms ADD COLUMN mirror_thread_id TEXT`;
  }
  if (!(yield* hasColumn("group_rooms", "mirror_last_seq"))) {
    yield* sql`ALTER TABLE group_rooms ADD COLUMN mirror_last_seq INTEGER NOT NULL DEFAULT 0`;
  }
});
