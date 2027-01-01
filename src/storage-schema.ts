import type { DatabaseSync } from "node:sqlite";

const schema = `
  PRAGMA locking_mode=EXCLUSIVE;
  PRAGMA journal_mode=WAL;
  PRAGMA synchronous=FULL;
  PRAGMA foreign_keys=ON;
  CREATE TABLE IF NOT EXISTS topics (
    id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL, next INTEGER NOT NULL DEFAULT 0,
    next_offset INTEGER NOT NULL DEFAULT 0
  );
  CREATE TABLE IF NOT EXISTS partitions (name TEXT PRIMARY KEY, count INTEGER NOT NULL);
  CREATE TABLE IF NOT EXISTS schemas (name TEXT PRIMARY KEY, data BLOB NOT NULL);
  CREATE TABLE IF NOT EXISTS entries (
    topic INTEGER NOT NULL, entry INTEGER NOT NULL, body BLOB NOT NULL,
    slot INTEGER NOT NULL, count INTEGER NOT NULL, published INTEGER NOT NULL, due INTEGER NOT NULL,
    producer TEXT NOT NULL, sequence TEXT NOT NULL, highest TEXT NOT NULL,
    first_offset INTEGER NOT NULL, PRIMARY KEY (topic, entry)
  ) WITHOUT ROWID;
  CREATE INDEX IF NOT EXISTS producer_entries ON entries(topic, producer, sequence);
  CREATE TABLE IF NOT EXISTS producers (
    topic INTEGER NOT NULL, name TEXT NOT NULL, highest TEXT NOT NULL, PRIMARY KEY(topic, name)
  ) WITHOUT ROWID;
  CREATE TABLE IF NOT EXISTS subscriptions (
    id INTEGER PRIMARY KEY, topic INTEGER NOT NULL, name TEXT NOT NULL,
    durable INTEGER NOT NULL, UNIQUE (topic, name)
  );
  CREATE TABLE IF NOT EXISTS pending (
    sub INTEGER NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
    entry INTEGER NOT NULL, due INTEGER NOT NULL, leased INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0, mask TEXT, PRIMARY KEY (sub, entry)
  ) WITHOUT ROWID;
  CREATE INDEX IF NOT EXISTS ready ON pending(sub, leased, entry, due);
  CREATE INDEX IF NOT EXISTS delayed ON pending(sub, due) WHERE leased=0 AND due>0;
  DELETE FROM subscriptions WHERE durable=0;
  UPDATE pending SET leased=0 WHERE leased=1;
`;

export function initialize(db: DatabaseSync) {
  db.exec(schema);
  upgradeOffsets(db);
  db.exec(
    "CREATE UNIQUE INDEX IF NOT EXISTS logical_offsets ON entries(topic, first_offset)",
  );
}

function upgradeOffsets(db: DatabaseSync) {
  if (
    db
      .prepare(
        "SELECT 1 FROM pragma_table_info('topics') WHERE name='next_offset'",
      )
      .get()
  ) {
    return;
  }
  // Old logs retained entry IDs but only kept batch sizes for the surviving suffix.
  db.exec(`
    BEGIN IMMEDIATE;
    ALTER TABLE topics ADD COLUMN next_offset INTEGER NOT NULL DEFAULT 0;
    ALTER TABLE entries ADD COLUMN first_offset INTEGER NOT NULL DEFAULT 0;
    WITH positions AS (
      SELECT topic, entry, entry + sum(count - 1) OVER (
        PARTITION BY topic ORDER BY entry
      ) - (count - 1) AS position FROM entries
    )
    UPDATE entries SET first_offset=positions.position FROM positions
    WHERE entries.topic=positions.topic AND entries.entry=positions.entry;
    UPDATE topics SET next_offset=next + COALESCE((
      SELECT sum(count - 1) FROM entries WHERE topic=topics.id
    ), 0);
    COMMIT;
  `);
}
