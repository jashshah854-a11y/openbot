import type { DatabaseSync } from "node:sqlite";
import { type ConversationMessage, NO_ANSWER_NOTICE_ITEM_TYPE } from "@openbot/contracts/ipc";
import { databaseRow, optionalStringColumn, requiredNumberColumn, requiredStringColumn } from "./database-rows";
import { cachedStatement } from "./statement-cache";

const ROLE_RANK_SQL = `CASE
      WHEN author = 'user' THEN 0
      WHEN author = 'assistant' THEN CASE WHEN item_type IN ('commentary', 'plan') THEN 1 ELSE 3 END
      WHEN json_extract(message_json, '$.exchange.direction') = 'incoming' THEN 0
      WHEN author = 'system' AND item_type = '${NO_ANSWER_NOTICE_ITEM_TYPE}' THEN 4
      ELSE 2
    END`;

const STEERED_SQL = "json_extract(message_json, '$.steered') IS 1";

const QUESTION_SQL = "item_type IS 'question_prompt'";
const SENT_SQL = "json_extract(message_json, '$.exchange.direction') IS 'outgoing'";

type OrderScope = "thread" | "turn_id" | "message_id";

function refreshOrderSql(scope: OrderScope): string {
  const selection = scope === "thread" ? "thread_id = $thread" : `thread_id = $thread AND ${scope} = $key`;
  return `WITH ranked AS (
  SELECT message_id, created_at, ordinal, NULLIF(turn_id, '') AS turn, ${ROLE_RANK_SQL} AS role_rank,
    ${STEERED_SQL} AS steered, item_type = 'question_prompt' AS question,
    json_extract(message_json, '$.exchange.direction') IS 'outgoing' AS outgoing
  FROM projection_thread_messages WHERE ${selection}
), steers AS (
  SELECT *, role_rank = 0 AND created_at > CASE WHEN steered THEN MIN(created_at) OVER (PARTITION BY turn)
    ELSE asked_at END AS late_steer
  FROM (
    SELECT *, MIN(CASE WHEN question THEN created_at END) OVER (PARTITION BY turn) AS asked_at FROM ranked
  )
), keyed AS (
  SELECT message_id,
    CASE WHEN turn IS NULL THEN created_at ELSE MIN(created_at) OVER turn_by_time END AS group_start,
    CASE WHEN turn IS NULL THEN ordinal ELSE FIRST_VALUE(ordinal) OVER turn_by_time END AS group_first,
    CASE WHEN turn IS NULL THEN 'message:' || message_id ELSE 'turn:' || turn END AS group_id,
    CASE WHEN turn IS NULL THEN 0
      WHEN SUM(role_rank = 0) OVER turn_by_time >= 2 OR SUM(late_steer) OVER turn_by_time >= 1 THEN 4
      WHEN role_rank = 2 AND outgoing AND created_at >= asked_at THEN 3
      ELSE role_rank END AS turn_rank
  FROM steers
  WINDOW turn_by_time AS (PARTITION BY turn ORDER BY created_at, ordinal)
)
UPDATE projection_thread_messages AS message
SET group_start = keyed.group_start, group_first = keyed.group_first,
  group_id = keyed.group_id, turn_rank = keyed.turn_rank
FROM keyed
WHERE (message.thread_id, message.message_id) = ($thread, keyed.message_id)
  AND (message.group_start, message.group_first, message.group_id, message.turn_rank)
    IS NOT (keyed.group_start, keyed.group_first, keyed.group_id, keyed.turn_rank)`;
}

// A new message that is later than every other message of its turn changes no key of those messages, and
// its own keys follow from theirs. That holds only while the message cannot be a steer, a question or a
// sent message, whose keys need the whole turn. Rank 4 stays on from the message that starts it, but a
// no-answer notice has rank 4 as its own rank. No row changes when a condition fails, and the caller then
// refreshes the turn. Each lookup is an index seek, so the cost does not grow with the turn.
const TURN_KEYS_SQL = `thread_id = $thread AND group_start = turn.group_start
      AND group_first = turn.group_first AND group_id = turn.group_id`;
const APPEND_ORDER_SQL = `WITH appended AS (
  SELECT turn_id, created_at, ordinal, ${ROLE_RANK_SQL} AS role_rank
  FROM projection_thread_messages
  WHERE thread_id = $thread AND message_id = $key AND NOT (${QUESTION_SQL}) AND NOT (${SENT_SQL})
), turn AS (
  SELECT group_start, group_first, group_id FROM projection_thread_messages INDEXED BY thread_messages_turn
  WHERE thread_id = $thread AND turn_id = (SELECT turn_id FROM appended) AND message_id <> $key LIMIT 1
), keyed AS (
  SELECT turn.*, appended.role_rank, (
    SELECT item_type IS '${NO_ANSWER_NOTICE_ITEM_TYPE}' FROM projection_thread_messages
    WHERE ${TURN_KEYS_SQL} AND turn_rank = 4 ORDER BY created_at, ordinal LIMIT 1
  ) AS notice_first
  FROM appended, turn
  WHERE appended.role_rank <> 0 AND NOT EXISTS (
    SELECT 1 FROM projection_thread_messages INDEXED BY thread_messages_shown_order
    WHERE ${TURN_KEYS_SQL} AND turn_rank IN (0, 1, 2, 3, 4) AND created_at >= appended.created_at
      AND (created_at, ordinal) >= (appended.created_at, appended.ordinal)
  ) AND NOT EXISTS (
    SELECT 1 FROM projection_thread_messages
    WHERE thread_id = $thread AND group_start IS NULL AND message_id <> $key
  )
)
UPDATE projection_thread_messages AS message
SET group_start = keyed.group_start, group_first = keyed.group_first, group_id = keyed.group_id,
  turn_rank = CASE WHEN keyed.notice_first = 0 THEN 4 ELSE keyed.role_rank END
FROM keyed
WHERE message.thread_id = $thread AND message.message_id = $key AND keyed.notice_first IS NOT 1`;

export function refreshThreadOrder(db: DatabaseSync, threadId: string): void {
  cachedStatement(db, refreshOrderSql("thread")).run({ thread: threadId });
}

export interface MessageOrderInputs {
  turn: string | null;
  inputs: string;
  keyed: boolean;
}

export function readOrderInputs(
  db: DatabaseSync,
  threadId: string,
  messageIds: readonly string[],
): Map<string, MessageOrderInputs> {
  const read = cachedStatement(
    db,
    `SELECT NULLIF(turn_id, '') AS turn,
       json_array(created_at, ordinal, ${ROLE_RANK_SQL}, ${STEERED_SQL}, ${QUESTION_SQL}, ${SENT_SQL}) AS inputs,
       group_id IS NOT NULL AS keyed
     FROM projection_thread_messages WHERE thread_id = ? AND message_id = ?`,
  );
  const result = new Map<string, MessageOrderInputs>();
  for (const messageId of new Set(messageIds)) {
    const row = databaseRow(read.get(threadId, messageId));
    if (!row) continue;
    result.set(messageId, {
      turn: optionalStringColumn(row, "turn"),
      inputs: requiredStringColumn(row, "inputs"),
      keyed: requiredNumberColumn(row, "keyed") === 1,
    });
  }
  return result;
}

export function refreshChangedOrder(
  db: DatabaseSync,
  threadId: string,
  before: ReadonlyMap<string, MessageOrderInputs>,
  messageIds: readonly string[],
): void {
  const after = readOrderInputs(db, threadId, messageIds);
  // The one message that is new in a turn, or null when the turn has another change.
  const turns = new Map<string, string | null>();
  const singles = new Set<string>();
  for (const messageId of new Set(messageIds)) {
    const previous = before.get(messageId);
    const current = after.get(messageId);
    if (previous && current?.keyed && previous.inputs === current.inputs && previous.turn === current.turn) continue;
    if (previous?.turn) turns.set(previous.turn, null);
    if (current?.turn) turns.set(current.turn, previous || turns.has(current.turn) ? null : messageId);
    else if (current) singles.add(messageId);
  }
  const refresh = (scope: Exclude<OrderScope, "thread">, key: string) =>
    cachedStatement(db, refreshOrderSql(scope)).run({ thread: threadId, key });
  for (const [turn, appended] of turns) {
    if (appended && cachedStatement(db, APPEND_ORDER_SQL).run({ thread: threadId, key: appended }).changes) continue;
    refresh("turn_id", turn);
  }
  for (const messageId of singles) refresh("message_id", messageId);
}

const NEWEST_STORED_TIME_SQL = `SELECT MAX(created_at) AS created_at FROM projection_thread_messages
  WHERE thread_id = $thread AND group_start >= (
    SELECT group_start FROM projection_thread_messages
    WHERE thread_id = $thread AND group_start IS NOT NULL ORDER BY group_start DESC LIMIT 1
  )`;

export function keepNewMessagesAfterStored(
  db: DatabaseSync,
  threadId: string,
  messages: readonly ConversationMessage[],
): void {
  const newest = databaseRow(cachedStatement(db, NEWEST_STORED_TIME_SQL).get({ thread: threadId }));
  let floor = Date.parse((newest && optionalStringColumn(newest, "created_at")) ?? "");
  if (!(floor > Date.now())) return;
  const storedTime = cachedStatement(
    db,
    "SELECT created_at FROM projection_thread_messages WHERE thread_id = ? AND message_id = ?",
  );
  const unstored: Array<{ message: ConversationMessage; createdAt: number }> = [];
  for (const message of messages) {
    const stored = databaseRow(storedTime.get(threadId, message.id));
    if (stored) {
      const storedAt = requiredStringColumn(stored, "created_at");
      if (Date.parse(storedAt) > Date.parse(message.createdAt)) message.createdAt = storedAt;
      continue;
    }
    const createdAt = Date.parse(message.createdAt);
    if (Number.isFinite(createdAt)) unstored.push({ message, createdAt });
  }
  unstored.sort((left, right) => left.createdAt - right.createdAt);
  for (const { message, createdAt } of unstored) {
    if (createdAt > floor) {
      floor = createdAt;
      continue;
    }
    floor += 1;
    message.createdAt = new Date(floor).toISOString();
  }
}
