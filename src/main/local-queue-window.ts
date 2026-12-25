import type { AgentEvent, QueueDelivery, QueueSnapshot } from "@openbot/contracts/ipc";

const LOCAL_QUEUE_COMPLETED_LIMIT = 100;

export function localQueueWindow(snapshot: QueueSnapshot): QueueSnapshot {
  const completed = snapshot.deliveries.filter(({ status }) => status === "completed");
  if (completed.length <= LOCAL_QUEUE_COMPLETED_LIMIT) return snapshot;
  const kept = new Set(completed.reverse().sort(newestFirst).slice(0, LOCAL_QUEUE_COMPLETED_LIMIT));
  return {
    ...snapshot,
    deliveries: snapshot.deliveries.filter((delivery) => delivery.status !== "completed" || kept.has(delivery)),
  };
}

export function withLocalQueueWindow(event: AgentEvent): AgentEvent {
  if (event.type !== "queue-changed") return event;
  const snapshot = localQueueWindow(event.snapshot);
  return snapshot === event.snapshot ? event : { ...event, snapshot };
}

function newestFirst(left: QueueDelivery, right: QueueDelivery): number {
  if (left.createdAt === right.createdAt) return 0;
  return left.createdAt < right.createdAt ? 1 : -1;
}
