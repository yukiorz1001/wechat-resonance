import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";
import type { BridgeEvent, StoredBridgeEvent } from "./types.js";

export type ReplyClaim =
  | { state: "send"; sentCount: number }
  | { state: "in_progress"; sentCount: number }
  | { state: "already_completed"; sentCount: number };

const REQUIRED_REPLY_REDELIVER_MS = 90_000;
// Completed rows kept for dedupe (same eventId arriving twice). Older ones are pruned.
const COMPLETED_KEEP = 500;

type PersistedQueue = {
  version: 1;
  rows: Array<[string, StoredBridgeEvent]>;
  deliveryAttempts: Array<[string, number]>;
};

/**
 * Event queue. If storePath is given, every change is written to that file
 * (write to .tmp, then rename) and loaded back on start.
 *
 * On restart, any row that was not fully answered goes back to "pending" so the
 * watchdog wakes Aru for it again. A reply that was half sent before the crash
 * is dropped and must be sent again; the outbound relay was in memory, so we
 * cannot know which bubbles reached WeChat.
 */
export class InMemoryEventQueue {
  private readonly rows = new Map<string, StoredBridgeEvent>();
  private readonly deliveredAtMs = new Map<string, number>();
  private readonly deliveryAttempts = new Map<string, number>();
  private readonly wakeReadAtMs = new Map<string, number>();

  constructor(
    private readonly storePath?: string,
    private readonly log: (message: string) => void = console.log,
  ) {
    this.load();
  }

  enqueue(event: BridgeEvent): boolean {
    if (this.rows.has(event.id)) return false;
    this.rows.set(event.id, { event, status: "pending" });
    this.save();
    return true;
  }

  getEvent(eventId: string): BridgeEvent | null {
    return this.rows.get(eventId)?.event ?? null;
  }

  getOutstandingRequiredReplyEvent(now = Date.now()): BridgeEvent | null {
    for (const [eventId, row] of this.rows) {
      if (this.normalizeCompletedRequiredReply(row)) continue;

      if (row.status === "delivered" && !row.reply) {
        const deliveredAt = this.deliveredAtMs.get(eventId);
        if (deliveredAt !== undefined && now - deliveredAt >= REQUIRED_REPLY_REDELIVER_MS) {
          row.status = "pending";
          this.deliveredAtMs.delete(eventId);
          this.save();
          continue;
        }
      }

      if (row.status === "reserved" || row.status === "delivered") return row.event;
    }
    return null;
  }

  peekNextConversation(): BridgeEvent | null {
    if (this.getOutstandingRequiredReplyEvent()) return null;
    for (const row of this.rows.values()) {
      if (row.status === "pending") return row.event;
    }
    return null;
  }

  reserveConversationById(eventId: string): {
    event: BridgeEvent | null;
    state: "reserved" | "outstanding" | "completed" | "blocked" | "missing";
    blockedBy?: string;
  } {
    const outstanding = this.getOutstandingRequiredReplyEvent();
    if (outstanding) {
      if (outstanding.id === eventId) return { event: outstanding, state: "outstanding" };
      return { event: null, state: "blocked", blockedBy: outstanding.id };
    }

    for (const [pendingId, row] of this.rows) {
      if (row.status !== "pending") continue;
      if (pendingId !== eventId) {
        return { event: null, state: "blocked", blockedBy: pendingId };
      }
      row.status = "reserved";
      this.deliveryAttempts.set(pendingId, (this.deliveryAttempts.get(pendingId) ?? 0) + 1);
      this.save();
      return { event: row.event, state: "reserved" };
    }

    const row = this.rows.get(eventId);
    if (!row) return { event: null, state: "missing" };
    if (row.reply?.completed) return { event: row.event, state: "completed" };
    return { event: null, state: "missing" };
  }

  markDelivered(eventId: string, now = Date.now()): void {
    const row = this.rows.get(eventId);
    if (!row) throw new Error(`Unknown event: ${eventId}`);
    if (row.status === "delivered") return;
    if (row.status !== "reserved") throw new Error(`Event is not reserved: ${eventId}`);
    row.status = "delivered";
    this.deliveredAtMs.set(eventId, now);
    this.wakeReadAtMs.set(eventId, now);
    this.save();
  }

  getDeliveryAttempt(eventId: string): number {
    return this.deliveryAttempts.get(eventId) ?? 0;
  }

  getWakeReadAtMs(eventId: string): number | undefined {
    return this.wakeReadAtMs.get(eventId);
  }

  hasReplyStarted(eventId: string): boolean {
    return Boolean(this.rows.get(eventId)?.reply);
  }

  claimReply(eventId: string, fingerprint: string): ReplyClaim {
    const row = this.rows.get(eventId);
    if (!row) throw new Error(`Unknown event: ${eventId}`);
    const reply = row.reply;

    if (!reply) {
      row.reply = {
        fingerprint,
        sentCount: 0,
        completed: false,
        inFlight: true,
      };
      this.save();
      return { state: "send", sentCount: 0 };
    }

    if (reply.completed) return { state: "already_completed", sentCount: reply.sentCount };
    if (reply.fingerprint !== fingerprint) {
      throw new Error(`Event already has a different reply: ${eventId}`);
    }
    if (reply.inFlight) return { state: "in_progress", sentCount: reply.sentCount };

    reply.inFlight = true;
    this.save();
    return { state: "send", sentCount: reply.sentCount };
  }

  markReplyMessageSent(eventId: string, fingerprint: string): number {
    const row = this.rows.get(eventId);
    if (!row?.reply || row.reply.fingerprint !== fingerprint) {
      throw new Error(`Reply is not claimed: ${eventId}`);
    }
    row.reply.sentCount += 1;
    this.save();
    return row.reply.sentCount;
  }

  markReplyCompleted(eventId: string, fingerprint: string): void {
    const row = this.rows.get(eventId);
    if (!row?.reply || row.reply.fingerprint !== fingerprint) {
      throw new Error(`Reply is not claimed: ${eventId}`);
    }
    row.reply.completed = true;
    row.reply.inFlight = false;
    row.reply.completedAt = new Date().toISOString();
    row.status = "delivered";
    this.deliveredAtMs.delete(eventId);
    this.pruneCompleted();
    this.save();
  }

  releaseReply(eventId: string, fingerprint: string): void {
    const row = this.rows.get(eventId);
    if (!row?.reply || row.reply.fingerprint !== fingerprint || row.reply.completed) return;
    row.reply.inFlight = false;
    this.save();
  }

  status() {
    let pending = 0;
    let reserved = 0;
    let delivered = 0;
    for (const row of this.rows.values()) {
      if (row.status === "pending") pending += 1;
      else if (row.status === "reserved") reserved += 1;
      else delivered += 1;
    }
    return { pending, reserved, delivered, total: this.rows.size, persisted: Boolean(this.storePath) };
  }

  private normalizeCompletedRequiredReply(row: StoredBridgeEvent): boolean {
    if (!row.reply?.completed) return false;
    row.status = "delivered";
    return true;
  }

  private pruneCompleted(): void {
    const completed: string[] = [];
    for (const [id, row] of this.rows) {
      if (row.reply?.completed) completed.push(id);
    }
    const excess = completed.length - COMPLETED_KEEP;
    for (let i = 0; i < excess; i += 1) {
      const id = completed[i]!;
      this.rows.delete(id);
      this.deliveryAttempts.delete(id);
      this.wakeReadAtMs.delete(id);
    }
  }

  private load(): void {
    if (!this.storePath) return;
    let raw: string;
    try {
      raw = readFileSync(this.storePath, "utf8");
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
        this.log(`Queue store unreadable, starting empty: ${(error as Error).name}`);
      }
      return;
    }

    try {
      const data = JSON.parse(raw) as PersistedQueue;
      let requeued = 0;
      for (const [id, row] of data.rows ?? []) {
        if (!row?.event?.id) continue;
        if (!row.reply?.completed) {
          if (row.status !== "pending" || row.reply) requeued += 1;
          row.status = "pending";
          delete row.reply;
        } else {
          row.status = "delivered";
        }
        this.rows.set(id, row);
      }
      for (const [id, count] of data.deliveryAttempts ?? []) {
        if (this.rows.has(id)) this.deliveryAttempts.set(id, count);
      }
      this.log(`Queue restored: ${this.rows.size} row(s), ${requeued} put back to pending`);
    } catch (error) {
      this.log(`Queue store corrupt, starting empty: ${(error as Error).name}`);
      this.rows.clear();
      this.deliveryAttempts.clear();
    }
  }

  private save(): void {
    if (!this.storePath) return;
    const data: PersistedQueue = {
      version: 1,
      rows: [...this.rows.entries()],
      deliveryAttempts: [...this.deliveryAttempts.entries()],
    };
    try {
      mkdirSync(dirname(this.storePath), { recursive: true });
      const temp = `${this.storePath}.tmp`;
      writeFileSync(temp, JSON.stringify(data), { encoding: "utf8", mode: 0o600 });
      renameSync(temp, this.storePath);
    } catch (error) {
      this.log(`Queue save failed: ${(error as Error).name}`);
    }
  }
}
