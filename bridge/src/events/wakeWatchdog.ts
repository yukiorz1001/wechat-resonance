import type { BridgeEvent } from "../types.js";
import type { InMemoryEventQueue } from "../queue.js";

type WakeResult = {
  subscriptions: number;
  deliveries: Array<{ accepted: boolean }>;
};

type WakeState = {
  bridgeEventId: string;
  attempts: number;
  nextAtMs: number;
  lastOutcome: string;
  gaveUp: boolean;
  queueTotalAtGiveUp: number;
};

export type WakeWatchdogOptions = {
  // Wakes per event before giving up. Each wake costs one model turn.
  maxAttempts?: number;
  onGiveUp?: (event: BridgeEvent, attempts: number, lastOutcome: string) => Promise<void> | void;
};

export class BridgeWakeWatchdog {
  private current: WakeState | null = null;
  private sending = false;

  constructor(
    private readonly queue: InMemoryEventQueue,
    private readonly emit: (event: BridgeEvent, attempt: number) => Promise<WakeResult>,
    private readonly log: (message: string) => void = console.log,
    private readonly options: WakeWatchdogOptions = {},
  ) {}

  async tick(now = Date.now()): Promise<void> {
    if (this.sending) return;

    const outstanding = this.queue.getOutstandingRequiredReplyEvent(now);
    const event = outstanding ?? this.queue.peekNextConversation();
    if (!event) {
      this.current = null;
      return;
    }

    if (!this.current || this.current.bridgeEventId !== event.id) {
      this.current = {
        bridgeEventId: event.id,
        attempts: 0,
        nextAtMs: 0,
        lastOutcome: "none",
        gaveUp: false,
        queueTotalAtGiveUp: 0,
      };
    }

    if (this.queue.hasReplyStarted(event.id)) return;

    // After giving up, stay quiet until a new message arrives, then try again.
    if (this.current.gaveUp) {
      const total = this.queue.status().total;
      if (total === this.current.queueTotalAtGiveUp) return;
      this.log(`MCP Event wake rearmed by new message: bridgeEventId=${event.id}`);
      this.current.gaveUp = false;
      this.current.attempts = 0;
      this.current.nextAtMs = 0;
    }

    if (now < this.current.nextAtMs) return;

    const readAt = this.queue.getWakeReadAtMs(event.id);
    if (readAt !== undefined && now - readAt < 120_000) {
      this.current.nextAtMs = Math.max(this.current.nextAtMs, readAt + 120_000);
      return;
    }

    const maxAttempts = this.options.maxAttempts ?? 4;
    if (this.current.attempts >= maxAttempts) {
      this.current.gaveUp = true;
      this.current.queueTotalAtGiveUp = this.queue.status().total;
      this.log(
        `MCP Event wake gave up: bridgeEventId=${event.id} attempts=${this.current.attempts} lastOutcome=${this.current.lastOutcome}`,
      );
      try {
        await this.options.onGiveUp?.(event, this.current.attempts, this.current.lastOutcome);
      } catch (error) {
        this.log(`MCP Event give-up hook failed: errorClass=${error instanceof Error ? error.name : "unknown"}`);
      }
      return;
    }

    const attempt = this.current.attempts++;
    const delayMs = attempt === 0 ? 40_000
      : attempt === 1 ? 60_000
      : attempt === 2 ? 120_000
      : 300_000;
    this.current.nextAtMs = now + delayMs;
    this.sending = true;

    try {
      const result = await this.emit(event, attempt);
      const accepted = result.deliveries.filter((delivery) => delivery.accepted).length;
      this.current.lastOutcome = accepted > 0 ? "host_accepted" : "host_rejected";
      this.log(
        `MCP Event wake attempt: bridgeEventId=${event.id} source=${event.source} attempt=${attempt} subscriptions=${result.subscriptions} accepted=${accepted} completed=false`,
      );
    } catch (error) {
      this.current.lastOutcome = `error:${error instanceof Error ? error.name : "unknown"}`;
      this.log(
        `MCP Event wake attempt failed: bridgeEventId=${event.id} source=${event.source} attempt=${attempt} errorClass=${error instanceof Error ? error.name : "unknown"}`,
      );
    } finally {
      this.sending = false;
    }
  }

  status() {
    return this.current
      ? {
          pending: true,
          attempts: this.current.attempts,
          nextAtMs: this.current.nextAtMs,
          gaveUp: this.current.gaveUp,
          lastOutcome: this.current.lastOutcome,
        }
      : { pending: false, attempts: 0, nextAtMs: null, gaveUp: false, lastOutcome: "none" };
  }
}
