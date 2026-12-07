import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";

export type PushTarget = {
  conversationId: string;
  chat: "dm" | "group";
  // First line of the last inbound message (the adapter's header, e.g. who sent it).
  label: string;
  lastInboundAt: string;
};

const KEEP = 50;
const HOUR_MS = 3_600_000;

/**
 * Conversations that have messaged this account. Only these can be pushed to.
 * Kept in insertion order, most recent last, and written to storePath.
 */
export class PushTargets {
  private readonly targets = new Map<string, PushTarget>();
  private readonly sent = new Map<string, number[]>();

  constructor(
    private readonly storePath: string,
    private readonly maxPerHour = 6,
  ) {
    this.load();
  }

  noteInbound(conversationId: string, chat: "dm" | "group", text: string): void {
    const label = (text.split("\n", 1)[0] ?? "").trim().slice(0, 80);
    this.targets.delete(conversationId);
    this.targets.set(conversationId, {
      conversationId,
      chat,
      label,
      lastInboundAt: new Date().toISOString(),
    });
    while (this.targets.size > KEEP) {
      const oldest = this.targets.keys().next().value as string | undefined;
      if (!oldest) break;
      this.targets.delete(oldest);
    }
    this.save();
  }

  get(conversationId: string): PushTarget | undefined {
    return this.targets.get(conversationId);
  }

  // Newest first.
  list(): PushTarget[] {
    return [...this.targets.values()].reverse();
  }

  allowSend(conversationId: string, now = Date.now()): boolean {
    const hits = (this.sent.get(conversationId) ?? []).filter((t) => now - t < HOUR_MS);
    this.sent.set(conversationId, hits);
    return hits.length < this.maxPerHour;
  }

  recordSend(conversationId: string, now = Date.now()): void {
    const hits = this.sent.get(conversationId) ?? [];
    hits.push(now);
    this.sent.set(conversationId, hits);
  }

  private load(): void {
    let raw: string;
    try {
      raw = readFileSync(this.storePath, "utf8");
    } catch {
      return;
    }
    try {
      const data = JSON.parse(raw) as { targets?: PushTarget[] };
      for (const target of data.targets ?? []) {
        if (target && typeof target.conversationId === "string" && target.conversationId) {
          this.targets.set(target.conversationId, target);
        }
      }
    } catch {
      console.log("Push targets store corrupt, starting empty");
    }
  }

  private save(): void {
    try {
      mkdirSync(dirname(this.storePath), { recursive: true });
      const temp = `${this.storePath}.tmp`;
      writeFileSync(temp, JSON.stringify({ version: 1, targets: [...this.targets.values()] }), {
        encoding: "utf8",
        mode: 0o600,
      });
      renameSync(temp, this.storePath);
    } catch (error) {
      console.log(`Push targets save failed: ${(error as Error).name}`);
    }
  }
}
