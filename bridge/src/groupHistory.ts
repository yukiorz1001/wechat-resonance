import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";

// QQ has no API to read group history. So the Bridge keeps what it saw itself:
// per group, the last few lines (@-messages, the bot's own replies, and, when the
// group lets the bot see all messages, the chatter that did not @ it), and hands
// them over with the next @.

export type GroupLine = { at: string; who: "them" | "me"; text: string };

const KEEP = 10;
const MAX_CHARS = 300;

type Persisted = { version: 1; groups: Array<[string, GroupLine[]]> };

function clock(iso: string): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return "?";
  return date.toLocaleTimeString("zh-CN", {
    timeZone: "Asia/Shanghai",
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
  });
}

export class GroupHistory {
  private readonly groups = new Map<string, GroupLine[]>();

  constructor(
    private readonly storePath?: string,
    private readonly log: (message: string) => void = console.log,
  ) {
    this.load();
  }

  add(conversationId: string, who: GroupLine["who"], text: string, at = new Date().toISOString()): void {
    const clean = text.replace(/\s+/g, " ").trim();
    if (!clean) return;
    const lines = this.groups.get(conversationId) ?? [];
    lines.push({ at, who, text: clean.length > MAX_CHARS ? `${clean.slice(0, MAX_CHARS)}…` : clean });
    while (lines.length > KEEP) lines.shift();
    this.groups.set(conversationId, lines);
    this.save();
  }

  format(conversationId: string): string {
    const lines = this.groups.get(conversationId);
    if (!lines || lines.length === 0) return "";
    return [
      `GROUP RECENT: the last ${lines.length} line(s) the bot saw in this group before this message, oldest first (Asia/Shanghai time).`,
      "Includes messages that did not @ the bot (kept for context only, never answered) as well as @-messages and the bot's own replies. Answer only the current @ message.",
      ...lines.map((line) => `[${clock(line.at)}] ${line.who === "me" ? "you (bot)" : "them"}: ${line.text}`),
    ].join("\n");
  }

  private load(): void {
    if (!this.storePath) return;
    let raw: string;
    try {
      raw = readFileSync(this.storePath, "utf8");
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
        this.log(`Group history unreadable, starting empty: ${(error as Error).name}`);
      }
      return;
    }
    try {
      const data = JSON.parse(raw) as Persisted;
      for (const [id, lines] of data.groups ?? []) {
        if (typeof id === "string" && Array.isArray(lines)) this.groups.set(id, lines.slice(-KEEP));
      }
    } catch (error) {
      this.log(`Group history corrupt, starting empty: ${(error as Error).name}`);
      this.groups.clear();
    }
  }

  private save(): void {
    if (!this.storePath) return;
    const data: Persisted = { version: 1, groups: [...this.groups.entries()] };
    try {
      mkdirSync(dirname(this.storePath), { recursive: true });
      const temp = `${this.storePath}.tmp`;
      writeFileSync(temp, JSON.stringify(data), { encoding: "utf8", mode: 0o600 });
      renameSync(temp, this.storePath);
    } catch (error) {
      this.log(`Group history save failed: ${(error as Error).name}`);
    }
  }
}
