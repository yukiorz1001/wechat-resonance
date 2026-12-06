// Wake sender for Aru Host external triggers.
// Adapted from aru-host wake-send.mjs (Apache-2.0, https://github.com/Aevella/aru-host, commit 3fb47d9).
// Changes: TypeScript, bundle parsed once from WAKE_BUNDLE, returns a status instead of exiting.
import { createCipheriv, randomBytes, randomUUID } from "node:crypto";
import type { BridgeEvent } from "../types.js";

const BUNDLE_SCHEMA = "aru.wake-bridge.sender-bundle.v2";
const PAYLOAD_SCHEMA = "aru.wake-bridge.payload.v2";
const SEALED_SCHEMA = "aru.wake-bridge.sealed-event.v1";

export type WakeSenderBundle = {
  schema: typeof BUNDLE_SCHEMA;
  triggerId: string;
  submitURL: string;
  submitToken: string;
  encryptionKey: string;
};

export type WakeSendResult = { accepted: boolean; status: number; eventId: string };

function nonEmptyString(value: unknown): value is string {
  return typeof value === "string" && value.trim().length > 0;
}

export function parseWakeBundle(raw: string): { bundle: WakeSenderBundle; key: Buffer } {
  const text = raw.trim();
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    try {
      parsed = JSON.parse(Buffer.from(text, "base64").toString("utf8"));
    } catch {
      // Never echo the bundle: it carries the submit token and the key.
      throw new Error("WAKE_BUNDLE is neither JSON nor base64 JSON");
    }
  }

  if (!parsed || typeof parsed !== "object") throw new Error("WAKE_BUNDLE must be an object");
  const b = parsed as Record<string, unknown>;
  if (b.schema !== BUNDLE_SCHEMA) throw new Error(`WAKE_BUNDLE schema must be ${BUNDLE_SCHEMA}`);
  if (!nonEmptyString(b.triggerId)) throw new Error("WAKE_BUNDLE.triggerId is missing");
  if (!nonEmptyString(b.submitToken)) throw new Error("WAKE_BUNDLE.submitToken is missing");
  if (!nonEmptyString(b.submitURL)) throw new Error("WAKE_BUNDLE.submitURL is missing");
  const url = new URL(b.submitURL);
  if (url.protocol !== "https:" && url.protocol !== "http:") {
    throw new Error("WAKE_BUNDLE.submitURL must be http or https");
  }
  if (!nonEmptyString(b.encryptionKey)) throw new Error("WAKE_BUNDLE.encryptionKey is missing");
  const key = Buffer.from(b.encryptionKey, "base64");
  if (key.length !== 32) throw new Error("WAKE_BUNDLE.encryptionKey must be 32 bytes");

  return {
    bundle: {
      schema: BUNDLE_SCHEMA,
      triggerId: b.triggerId,
      submitURL: url.toString(),
      submitToken: b.submitToken,
      encryptionKey: b.encryptionKey,
    },
    key,
  };
}

function seal(key: Buffer, plaintext: string): string {
  const nonce = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", key, nonce);
  const ciphertext = Buffer.concat([cipher.update(plaintext, "utf8"), cipher.final()]);
  const tag = cipher.getAuthTag();
  return Buffer.concat([nonce, ciphertext, tag]).toString("base64");
}

export class WakeSender {
  constructor(
    private readonly bundle: WakeSenderBundle,
    private readonly key: Buffer,
    private readonly timeoutMs = 15_000,
  ) {}

  static fromEnv(raw: string | undefined): WakeSender | null {
    if (!raw?.trim()) return null;
    const { bundle, key } = parseWakeBundle(raw);
    return new WakeSender(bundle, key);
  }

  async send(content: string): Promise<WakeSendResult> {
    const trimmed = content.trim();
    if (!trimmed) throw new Error("wake content is empty");

    // Each wake is a new Host event; watchdog re-wakes also get a fresh id.
    const eventId = randomUUID();
    const payload = {
      schema: PAYLOAD_SCHEMA,
      eventId,
      triggerId: this.bundle.triggerId,
      content: trimmed,
    };
    const sealedPayload = seal(this.key, JSON.stringify(payload));

    const response = await fetch(this.bundle.submitURL, {
      method: "POST",
      headers: {
        authorization: `Bearer ${this.bundle.submitToken}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({ schema: SEALED_SCHEMA, eventId, sealedPayload }),
      redirect: "error",
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    await response.text().catch(() => "");
    return { accepted: response.ok, status: response.status, eventId };
  }
}

// Which platform/account this Bridge instance serves. Set per instance in its .env:
//   BRIDGE_PLATFORM=QQ  BRIDGE_ACCOUNT=沉渊
// Defaults keep the WeChat instance exactly as before.
export const PLATFORM_LABEL = process.env.BRIDGE_PLATFORM?.trim() || "微信";
export const ACCOUNT_LABEL = process.env.BRIDGE_ACCOUNT?.trim() || "Claude^";

// The brief only says who/where and which event; the message text stays in the Bridge
// and is read through wechat_read on the /mcp/aru endpoint.
export function buildWakeBrief(event: BridgeEvent, attempt: number): string {
  const where = event.source === "wechat.dm" ? "私聊" : event.source;
  const lines = [
    `${PLATFORM_LABEL} ${ACCOUNT_LABEL} 收到一条${where}消息，在等我回。`,
    `bridgeEventId: ${event.id}`,
    `收到时间: ${event.createdAt}`,
    attempt > 0 ? `这是第 ${attempt + 1} 次叫我，前面几次没回上。` : "",
    `先用 wechat_read 读正文（带上这个 bridgeEventId），再用 wechat_reply 回到${PLATFORM_LABEL}里，只回一次。`,
  ];
  return lines.filter(Boolean).join("\n");
}

// Shape expected by BridgeWakeWatchdog.
export function asWakeResult(result: WakeSendResult) {
  return { subscriptions: 1, deliveries: [{ accepted: result.accepted }] };
}
