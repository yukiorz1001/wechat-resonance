import { randomUUID } from "node:crypto";
import type { PushTargets } from "./pushTargets.js";
import { normalizeReplyBubbles } from "./replyBubbles.js";
import type { WechatRelayStore } from "./wechat/relayStore.js";

export type PushResult = {
  ok: boolean;
  conversationId: string;
  sentCount: number;
  total: number;
  error?: string;
  text: string;
};

const BUBBLE_TIMEOUT_MS = 20_000;

function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/**
 * Send bubbles to a conversation that is not waiting on any event.
 * Each push gets its own push:<uuid> event id so it never collides with a
 * queued reply. No retry: the first failure stops the push.
 */
export async function deliverPush(
  relay: WechatRelayStore,
  targets: PushTargets,
  input: { conversationId: string; messages: string[] },
): Promise<PushResult> {
  const conversationId = input.conversationId;
  if (!targets.get(conversationId)) {
    throw new Error("Unknown conversation. Only conversations that have messaged this account can be pushed to; call wechat_targets for the ids.");
  }

  const normalized = normalizeReplyBubbles(input.messages);
  if (normalized.length === 0) throw new Error("Push must contain at least one non-empty message.");

  if (!targets.allowSend(conversationId)) {
    return {
      ok: false,
      conversationId,
      sentCount: 0,
      total: normalized.length,
      error: "rate_limited",
      text: "Push limit for this conversation reached (6 per hour). Nothing was sent.",
    };
  }

  const eventId = `push:${randomUUID()}`;
  relay.registerInbound(eventId, conversationId);
  let sentCount = 0;
  let error: string | undefined;
  try {
    for (let index = 0; index < normalized.length; index += 1) {
      const delivery = await relay.requestDelivery(eventId, index, normalized[index]!, BUBBLE_TIMEOUT_MS);
      if (!delivery.ok) {
        error = delivery.error || "delivery_failed";
        break;
      }
      sentCount += 1;
    }
  } catch (failure) {
    error = errorText(failure);
  } finally {
    relay.forgetEvent(eventId);
  }

  if (sentCount > 0) targets.recordSend(conversationId);
  if (error) {
    console.warn(`Push stopped: conversation=${conversationId.slice(-6)} sent=${sentCount}/${normalized.length}`, error);
  }

  return {
    ok: !error,
    conversationId,
    sentCount,
    total: normalized.length,
    error,
    text: error
      ? `Sent ${sentCount}/${normalized.length} bubble(s), then stopped: ${error}. Do not retry automatically.`
      : `Pushed ${sentCount} bubble(s).`,
  };
}
