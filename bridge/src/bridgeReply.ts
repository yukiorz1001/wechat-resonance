import { createHash } from "node:crypto";
import { PLATFORM_LABEL } from "./events/wakeSend.js";
import type { InMemoryEventQueue } from "./queue.js";
import { normalizeReplyBubbles } from "./replyBubbles.js";
import type { BridgeEvent } from "./types.js";
import type { WechatRelayStore } from "./wechat/relayStore.js";

function platformEn(): string {
  return PLATFORM_LABEL === "微信" ? "WeChat" : PLATFORM_LABEL;
}

// After this many failed background sends the reply is dropped, so it stops
// blocking the messages queued behind it.
const MAX_BACKGROUND_FAILURES = 5;

// Errors that will never succeed on retry.
// 40034105: QQ refused because the passive reply window closed ("主动消息失败，无权限").
// conversation_not_whitelisted: the adapter will refuse this conversation every time.
const PERMANENT_ERROR_PATTERNS = [
  /Unknown WeChat conversation/i,
  /40034105/,
  /conversation_not_whitelisted/,
];

function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function isPermanentError(message: string): boolean {
  return PERMANENT_ERROR_PATTERNS.some((pattern) => pattern.test(message));
}

// Events queued before conversationId was stored still carry it in modelContext.
function conversationFromContext(modelContext: string): string | undefined {
  return /^wechatConversationId=(\S+)$/m.exec(modelContext)?.[1];
}

// Passed to onCompleted when the whole reply actually went out; undefined when it was dropped.
export type CompletedReply = { event: BridgeEvent; messages: string[] };

export type BridgeReplyResult = {
  ok: true;
  eventId: string;
  route: "wechat.dm";
  sentCount: number;
  completed: boolean;
  deduplicated: boolean;
  text: string;
};

export async function deliverBridgeReply(
  queue: InMemoryEventQueue,
  wechatRelay: WechatRelayStore,
  input: { eventId: string; messages: string[] },
  onCompleted?: (reply?: CompletedReply) => void | Promise<void>,
): Promise<BridgeReplyResult> {
  const platform = platformEn();
  const outstanding = queue.getOutstandingRequiredReplyEvent();
  const requested = queue.getEvent(input.eventId);
  const event = outstanding ?? requested;
  if (!event) throw new Error(`Unknown Bridge event: ${input.eventId}`);

  const resolvedEventId = event.id;
  if (input.eventId !== resolvedEventId) {
    throw new Error(`Another required reply is still pending: ${resolvedEventId}`);
  }

  // The relay keeps conversations in memory only; restore it from the event.
  const conversationId = event.conversationId ?? conversationFromContext(event.modelContext);
  if (conversationId) wechatRelay.registerInbound(resolvedEventId, conversationId);

  const normalized = normalizeReplyBubbles(input.messages);
  if (normalized.length === 0) throw new Error("Reply must contain at least one non-empty message.");

  const fingerprint = createHash("sha256")
    .update(JSON.stringify({
      eventId: resolvedEventId,
      route: event.replyRoute,
      messages: normalized,
    }))
    .digest("hex");
  const claim = queue.claimReply(resolvedEventId, fingerprint);

  if (claim.state === "already_completed" || claim.state === "in_progress") {
    return {
      ok: true,
      eventId: resolvedEventId,
      route: "wechat.dm",
      sentCount: claim.sentCount,
      completed: claim.state === "already_completed",
      deduplicated: true,
      text: claim.state === "already_completed"
        ? "Reply was already delivered; duplicate send suppressed."
        : "The same reply is already being delivered; duplicate send suppressed.",
    };
  }

  let sentCount = claim.sentCount;
  try {
    for (let index = sentCount; index < normalized.length; index += 1) {
      const delivery = await wechatRelay.requestDelivery(
        resolvedEventId,
        index,
        normalized[index]!,
        12_000,
      );
      if (!delivery.ok) {
        throw new Error(delivery.error || `${platform} delivery failed: ${resolvedEventId}#${index}`);
      }
      sentCount = queue.markReplyMessageSent(resolvedEventId, fingerprint);
    }

    queue.markReplyCompleted(resolvedEventId, fingerprint);
    wechatRelay.forgetEvent(resolvedEventId);
    await onCompleted?.({ event, messages: normalized });

    return {
      ok: true,
      eventId: resolvedEventId,
      route: "wechat.dm",
      sentCount,
      completed: true,
      deduplicated: false,
      text: `Delivered ${sentCount} chat bubble(s) through ${platform}.`,
    };
  } catch (error) {
    const firstError = errorText(error);
    console.warn(
      `${platform} reply deferred: eventId=${resolvedEventId} sent=${sentCount}/${normalized.length}`,
      firstError,
    );

    // Close the event either way so the next queued message gets its turn.
    const finish = async (abandoned: boolean, reason?: string): Promise<void> => {
      queue.markReplyCompleted(resolvedEventId, fingerprint);
      wechatRelay.forgetEvent(resolvedEventId);
      await onCompleted?.(abandoned ? undefined : { event, messages: normalized });
      if (abandoned) {
        console.warn(
          `${platform} reply abandoned: eventId=${resolvedEventId} sent=${sentCount}/${normalized.length} reason=${reason}`,
        );
      } else {
        console.log(
          `${platform} reply delivered in background: eventId=${resolvedEventId} messages=${normalized.length}`,
        );
      }
    };

    if (isPermanentError(firstError)) {
      await finish(true, firstError);
      return {
        ok: true,
        eventId: resolvedEventId,
        route: "wechat.dm",
        sentCount,
        completed: false,
        deduplicated: false,
        text: `${platform} reply could not be delivered and was dropped so later messages are not blocked: ${firstError}`,
      };
    }

    void (async () => {
      let nextIndex = sentCount;
      let failures = 0;
      while (nextIndex < normalized.length) {
        try {
          const delivery = await wechatRelay.requestDelivery(
            resolvedEventId,
            nextIndex,
            normalized[nextIndex]!,
            45_000,
          );
          if (!delivery.ok) {
            throw new Error(delivery.error || `${platform} delivery failed: ${resolvedEventId}#${nextIndex}`);
          }
          sentCount = queue.markReplyMessageSent(resolvedEventId, fingerprint);
          nextIndex = sentCount;
        } catch (backgroundError) {
          failures += 1;
          const message = errorText(backgroundError);
          if (isPermanentError(message) || failures >= MAX_BACKGROUND_FAILURES) {
            await finish(true, message);
            return;
          }
          console.warn(
            `${platform} background retry: eventId=${resolvedEventId} index=${nextIndex} failure=${failures}/${MAX_BACKGROUND_FAILURES}`,
            message,
          );
          await new Promise<void>((resolve) => setTimeout(resolve, 3_000));
        }
      }

      await finish(false);
    })();

    return {
      ok: true,
      eventId: resolvedEventId,
      route: "wechat.dm",
      sentCount,
      completed: false,
      deduplicated: false,
      text: `${platform} reply accepted; ${sentCount}/${normalized.length} bubble(s) confirmed and the remainder will keep retrying in the background.`,
    };
  }
}
