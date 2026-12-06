export type BridgeEvent = {
  id: string;
  correlationId: string;
  kind: "message";
  source: "wechat.dm";
  stream: "conversation";
  replyRoute: "wechat.dm";
  replyPolicy: "required";
  createdAt: string;
  visibleText: string;
  modelContext: string;
  // "group" when the conversation id starts with group_ (QQ group @). Missing = private chat.
  chat?: "dm" | "group";
};

export type EventStatus = "pending" | "reserved" | "delivered";

export type ReplyDeliveryState = {
  fingerprint: string;
  sentCount: number;
  completed: boolean;
  inFlight: boolean;
  completedAt?: string;
};

export type StoredBridgeEvent = {
  event: BridgeEvent;
  status: EventStatus;
  reply?: ReplyDeliveryState;
};
