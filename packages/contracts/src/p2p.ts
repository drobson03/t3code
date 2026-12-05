// A direct WebRTC path to an environment. A client already connected by another route POSTs an
// offer; each data channel then carries one HTTP request or one WebSocket, which the host replays
// into its own loopback server. Every request still carries its own credentials.
import * as Schema from "effect/Schema";

export const P2P_OFFER_PATH = "/api/p2p/offer";
export const P2P_STUN_SERVERS = ["stun:stun.cloudflare.com:3478"] as const;
/** Fits every SCTP stack's default; larger messages are split into frames. */
export const P2P_FRAME_MAX_BYTES = 64 * 1024;

const MAX_SDP_LENGTH = 64 * 1024;

export const P2POfferInput = Schema.Struct({
  sdp: Schema.String.check(Schema.isMaxLength(MAX_SDP_LENGTH)),
});
export type P2POfferInput = typeof P2POfferInput.Type;

export const P2PAnswer = Schema.Struct({ sdp: Schema.String });
export type P2PAnswer = typeof P2PAnswer.Type;

const RequestHeaders = Schema.Record(Schema.String, Schema.String);
// A path, never an absolute URL: the host always replays into its own loopback origin.
const RequestPath = Schema.String.check(
  Schema.isPattern(/^\/(?![/\\])/),
  Schema.isMaxLength(16 * 1024),
);

/** The first message a client sends on a channel, as JSON text. */
export const P2PChannelOpen = Schema.Union([
  Schema.TaggedStruct("Http", {
    method: Schema.String.check(Schema.isMaxLength(16)),
    path: RequestPath,
    headers: RequestHeaders,
  }),
  Schema.TaggedStruct("Socket", {
    path: RequestPath,
    protocols: Schema.Array(Schema.String),
    headers: RequestHeaders,
  }),
]);
export type P2PChannelOpen = typeof P2PChannelOpen.Type;

/** The first message the host sends back on a channel, as JSON text. */
export const P2PChannelReply = Schema.Union([
  Schema.TaggedStruct("HttpResponse", {
    status: Schema.Number,
    headers: Schema.Record(Schema.String, Schema.Array(Schema.String)),
  }),
  Schema.TaggedStruct("SocketOpened", { protocol: Schema.String }),
  Schema.TaggedStruct("Refused", { status: Schema.Number, message: Schema.String }),
]);
export type P2PChannelReply = typeof P2PChannelReply.Type;

/**
 * After the opening JSON, every message is a binary frame led by one kind byte. A message larger
 * than a frame is sent as `Part` frames ending in a `Binary` or `Text` frame. HTTP bodies send
 * each chunk as one message and end with `Close`.
 */
export const P2PFrameKind = { Part: 0, Binary: 1, Text: 2, Close: 3 } as const;

export type P2PMessage =
  | { readonly _tag: "Binary"; readonly data: Uint8Array }
  | { readonly _tag: "Text"; readonly data: string }
  | { readonly _tag: "Close"; readonly code: number; readonly reason: string };

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

const frame = (kind: number, payload: Uint8Array): Uint8Array => {
  const bytes = new Uint8Array(payload.byteLength + 1);
  bytes[0] = kind;
  bytes.set(payload, 1);
  return bytes;
};

export const encodeP2PMessage = (message: P2PMessage): ReadonlyArray<Uint8Array> => {
  if (message._tag === "Close") {
    const reason = textEncoder.encode(message.reason).subarray(0, 123);
    const payload = new Uint8Array(reason.byteLength + 2);
    new DataView(payload.buffer).setUint16(0, message.code);
    payload.set(reason, 2);
    return [frame(P2PFrameKind.Close, payload)];
  }
  const data = message._tag === "Text" ? textEncoder.encode(message.data) : message.data;
  const last = message._tag === "Text" ? P2PFrameKind.Text : P2PFrameKind.Binary;
  const step = P2P_FRAME_MAX_BYTES - 1;
  const frames: Array<Uint8Array> = [];
  for (let offset = 0; offset + step < data.byteLength; offset += step) {
    frames.push(frame(P2PFrameKind.Part, data.subarray(offset, offset + step)));
  }
  frames.push(frame(last, data.subarray(frames.length * step)));
  return frames;
};

export class P2PFrameError extends Schema.TaggedError<P2PFrameError>()("P2PFrameError", {
  detail: Schema.String,
}) {}

/** Reassembles frames into messages; returns `undefined` while a message is incomplete. */
export const makeP2PMessageReader = (maxMessageBytes: number) => {
  let parts: Array<Uint8Array> = [];
  let partBytes = 0;
  return (bytes: Uint8Array): P2PMessage | undefined => {
    if (bytes.byteLength === 0) throw new P2PFrameError({ detail: "empty frame" });
    const kind = bytes[0];
    const payload = bytes.subarray(1);
    if (kind === P2PFrameKind.Close) {
      if (payload.byteLength < 2) throw new P2PFrameError({ detail: "short close frame" });
      return {
        _tag: "Close",
        code: new DataView(payload.buffer, payload.byteOffset).getUint16(0),
        reason: textDecoder.decode(payload.subarray(2)),
      };
    }
    if (kind !== P2PFrameKind.Part && kind !== P2PFrameKind.Binary && kind !== P2PFrameKind.Text) {
      throw new P2PFrameError({ detail: `unknown frame kind ${String(kind)}` });
    }
    partBytes += payload.byteLength;
    if (partBytes > maxMessageBytes) throw new P2PFrameError({ detail: "message too large" });
    parts.push(payload);
    if (kind === P2PFrameKind.Part) return undefined;
    const data = parts.length === 1 ? payload : concat(parts, partBytes);
    parts = [];
    partBytes = 0;
    return kind === P2PFrameKind.Text
      ? { _tag: "Text", data: textDecoder.decode(data) }
      : { _tag: "Binary", data };
  };
};

const concat = (chunks: ReadonlyArray<Uint8Array>, byteLength: number): Uint8Array => {
  const bytes = new Uint8Array(byteLength);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return bytes;
};
