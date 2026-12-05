// HTTP and WebSockets over a direct WebRTC path to an environment (see contracts `p2p.ts`).
// Requests keep the route's URL in `Host` so DPoP proofs and the server's own URLs still match.
import {
  encodeP2PMessage,
  makeP2PMessageReader,
  P2P_STUN_SERVERS,
  P2PChannelOpen,
  P2PChannelReply,
  type P2PMessage,
} from "@t3tools/contracts";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type * as Socket from "effect/socket/Socket";

const decodeReply = Schema.decodeUnknownOption(Schema.fromJsonString(P2PChannelReply));
const encodeOpen = Schema.encodeSync(Schema.fromJsonString(P2PChannelOpen));

const GATHER_TIMEOUT_MS = 5_000;
const CONNECT_TIMEOUT_MS = 15_000;
const MAX_MESSAGE_BYTES = 64 * 1024 * 1024;
const NULL_BODY_STATUSES = new Set([101, 204, 205, 304]);

export class P2PTransportError extends Schema.TaggedError<P2PTransportError>()(
  "P2PTransportError",
  { detail: Schema.String },
) {}

export interface P2PTransportOptions {
  /** The route this path stands in for; requests are addressed to its host. */
  readonly baseUrl: string;
  /** Delivers the offer to the host over the existing route and returns its answer. */
  readonly exchange: (offerSdp: string) => Promise<string>;
  readonly RTCPeerConnection?: typeof globalThis.RTCPeerConnection;
}

export interface P2PTransport {
  readonly fetch: (input: string | URL | Request, init?: RequestInit) => Promise<Response>;
  readonly webSocketConstructor: Socket.WebSocketConstructor["Service"];
  /** The address pair ICE chose, for diagnostics. */
  readonly route: () => Promise<{ readonly local?: string; readonly remote?: string }>;
  /** Resolves when the path is gone, by `close` or by failure. */
  readonly closed: Promise<void>;
  readonly close: () => void;
}

const withTimeout = <A>(promise: Promise<A>, ms: number, detail: string): Promise<A> => {
  const timeout = AbortSignal.timeout(ms);
  return Promise.race([
    promise,
    new Promise<never>((_, reject) =>
      timeout.addEventListener("abort", () => reject(new P2PTransportError({ detail })), {
        once: true,
      }),
    ),
  ]);
};

const channelOpened = (channel: RTCDataChannel): Promise<void> =>
  channel.readyState === "open"
    ? Promise.resolve()
    : new Promise((resolve, reject) => {
        channel.addEventListener("open", () => resolve(), { once: true });
        channel.addEventListener(
          "close",
          () => reject(new P2PTransportError({ detail: "The channel closed before opening." })),
          { once: true },
        );
      });

const gatheringComplete = (connection: RTCPeerConnection): Promise<void> =>
  connection.iceGatheringState === "complete"
    ? Promise.resolve()
    : new Promise((resolve) => {
        const check = () => {
          if (connection.iceGatheringState !== "complete") return;
          connection.removeEventListener("icegatheringstatechange", check);
          resolve();
        };
        connection.addEventListener("icegatheringstatechange", check);
      });

const sendMessage = (channel: RTCDataChannel, message: P2PMessage) => {
  for (const frame of encodeP2PMessage(message)) {
    channel.send(frame as Uint8Array<ArrayBuffer>);
  }
};

const toBytes = (data: unknown): Uint8Array => {
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (ArrayBuffer.isView(data))
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  throw new P2PTransportError({ detail: "Unexpected frame type." });
};

/**
 * Reads a channel: the host's JSON reply first, then framed messages. `onMessage` returning
 * `true` stops reading.
 */
const readChannel = (
  channel: RTCDataChannel,
  handlers: {
    readonly onReply: (reply: P2PChannelReply) => void;
    readonly onMessage: (message: P2PMessage) => void;
    readonly onFailure: (reason: "invalid-reply" | "invalid-frame") => void;
  },
) => {
  const read = makeP2PMessageReader(MAX_MESSAGE_BYTES);
  let replied = false;
  channel.addEventListener("message", (event: MessageEvent) => {
    try {
      if (!replied) {
        replied = true;
        const reply = decodeReply(event.data);
        if (Option.isNone(reply)) return handlers.onFailure("invalid-reply");
        return handlers.onReply(reply.value);
      }
      const message = read(toBytes(event.data));
      if (message) handlers.onMessage(message);
    } catch {
      handlers.onFailure("invalid-frame");
    }
  });
};

const routeHeaders = (url: URL, headers: Headers): Record<string, string> => {
  const result: Record<string, string> = {};
  headers.forEach((value, name) => {
    result[name] = value;
  });
  result.host = url.host;
  result["x-forwarded-proto"] =
    url.protocol === "https:" || url.protocol === "wss:" ? "https" : "http";
  return result;
};

const makeFetch =
  (connection: RTCPeerConnection, baseUrl: URL) =>
  async (input: string | URL | Request, init?: RequestInit): Promise<Response> => {
    const source =
      input instanceof Request
        ? new Request(input, init)
        : new Request(new URL(input, baseUrl), init);
    const url = new URL(source.url);
    if (url.origin !== baseUrl.origin) {
      throw new P2PTransportError({ detail: "Only the environment's own origin is reachable." });
    }
    source.signal.throwIfAborted();
    const channel = connection.createDataChannel("http");
    channel.binaryType = "arraybuffer";
    const abort = () => channel.close();
    source.signal.addEventListener("abort", abort, { once: true });
    await channelOpened(channel);

    const body = source.body === null ? undefined : new Uint8Array(await source.arrayBuffer());
    channel.send(
      encodeOpen({
        _tag: "Http",
        method: source.method,
        path: `${url.pathname}${url.search}`,
        headers: routeHeaders(url, source.headers),
      }),
    );
    if (body !== undefined && body.byteLength > 0)
      sendMessage(channel, { _tag: "Binary", data: body });
    sendMessage(channel, { _tag: "Close", code: 1000, reason: "" });

    return new Promise<Response>((resolve, reject) => {
      let stream: ReadableStreamDefaultController<Uint8Array<ArrayBuffer>> | undefined;
      let settled = false;
      const fail = (detail: string) => {
        const error = new TypeError(`Direct request failed: ${detail}`);
        if (!settled) reject(error);
        stream?.error(error);
        settled = true;
        channel.close();
      };
      channel.addEventListener("close", () => {
        if (!settled || stream) fail("the channel closed.");
      });
      readChannel(channel, {
        onFailure: fail,
        onReply: (reply) => {
          if (reply._tag !== "HttpResponse")
            return fail(reply._tag === "Refused" ? reply.message : "unexpected reply.");
          const headers = new Headers();
          for (const [name, values] of Object.entries(reply.headers)) {
            for (const value of values) headers.append(name, value);
          }
          const hasBody = !NULL_BODY_STATUSES.has(reply.status) && source.method !== "HEAD";
          const responseBody = hasBody
            ? new ReadableStream<Uint8Array<ArrayBuffer>>({
                start: (controller) => {
                  stream = controller;
                },
                cancel: () => channel.close(),
              })
            : null;
          settled = true;
          resolve(new Response(responseBody, { status: reply.status, headers }));
        },
        onMessage: (message) => {
          if (message._tag === "Binary")
            return stream?.enqueue(message.data as Uint8Array<ArrayBuffer>);
          if (message._tag === "Close") {
            const controller = stream;
            stream = undefined;
            controller?.close();
            source.signal.removeEventListener("abort", abort);
            channel.close();
          }
        },
      });
    });
  };

type Listener = (event: Socket.WebSocketEvent) => void;

/** The subset of WebSocket that Effect's `Socket` drives, carried on one data channel. */
class P2PWebSocket implements Socket.WebSocketLike {
  readyState = 0;
  binaryType: "arraybuffer" | "blob" = "blob";
  protocol = "";
  private readonly listeners = new Map<string, Set<{ listener: Listener; once: boolean }>>();
  private readonly channel: RTCDataChannel;

  constructor(
    connection: RTCPeerConnection,
    baseUrl: URL,
    url: string,
    protocols: ReadonlyArray<string>,
    extraHeaders: Record<string, string>,
  ) {
    const target = new URL(url, baseUrl);
    this.channel = connection.createDataChannel("ws");
    this.channel.binaryType = "arraybuffer";
    if (target.host !== baseUrl.host) {
      queueMicrotask(() => this.fail());
      return;
    }
    this.channel.addEventListener("open", () => {
      const headers = routeHeaders(target, new Headers(extraHeaders));
      this.channel.send(
        encodeOpen({
          _tag: "Socket",
          path: `${target.pathname}${target.search}`,
          protocols: [...protocols],
          headers,
        }),
      );
    });
    this.channel.addEventListener("close", () => this.fail());
    readChannel(this.channel, {
      onFailure: () => this.fail(),
      onReply: (reply) => {
        if (reply._tag !== "SocketOpened") return this.fail();
        this.protocol = reply.protocol;
        this.readyState = 1;
        this.emit("open", { type: "open" });
      },
      onMessage: (message) => {
        if (message._tag === "Close") {
          this.finish(message.code, message.reason);
          return;
        }
        const data =
          message._tag === "Text"
            ? message.data
            : this.binaryType === "blob"
              ? new Blob([message.data as Uint8Array<ArrayBuffer>])
              : message.data.slice().buffer;
        this.emit("message", { type: "message", data });
      },
    });
  }

  get bufferedAmount() {
    return this.channel.bufferedAmount;
  }

  addEventListener(type: string, listener: Listener, options?: { readonly once?: boolean }) {
    const set = this.listeners.get(type) ?? new Set();
    set.add({ listener, once: options?.once === true });
    this.listeners.set(type, set);
  }

  removeEventListener(type: string, listener: Listener) {
    const set = this.listeners.get(type);
    if (!set) return;
    for (const entry of set) if (entry.listener === listener) set.delete(entry);
  }

  send(data: string | Uint8Array<ArrayBuffer> | ArrayBuffer) {
    if (this.readyState !== 1) throw new DOMException("WebSocket is not open", "InvalidStateError");
    sendMessage(
      this.channel,
      typeof data === "string" ? { _tag: "Text", data } : { _tag: "Binary", data: toBytes(data) },
    );
  }

  close(code = 1000, reason = "") {
    if (this.readyState >= 2) return;
    if (this.readyState === 1) {
      this.readyState = 2;
      sendMessage(this.channel, { _tag: "Close", code, reason });
      return;
    }
    this.finish(code, reason);
  }

  private fail() {
    if (this.readyState === 3) return;
    this.emit("error", { type: "error" });
    this.finish(1006, "");
  }

  private finish(code: number, reason: string) {
    if (this.readyState === 3) return;
    this.readyState = 3;
    if (this.channel.readyState === "open" || this.channel.readyState === "connecting") {
      this.channel.close();
    }
    this.emit("close", { type: "close", code, reason });
  }

  private emit(type: string, event: Socket.WebSocketEvent) {
    const set = this.listeners.get(type);
    if (!set) return;
    for (const entry of set) {
      if (entry.once) set.delete(entry);
      entry.listener(event);
    }
  }
}

const socketOptions = (options: Socket.WebSocketConstructorOptions | undefined) => {
  if (options === undefined) return { protocols: [], headers: {} };
  if (typeof options === "string") return { protocols: [options], headers: {} };
  if (Array.isArray(options)) return { protocols: options, headers: {} };
  const { protocols, headers } = options as Socket.WebSocketClientOptions;
  return {
    protocols:
      protocols === undefined ? [] : typeof protocols === "string" ? [protocols] : protocols,
    headers: (headers ?? {}) as Record<string, string>,
  };
};

const candidateAddress = (report: RTCStatsReport, id: unknown) => {
  if (typeof id !== "string") return undefined;
  const candidate = report.get(id) as
    | { address?: string; port?: number; candidateType?: string }
    | undefined;
  return candidate?.address === undefined
    ? undefined
    : `${candidate.address}:${String(candidate.port)} (${candidate.candidateType ?? "unknown"})`;
};

export const openP2PTransport = async (options: P2PTransportOptions): Promise<P2PTransport> => {
  const Connection = options.RTCPeerConnection ?? globalThis.RTCPeerConnection;
  if (Connection === undefined) {
    throw new P2PTransportError({ detail: "WebRTC is not available here." });
  }
  const baseUrl = new URL(options.baseUrl);
  const connection = new Connection({ iceServers: [{ urls: [...P2P_STUN_SERVERS] }] });
  let resolveClosed!: () => void;
  const closed = new Promise<void>((resolve) => (resolveClosed = resolve));
  const close = () => {
    connection.close();
    resolveClosed();
  };
  connection.addEventListener("connectionstatechange", () => {
    if (connection.connectionState === "failed" || connection.connectionState === "closed") close();
  });

  try {
    // An offer needs a data channel to negotiate SCTP; this one also proves the path works.
    const probe = connection.createDataChannel("t3-probe");
    await connection.setLocalDescription();
    await withTimeout(
      gatheringComplete(connection),
      GATHER_TIMEOUT_MS,
      "ICE gathering timed out.",
    ).catch(() => undefined);
    const offer = connection.localDescription;
    if (offer === null) throw new P2PTransportError({ detail: "No local description." });
    const answer = await options.exchange(offer.sdp);
    await connection.setRemoteDescription({ type: "answer", sdp: answer });
    await withTimeout(channelOpened(probe), CONNECT_TIMEOUT_MS, "No direct path to the host.");
  } catch (error) {
    close();
    throw error;
  }

  return {
    fetch: makeFetch(connection, baseUrl),
    webSocketConstructor: (url, socketOptionsInput) => {
      const { protocols, headers } = socketOptions(socketOptionsInput);
      return new P2PWebSocket(connection, baseUrl, url, protocols, headers);
    },
    route: async () => {
      const report = await connection.getStats();
      for (const stat of report.values() as IterableIterator<{
        type: string;
        state?: string;
        nominated?: boolean;
        localCandidateId?: string;
        remoteCandidateId?: string;
      }>) {
        if (stat.type === "candidate-pair" && stat.state === "succeeded" && stat.nominated) {
          const local = candidateAddress(report, stat.localCandidateId);
          const remote = candidateAddress(report, stat.remoteCandidateId);
          return { ...(local ? { local } : {}), ...(remote ? { remote } : {}) };
        }
      }
      return {};
    },
    closed,
    close,
  };
};
