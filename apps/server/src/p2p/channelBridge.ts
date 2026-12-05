// Replays one data channel into this server's own loopback origin, the way cloudflared does for
// T3 Connect. The channel grants nothing: each request still authenticates itself upstream.
import {
  encodeP2PMessage,
  makeP2PMessageReader,
  P2PChannelOpen,
  P2PChannelReply,
  type P2PMessage,
} from "@t3tools/contracts";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type { DataChannel } from "node-datachannel";
import * as NodeNet from "node:net";
import { request, WebSocket } from "undici";

const decodeOpen = Schema.decodeUnknownOption(Schema.fromJsonString(P2PChannelOpen));
const encodeReply = Schema.encodeSync(Schema.fromJsonString(P2PChannelReply));

const MAX_MESSAGE_BYTES = 16 * 1024 * 1024;
const SEND_HIGH_WATER_BYTES = 1024 * 1024;
const SEND_LOW_WATER_BYTES = 256 * 1024;

// The loopback peer makes the server trust X-Forwarded-For (see `resolveClientIpAddress`), and
// managed policy treats a loopback client IP as this machine. So the bridge, never the peer,
// writes the forwarding headers.
const DROPPED_REQUEST_HEADERS = new Set([
  "connection",
  "keep-alive",
  "proxy-authorization",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
  "forwarded",
  "x-forwarded-for",
  "x-real-ip",
  "accept-encoding",
  "sec-websocket-key",
  "sec-websocket-version",
  "sec-websocket-extensions",
  "sec-websocket-protocol",
]);
const DROPPED_RESPONSE_HEADERS = new Set([
  "connection",
  "keep-alive",
  "transfer-encoding",
  "content-length",
]);

export interface ChannelBridgeOptions {
  /** This server's own loopback origin, e.g. `http://127.0.0.1:3773`. */
  readonly httpOrigin: string;
  /** The address the peer's packets arrive from, once ICE has chosen a pair. */
  readonly remoteAddress: () => string | undefined;
}

export const upstreamHeaders = (
  headers: Readonly<Record<string, string>>,
  remoteAddress: string,
): Record<string, string> => {
  const forwarded: Record<string, string> = {};
  for (const [name, value] of Object.entries(headers)) {
    const key = name.toLowerCase();
    if (!DROPPED_REQUEST_HEADERS.has(key)) forwarded[key] = value;
  }
  forwarded["x-forwarded-for"] = remoteAddress;
  // Raw bytes cross the channel; a client-side fetch shim cannot undo compression.
  forwarded["accept-encoding"] = "identity";
  return forwarded;
};

const responseHeaders = (headers: Record<string, string | ReadonlyArray<string> | undefined>) => {
  const result: Record<string, ReadonlyArray<string>> = {};
  for (const [name, value] of Object.entries(headers)) {
    if (value === undefined || DROPPED_RESPONSE_HEADERS.has(name.toLowerCase())) continue;
    result[name] = typeof value === "string" ? [value] : value;
  }
  return result;
};

/** Resolves a requested path against the origin, refusing anything that escapes it. */
const resolveUpstream = (origin: string, path: string): URL | undefined => {
  const url = new URL(path, origin);
  return url.origin === new URL(origin).origin ? url : undefined;
};

const makeSender = (channel: DataChannel) => {
  let waiters: Array<() => void> = [];
  channel.setBufferedAmountLowThreshold(SEND_LOW_WATER_BYTES);
  channel.onBufferedAmountLow(() => {
    const ready = waiters;
    waiters = [];
    for (const resume of ready) resume();
  });
  let queue = Promise.resolve();
  const sendNow = async (message: P2PMessage) => {
    for (const frame of encodeP2PMessage(message)) {
      if (!channel.isOpen()) return;
      channel.sendMessageBinary(frame);
      if (channel.bufferedAmount() > SEND_HIGH_WATER_BYTES) {
        await new Promise<void>((resume) => waiters.push(resume));
      }
    }
  };
  return {
    reply: (reply: P2PChannelReply) => {
      if (channel.isOpen()) channel.sendMessage(encodeReply(reply));
    },
    /** Sends in call order; resolves once the message is handed to the channel's buffer. */
    send: (message: P2PMessage): Promise<void> => {
      queue = queue.then(() => sendNow(message)).catch(() => undefined);
      return queue;
    },
    release: () => {
      for (const resume of waiters) resume();
      waiters = [];
    },
  };
};

type Sender = ReturnType<typeof makeSender>;

/** A request body fed by the channel and read by undici. */
const makeBodyQueue = () => {
  const chunks: Array<Uint8Array> = [];
  let ended = false;
  let wake: (() => void) | undefined;
  const notify = () => {
    wake?.();
    wake = undefined;
  };
  return {
    push: (chunk: Uint8Array) => {
      chunks.push(chunk);
      notify();
    },
    end: () => {
      ended = true;
      notify();
    },
    body: (async function* () {
      while (true) {
        const chunk = chunks.shift();
        if (chunk) yield chunk;
        else if (ended) return;
        else await new Promise<void>((resume) => (wake = resume));
      }
    })(),
  };
};

interface Bridged {
  readonly receive: (message: P2PMessage) => void;
  readonly closed: () => void;
}

const bridgeHttp = (
  open: Extract<P2PChannelOpen, { _tag: "Http" }>,
  target: URL,
  headers: Record<string, string>,
  sender: Sender,
  closeChannel: () => void,
): Bridged => {
  const method = open.method.toUpperCase();
  const hasBody = method !== "GET" && method !== "HEAD";
  const body = makeBodyQueue();
  const abort = new AbortController();
  void (async () => {
    let replied = false;
    try {
      const response = await request(target, {
        method,
        headers,
        ...(hasBody ? { body: body.body } : {}),
        signal: abort.signal,
      });
      replied = true;
      sender.reply({
        _tag: "HttpResponse",
        status: response.statusCode,
        headers: responseHeaders(response.headers),
      });
      for await (const chunk of response.body) {
        await sender.send({ _tag: "Binary", data: chunk as Uint8Array });
      }
      await sender.send({ _tag: "Close", code: 1000, reason: "" });
    } catch {
      if (!replied) {
        sender.reply({ _tag: "Refused", status: 502, message: "The host did not answer." });
      }
      closeChannel();
    }
  })();
  return {
    receive: (message) => {
      if (message._tag === "Binary") body.push(message.data);
      else if (message._tag === "Close") body.end();
      else closeChannel();
    },
    closed: () => {
      abort.abort();
      body.end();
    },
  };
};

// Only these codes may be sent by a client-side close.
const clientCloseCode = (code: number) =>
  code === 1000 || (code >= 3000 && code <= 4999) ? code : 1000;

const bridgeSocket = (
  open: Extract<P2PChannelOpen, { _tag: "Socket" }>,
  target: URL,
  headers: Record<string, string>,
  sender: Sender,
  closeChannel: () => void,
): Bridged => {
  target.protocol = target.protocol === "https:" ? "wss:" : "ws:";
  const socket = new WebSocket(target, { protocols: [...open.protocols], headers });
  socket.binaryType = "arraybuffer";
  let opened = false;
  socket.addEventListener("open", () => {
    opened = true;
    sender.reply({ _tag: "SocketOpened", protocol: socket.protocol });
  });
  // undici's WebSocket cannot pause, so a slow peer queues messages in memory here.
  socket.addEventListener("message", (event) => {
    const data: unknown = event.data;
    void sender.send(
      typeof data === "string"
        ? { _tag: "Text", data }
        : { _tag: "Binary", data: new Uint8Array(data as ArrayBuffer) },
    );
  });
  socket.addEventListener("close", (event) => {
    if (!opened) {
      sender.reply({ _tag: "Refused", status: 502, message: "The host refused the socket." });
      closeChannel();
      return;
    }
    void sender.send({ _tag: "Close", code: event.code, reason: event.reason });
  });
  return {
    receive: (message) => {
      if (!opened) return closeChannel();
      if (message._tag === "Text") socket.send(message.data);
      else if (message._tag === "Binary") socket.send(message.data);
      else socket.close(clientCloseCode(message.code), message.reason);
    },
    closed: () => socket.close(),
  };
};

const asBytes = (message: Buffer | ArrayBuffer): Uint8Array =>
  message instanceof ArrayBuffer ? new Uint8Array(message) : message;

export const bridgeChannel = (channel: DataChannel, options: ChannelBridgeOptions): void => {
  const sender = makeSender(channel);
  const read = makeP2PMessageReader(MAX_MESSAGE_BYTES);
  let bridged: Bridged | undefined;
  let opened = false;
  const closeChannel = () => {
    if (channel.isOpen()) channel.close();
  };

  channel.onClosed(() => {
    sender.release();
    bridged?.closed();
  });
  channel.onMessage((message) => {
    if (!opened) {
      opened = true;
      const open = typeof message === "string" ? decodeOpen(message) : Option.none();
      if (Option.isNone(open)) return closeChannel();
      const remoteAddress = options.remoteAddress();
      const target = resolveUpstream(options.httpOrigin, open.value.path);
      if (remoteAddress === undefined || NodeNet.isIP(remoteAddress) === 0 || !target) {
        sender.reply({ _tag: "Refused", status: 400, message: "The request was refused." });
        return closeChannel();
      }
      const headers = upstreamHeaders(open.value.headers, remoteAddress);
      bridged =
        open.value._tag === "Http"
          ? bridgeHttp(open.value, target, headers, sender, closeChannel)
          : bridgeSocket(open.value, target, headers, sender, closeChannel);
      return;
    }
    if (typeof message === "string" || !bridged) return closeChannel();
    try {
      const decoded = read(asBytes(message));
      if (decoded) bridged.receive(decoded);
    } catch {
      closeChannel();
    }
  });
};
