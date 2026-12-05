import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import { expect, it } from "@effect/vitest";
import { openP2PTransport } from "@t3tools/client-runtime/p2p";
import { AuthSessionId } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FiberSet from "effect/FiberSet";
import * as Layer from "effect/Layer";
import { HttpRouter, HttpServer, HttpServerRequest, HttpServerResponse } from "effect/http";
import * as Socket from "effect/socket/Socket";
import { RTCPeerConnection } from "node-datachannel/polyfill";
import * as NodeNet from "node:net";

import * as SessionStore from "../auth/SessionStore.ts";
import * as P2PBridge from "./P2PBridge.ts";

// Stands in for the server's own loopback origin: echoes what the bridge forwarded.
const upstreamRoutes = Layer.mergeAll(
  HttpRouter.add(
    "POST",
    "/echo",
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const body = yield* request.arrayBuffer;
      return HttpServerResponse.uint8Array(new Uint8Array(body), {
        headers: {
          "x-seen-forwarded-for": request.headers["x-forwarded-for"] ?? "",
          "x-seen-host": request.headers.host ?? "",
          "x-seen-proto": request.headers["x-forwarded-proto"] ?? "",
          "x-seen-authorization": request.headers.authorization ?? "",
        },
      });
    }).pipe(Effect.orDie),
  ),
  HttpRouter.add(
    "GET",
    "/ws",
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const socket = yield* request.upgrade;
      const reader = yield* socket.reader;
      const writer = yield* socket.writer;
      while (true) {
        for (const data of yield* reader.pull) {
          yield* data === "close-me"
            ? writer.write(new Socket.CloseEvent(4001, "asked to"))
            : writer.write(typeof data === "string" ? `echo:${data}` : data);
        }
      }
    }).pipe(Effect.scoped, Effect.ignore, Effect.as(HttpServerResponse.empty())),
  ),
);

const setup = Effect.gen(function* () {
  const services = yield* Layer.build(
    Layer.mergeAll(
      HttpRouter.serve(upstreamRoutes, { disableListenLog: true }).pipe(
        Layer.provideMerge(NodeHttpServer.layerTest),
      ),
      P2PBridge.layer.pipe(
        Layer.provide(
          Layer.mock(SessionStore.SessionStore, { awaitInvalidation: () => Effect.never }),
        ),
      ),
    ),
  );
  const httpOrigin = HttpServer.formatAddress(Context.get(services, HttpServer.HttpServer).address);
  const bridge = Context.get(services, P2PBridge.P2PBridge);
  const runPromise = yield* FiberSet.makeRuntimePromise();
  const transport = yield* Effect.acquireRelease(
    Effect.tryPromise(() =>
      openP2PTransport({
        baseUrl: "https://env.example.test",
        exchange: (offerSdp) =>
          runPromise(
            bridge.answer({
              offerSdp,
              httpOrigin,
              session: { sessionId: AuthSessionId.make("p2p-test") },
            }),
          ),
        RTCPeerConnection: RTCPeerConnection as unknown as typeof globalThis.RTCPeerConnection,
      }),
    ).pipe(
      // The polyfill client is libdatachannel, which can check the host's DTLS fingerprint before
      // it stores the answer when ICE connects instantly over loopback. Browsers do not race.
      Effect.retry({ times: 3 }),
      Effect.orDie,
    ),
    (transport) => Effect.sync(() => transport.close()),
  );
  return transport;
});

it.live("carries an HTTP request and stamps the peer's real address", () =>
  Effect.gen(function* () {
    const transport = yield* setup;
    // Larger than one frame, so both directions are split and reassembled.
    const body = Uint8Array.from({ length: 200_000 }, (_, index) => index % 251);
    const response = yield* Effect.promise(() =>
      transport.fetch("/echo", {
        method: "POST",
        body,
        headers: { authorization: "Bearer token", "x-forwarded-for": "6.6.6.6" },
      }),
    );
    expect(response.status).toBe(200);
    expect(response.headers.get("x-seen-host")).toBe("env.example.test");
    expect(response.headers.get("x-seen-proto")).toBe("https");
    expect(response.headers.get("x-seen-authorization")).toBe("Bearer token");
    const forwardedFor = response.headers.get("x-seen-forwarded-for") ?? "";
    expect(forwardedFor).not.toContain("6.6.6.6");
    expect(NodeNet.isIP(forwardedFor)).not.toBe(0);
    expect(new Uint8Array(yield* Effect.promise(() => response.arrayBuffer()))).toEqual(body);
  }).pipe(Effect.scoped),
);

it.live("carries a WebSocket both ways and passes the host's close code back", () =>
  Effect.gen(function* () {
    const transport = yield* setup;
    const received: Array<unknown> = [];
    const closed = yield* Deferred.make<{ code: number | undefined; reason: string | undefined }>();
    const opened = yield* Deferred.make<void, string>();
    const socket = transport.webSocketConstructor("wss://env.example.test/ws");
    socket.addEventListener("open", () => Deferred.doneUnsafe(opened, Effect.void));
    socket.addEventListener("error", () => Deferred.doneUnsafe(opened, Effect.fail("error")));
    socket.addEventListener("message", (event) => received.push(event.data));
    socket.addEventListener("close", (event) =>
      Deferred.doneUnsafe(closed, Effect.succeed({ code: event.code, reason: event.reason })),
    );
    yield* Deferred.await(opened);
    const binary = Uint8Array.from({ length: 100_000 }, (_, index) => index % 7);
    socket.send("hello");
    socket.send(binary);
    socket.send("close-me");
    expect(yield* Deferred.await(closed)).toEqual({ code: 4001, reason: "asked to" });
    expect(received[0]).toBe("echo:hello");
    expect(
      new Uint8Array(yield* Effect.promise(() => (received[1] as Blob).arrayBuffer())),
    ).toEqual(binary);
  }).pipe(Effect.scoped),
);
