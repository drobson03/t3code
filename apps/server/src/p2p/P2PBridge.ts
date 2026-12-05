import { type AuthSessionId, P2P_STUN_SERVERS } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import type * as NodeDataChannel from "node-datachannel";

import * as SessionStore from "../auth/SessionStore.ts";
import { bridgeChannel } from "./channelBridge.ts";

// Non-trickle ICE: the answer carries every candidate, so gathering is bounded rather than streamed.
const GATHER_TIMEOUT = Duration.seconds(5);
const CONNECT_TIMEOUT = Duration.seconds(30);
const MAX_PEERS = 64;
// Tabs and windows can share one browser session; keep a few paths per session, oldest out first.
const MAX_PEERS_PER_SESSION = 4;

export class P2PBridgeError extends Schema.TaggedError<P2PBridgeError>()("P2PBridgeError", {
  reason: Schema.Literals(["unavailable", "capacity", "negotiation_failed"]),
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return `Direct connection ${this.reason.replace("_", " ")}`;
  }
}

export interface P2PSession {
  readonly sessionId: AuthSessionId;
  readonly proofKeyThumbprint?: string;
}

export class P2PBridge extends Context.Service<
  P2PBridge,
  {
    /** Answers a client's offer; the path lives until it fails, its session ends, or the server stops. */
    readonly answer: (input: {
      readonly offerSdp: string;
      readonly httpOrigin: string;
      readonly session: P2PSession;
    }) => Effect.Effect<string, P2PBridgeError>;
  }
>()("t3/p2p/P2PBridge") {}

interface Peer {
  readonly session: AuthSessionId;
  readonly connection: NodeDataChannel.PeerConnection;
}

// Optional native module: a build without it serves every other route and refuses offers.
const loadNative = Effect.tryPromise({
  try: () => import("node-datachannel"),
  catch: (cause) => new P2PBridgeError({ reason: "unavailable", cause }),
}).pipe(
  Effect.tapError((cause) =>
    Effect.logWarning("Direct connections are unavailable: node-datachannel did not load", {
      cause: String(cause),
    }),
  ),
  Effect.option,
);

const isConnected = (connection: NodeDataChannel.PeerConnection) =>
  connection.state() === "connected";

const make = Effect.gen(function* () {
  const sessions = yield* SessionStore.SessionStore;
  const native = yield* loadNative;
  const scope = yield* Effect.scope;
  const peers = new Set<Peer>();

  const closePeer = (peer: Peer) => {
    peers.delete(peer);
    peer.connection.close();
  };
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      for (const peer of peers) closePeer(peer);
    }),
  );

  const makeRoom = (session: AuthSessionId) => {
    const own = [...peers].filter((peer) => peer.session === session);
    for (const peer of own.slice(0, Math.max(0, own.length - MAX_PEERS_PER_SESSION + 1))) {
      closePeer(peer);
    }
    return peers.size < MAX_PEERS;
  };

  const answer: P2PBridge["Service"]["answer"] = Effect.fn("P2PBridge.answer")(function* ({
    offerSdp,
    httpOrigin,
    session,
  }) {
    if (native._tag === "None") return yield* new P2PBridgeError({ reason: "unavailable" });
    if (!makeRoom(session.sessionId)) return yield* new P2PBridgeError({ reason: "capacity" });

    const connection = new native.value.PeerConnection("t3-p2p", {
      iceServers: [...P2P_STUN_SERVERS],
    });
    const peer: Peer = { session: session.sessionId, connection };
    peers.add(peer);

    const ended = Effect.callback<void>((resume) => {
      connection.onStateChange((state) => {
        if (state === "failed" || state === "closed") resume(Effect.void);
      });
    });
    const gathered = Effect.callback<void>((resume) => {
      connection.onGatheringStateChange((state) => {
        if (state === "complete") resume(Effect.void);
      });
    });
    connection.onDataChannel((channel) =>
      bridgeChannel(channel, {
        httpOrigin,
        remoteAddress: () => connection.getSelectedCandidatePair()?.remote.address,
      }),
    );

    const description = yield* Effect.try({
      try: () => {
        connection.setRemoteDescription(offerSdp, "offer");
      },
      catch: (cause) => new P2PBridgeError({ reason: "negotiation_failed", cause }),
    }).pipe(
      // A slow STUN server only costs its own candidates; answer with what was gathered.
      Effect.andThen(Effect.timeoutOption(gathered, GATHER_TIMEOUT)),
      Effect.map(() => connection.localDescription()),
      Effect.onError(() => Effect.sync(() => closePeer(peer))),
    );
    if (description === null) {
      closePeer(peer);
      return yield* new P2PBridgeError({ reason: "negotiation_failed" });
    }

    const connectedInTime = Effect.sleep(CONNECT_TIMEOUT).pipe(
      Effect.andThen(Effect.suspend(() => (isConnected(connection) ? Effect.never : Effect.void))),
    );
    yield* Effect.raceAll([
      ended,
      connectedInTime,
      sessions.awaitInvalidation(session.sessionId, session.proofKeyThumbprint).pipe(Effect.ignore),
    ]).pipe(Effect.ensuring(Effect.sync(() => closePeer(peer))), Effect.forkIn(scope));
    return description.sdp;
  });

  return P2PBridge.of({ answer });
});

export const layer = Layer.effect(P2PBridge, make);
