import { AuthOrchestrationReadScope, EnvironmentHttpApi } from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import { HttpServer } from "effect/http";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";

import {
  annotateEnvironmentRequest,
  failEnvironmentInternal,
  failEnvironmentInvalidRequest,
  requireEnvironmentScope,
} from "../auth/http.ts";
import * as ManagedLimits from "../policy/managedLimits.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import { loopbackUrlHostForAddress } from "../startupAccess.ts";
import * as P2PBridge from "./P2PBridge.ts";

// Prototype: off unless the host opts in.
const P2P_ENV = "T3CODE_P2P";

export const layer = HttpApiBuilder.group(
  EnvironmentHttpApi,
  "p2p",
  Effect.fnUntraced(function* (handlers) {
    const bridge = yield* P2PBridge.P2PBridge;
    const policy = yield* ManagedPolicy.ManagedPolicy;
    const enabled = (yield* HostProcess.Environment)[P2P_ENV] === "1";
    const address = (yield* HttpServer.HttpServer).address;
    const httpOrigin =
      typeof address === "string" || !("port" in address)
        ? undefined
        : `http://${loopbackUrlHostForAddress(address)}:${address.port}`;

    return handlers.handle(
      "offer",
      Effect.fn("environment.p2p.offer")(function* (args) {
        yield* annotateEnvironmentRequest(args.endpoint.name);
        const session = yield* requireEnvironmentScope(AuthOrchestrationReadScope);
        // A direct path is a way in from elsewhere, like T3 Connect.
        if (!enabled || !httpOrigin || !ManagedLimits.allowsRemoteClients(policy)) {
          return yield* failEnvironmentInvalidRequest("p2p_unavailable");
        }
        const sdp = yield* bridge
          .answer({
            offerSdp: args.payload.sdp,
            httpOrigin,
            session: {
              sessionId: session.sessionId,
              ...(session.proofKeyThumbprint === undefined
                ? {}
                : { proofKeyThumbprint: session.proofKeyThumbprint }),
            },
          })
          .pipe(
            Effect.catchTags({
              P2PBridgeError: Effect.fnUntraced(function* (error) {
                if (error.reason === "negotiation_failed") {
                  return yield* failEnvironmentInternal("p2p_answer_failed", error);
                }
                return yield* failEnvironmentInvalidRequest("p2p_unavailable");
              }),
            }),
          );
        return { sdp };
      }),
    );
  }),
);
