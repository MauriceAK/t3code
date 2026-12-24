import {
  GROUP_ROOM_PEER_ROUTE_PREFIX,
  GroupRoomError,
  GroupRoomId,
  GroupRoomPeerControlRequest,
  GroupRoomPeerJoinRequest,
  GroupRoomPeerMessageRequest,
  GroupRoomPeerStreamFrame,
} from "@t3tools/contracts";
import * as ByteSize from "effect/ByteSize";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import * as HttpIncomingMessage from "effect/http/HttpIncomingMessage";

import { eventStreamResponse } from "../eventStreamResponse.ts";
import * as GroupRoomService from "./GroupRoomService.ts";
import { ROOM_MEDIA_MAX_BYTES } from "./roomMedia.ts";

const NO_STORE = { "cache-control": "no-store" };
const MAX_BODY_BYTES = 256 * 1024;

const decodeJoinRequest = Schema.decodeUnknownEffect(GroupRoomPeerJoinRequest);
const decodeMessageRequest = Schema.decodeUnknownEffect(GroupRoomPeerMessageRequest);
const decodeControlRequest = Schema.decodeUnknownEffect(GroupRoomPeerControlRequest);
const encodeStreamFrame = Schema.encodeEffect(
  Schema.fromJsonString(Schema.toCodecJson(GroupRoomPeerStreamFrame)),
);

const errorResponse = (error: GroupRoomError) =>
  HttpServerResponse.json(
    { reason: error.reason, message: error.message },
    {
      status:
        error.reason === "unauthorized"
          ? 401
          : error.reason === "invalid_invite"
            ? 403
            : error.reason === "not_found"
              ? 404
              : error.reason === "handle_taken"
                ? 409
                : error.reason === "internal_error"
                  ? 500
                  : 400,
      headers: NO_STORE,
    },
  );

const mapInvalidRequest =
  (detail: string) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    effect.pipe(
      Effect.tapError((cause) => Effect.logDebug(detail).pipe(Effect.annotateLogs({ cause }))),
      Effect.mapError(() => new GroupRoomError({ reason: "invalid_request", detail })),
    );

const readJson = Effect.gen(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  if (Number(request.headers["content-length"] ?? "0") > MAX_BODY_BYTES) {
    return yield* new GroupRoomError({
      reason: "invalid_request",
      detail: "Request body exceeds limit.",
    });
  }
  return yield* request.json.pipe(
    Effect.provideService(HttpIncomingMessage.MaxBodySize, ByteSize.bytes(MAX_BODY_BYTES)),
    mapInvalidRequest("Invalid JSON body."),
  );
});

const bearerToken = Effect.map(HttpServerRequest.HttpServerRequest, (request) => {
  const header = request.headers["authorization"];
  if (!header || !header.startsWith("Bearer ")) return null;
  const token = header.slice("Bearer ".length).trim();
  return token.length > 0 ? token : null;
});

const joinRoute = HttpRouter.add(
  "POST",
  `${GROUP_ROOM_PEER_ROUTE_PREFIX}/join`,
  Effect.gen(function* () {
    const body = yield* readJson.pipe(
      Effect.flatMap((json) =>
        decodeJoinRequest(json).pipe(mapInvalidRequest("Invalid join request payload.")),
      ),
    );
    const rooms = yield* GroupRoomService.GroupRoomService;
    const result = yield* rooms.acceptPeerJoin(body);
    return yield* HttpServerResponse.json(result, { status: 200, headers: NO_STORE });
  }).pipe(Effect.catchTags({ GroupRoomError: errorResponse })),
);

const streamRoute = HttpRouter.add(
  "GET",
  `${GROUP_ROOM_PEER_ROUTE_PREFIX}/stream`,
  Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const params = new URLSearchParams(request.url.split("?", 2)[1] ?? "");
    const rawRoomId = params.get("roomId");
    const rawAfterSeq = params.get("afterSeq");
    const parsedAfterSeq =
      rawAfterSeq !== null && rawAfterSeq.trim() !== ""
        ? Number.parseInt(rawAfterSeq, 10)
        : undefined;
    const afterSeq =
      parsedAfterSeq !== undefined && Number.isInteger(parsedAfterSeq) && parsedAfterSeq >= 0
        ? parsedAfterSeq
        : undefined;
    const preferDelta = params.get("mode") === "delta";
    const token = yield* bearerToken;
    if (!rawRoomId || !token) {
      return yield* HttpServerResponse.json(
        { reason: "unauthorized", message: "Missing roomId or Bearer token." },
        { status: 401, headers: NO_STORE },
      );
    }
    const rooms = yield* GroupRoomService.GroupRoomService;
    const stream = yield* rooms.peerStream({
      roomId: GroupRoomId.make(rawRoomId),
      memberToken: token,
      ...(afterSeq === undefined ? {} : { afterSeq }),
      ...(preferDelta ? { preferDelta: true } : {}),
    });
    return eventStreamResponse(stream, encodeStreamFrame);
  }).pipe(Effect.catchTags({ GroupRoomError: errorResponse })),
);

const messagesRoute = HttpRouter.add(
  "POST",
  `${GROUP_ROOM_PEER_ROUTE_PREFIX}/messages`,
  Effect.gen(function* () {
    const token = yield* bearerToken;
    if (!token) {
      return yield* HttpServerResponse.json(
        { reason: "unauthorized", message: "Missing Bearer token." },
        { status: 401, headers: NO_STORE },
      );
    }
    const body = yield* readJson.pipe(
      Effect.flatMap((json) =>
        decodeMessageRequest(json).pipe(mapInvalidRequest("Invalid room message payload.")),
      ),
    );
    const rooms = yield* GroupRoomService.GroupRoomService;
    const result = yield* rooms.handlePeerMessage({ memberToken: token, request: body });
    return yield* HttpServerResponse.json(result, { status: 200, headers: NO_STORE });
  }).pipe(Effect.catchTags({ GroupRoomError: errorResponse })),
);

const controlRoute = HttpRouter.add(
  "POST",
  `${GROUP_ROOM_PEER_ROUTE_PREFIX}/control`,
  Effect.gen(function* () {
    const token = yield* bearerToken;
    if (!token) {
      return yield* HttpServerResponse.json(
        { reason: "unauthorized", message: "Missing Bearer token." },
        { status: 401, headers: NO_STORE },
      );
    }
    const body = yield* readJson.pipe(
      Effect.flatMap((json) =>
        decodeControlRequest(json).pipe(mapInvalidRequest("Invalid room control payload.")),
      ),
    );
    const rooms = yield* GroupRoomService.GroupRoomService;
    const result = yield* rooms.handlePeerControl({ memberToken: token, request: body });
    return yield* HttpServerResponse.json(result, { status: 200, headers: NO_STORE });
  }).pipe(Effect.catchTags({ GroupRoomError: errorResponse })),
);

const uploadMediaRoute = HttpRouter.add(
  "POST",
  `${GROUP_ROOM_PEER_ROUTE_PREFIX}/media`,
  Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const token = yield* bearerToken;
    const rawRoomId = request.headers["x-room-id"];
    const fileName = request.headers["x-file-name"] ?? "image.png";
    const mimeType = request.headers["content-type"] ?? "image/png";
    if (!token || !rawRoomId) {
      return yield* HttpServerResponse.json(
        { reason: "unauthorized", message: "Missing Bearer token or x-room-id header." },
        { status: 401, headers: NO_STORE },
      );
    }
    if (Number(request.headers["content-length"] ?? "0") > ROOM_MEDIA_MAX_BYTES) {
      return yield* new GroupRoomError({
        reason: "invalid_request",
        detail: "Image exceeds maximum allowed size (6 MiB).",
      });
    }
    const arrayBuffer = yield* request.arrayBuffer.pipe(
      Effect.provideService(HttpIncomingMessage.MaxBodySize, ByteSize.bytes(ROOM_MEDIA_MAX_BYTES)),
      mapInvalidRequest("Failed to read uploaded image body."),
    );
    const rooms = yield* GroupRoomService.GroupRoomService;
    const uploaded = yield* rooms.uploadPeerMedia({
      memberToken: token,
      roomId: GroupRoomId.make(rawRoomId),
      name: fileName,
      mimeType,
      bytes: new Uint8Array(arrayBuffer),
    });
    return yield* HttpServerResponse.json(uploaded, { status: 200, headers: NO_STORE });
  }).pipe(Effect.catchTags({ GroupRoomError: errorResponse })),
);

const downloadMediaRoute = HttpRouter.add(
  "GET",
  `${GROUP_ROOM_PEER_ROUTE_PREFIX}/media`,
  Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const token = yield* bearerToken;
    const params = new URLSearchParams(request.url.split("?", 2)[1] ?? "");
    const rawRoomId = params.get("roomId");
    const attachmentId = params.get("id");
    if (!token || !rawRoomId || !attachmentId) {
      return yield* HttpServerResponse.json(
        { reason: "unauthorized", message: "Missing Bearer token, roomId, or id." },
        { status: 401, headers: NO_STORE },
      );
    }
    const rooms = yield* GroupRoomService.GroupRoomService;
    const media = yield* rooms.downloadPeerMedia({
      memberToken: token,
      roomId: GroupRoomId.make(rawRoomId),
      attachmentId,
    });
    return HttpServerResponse.uint8Array(media.bytes, {
      status: 200,
      contentType: media.mimeType,
      headers: { "cache-control": "private, max-age=3600" },
    });
  }).pipe(Effect.catchTags({ GroupRoomError: errorResponse })),
);

export const layer = Layer.mergeAll(
  joinRoute,
  streamRoute,
  messagesRoute,
  controlRoute,
  uploadMediaRoute,
  downloadMediaRoute,
);
