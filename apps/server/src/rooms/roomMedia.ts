// oxlint-disable effecttsgo/node-builtin-import -- synchronous media validation, path safety, and file helpers mirror attachmentStore.ts
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

import {
  ChatAttachmentId,
  type ChatAttachment,
  type ChatImageAttachment,
  type GroupRoomAttachment,
  type GroupRoomHtmlRenderMeta,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import {
  clampHtmlRenderHeight,
  HTML_RENDER_MAX_TITLE_LENGTH,
  type HtmlRenderReference,
} from "@t3tools/shared/htmlRender";
import { htmlRenderFromToolItem } from "@t3tools/shared/toolOutput";

import { resolveAttachmentRelativePath } from "../attachmentPaths.ts";
import { createAttachmentId, resolveAttachmentPath } from "../attachmentStore.ts";
import { inferImageExtension, SAFE_IMAGE_FILE_EXTENSIONS } from "../imageMime.ts";

export const ROOM_MEDIA_MAX_BYTES = 6 * 1024 * 1024;
export const ROOM_HTML_MAX_BYTES = 512 * 1024;
export const ROOM_MEDIA_MAX_PER_MESSAGE = 4;

const SAFE_ID_RE = /^[a-z0-9_-]{8,96}$/i;
const MARKDOWN_IMAGE_RE = /!\[([^\]]*)\]\(([^)\n]+)\)/g;

const EXT_TO_MIME: Readonly<Record<string, string>> = {
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".webp": "image/webp",
  ".gif": "image/gif",
};

const ALL_MEDIA_EXTENSIONS = [...SAFE_IMAGE_FILE_EXTENSIONS, ".html"] as const;

export interface RoomRawImage {
  readonly name: string;
  readonly mimeType: string;
  readonly bytes: Uint8Array;
  readonly htmlRender?: GroupRoomHtmlRenderMeta | undefined;
}

export function fallbackRoomMediaRoot(): string {
  return NodePath.join(NodeOS.tmpdir(), "t3-group-rooms-media");
}

function safeSegment(raw: string): string {
  return raw.replace(/[^a-z0-9_-]+/gi, "_").slice(0, 80) || "room";
}

export function normalizeImageMimeType(
  mimeType: string | null | undefined,
  fileName?: string,
): string | null {
  const lowered = mimeType?.split(";")[0]?.trim().toLowerCase();
  if (lowered && Object.values(EXT_TO_MIME).includes(lowered)) {
    return lowered;
  }
  if (fileName) {
    const ext = NodePath.extname(fileName).toLowerCase();
    if (ext in EXT_TO_MIME) {
      return EXT_TO_MIME[ext] ?? null;
    }
  }
  return null;
}

export function normalizeRoomMediaMimeType(
  mimeType: string | null | undefined,
  fileName?: string,
): string | null {
  const lowered = mimeType?.split(";")[0]?.trim().toLowerCase();
  if (lowered === "text/html") return "text/html";
  if (fileName && NodePath.extname(fileName).toLowerCase() === ".html") {
    return "text/html";
  }
  return normalizeImageMimeType(mimeType, fileName);
}

export function saveRoomMediaFile(input: {
  readonly attachmentsDir: string;
  readonly roomId: string;
  readonly name: string;
  readonly mimeType: string;
  readonly bytes: Uint8Array;
  readonly id?: string;
  readonly htmlRender?: GroupRoomHtmlRenderMeta | undefined;
}): GroupRoomAttachment | null {
  const normalizedMime = normalizeRoomMediaMimeType(input.mimeType, input.name);
  if (!normalizedMime) return null;
  const maxBytes = normalizedMime === "text/html" ? ROOM_HTML_MAX_BYTES : ROOM_MEDIA_MAX_BYTES;
  if (input.bytes.byteLength === 0 || input.bytes.byteLength > maxBytes) {
    return null;
  }
  const id = input.id && SAFE_ID_RE.test(input.id) ? input.id : `rmed-${NodeCrypto.randomUUID()}`;
  const ext =
    normalizedMime === "text/html"
      ? ".html"
      : inferImageExtension({ mimeType: normalizedMime, fileName: input.name });
  const dir = NodePath.join(input.attachmentsDir, "group-rooms", safeSegment(input.roomId));
  NodeFS.mkdirSync(dir, { recursive: true });
  const filePath = NodePath.join(dir, `${id}${ext}`);
  NodeFS.writeFileSync(filePath, input.bytes);
  const safeName = (
    NodePath.basename(
      input.name || (normalizedMime === "text/html" ? "card.html" : "image"),
    ).trim() || `media${ext}`
  ).slice(0, 120);
  return {
    id,
    name: safeName,
    mimeType: normalizedMime,
    sizeBytes: input.bytes.byteLength,
    ...(input.htmlRender ? { htmlRender: input.htmlRender } : {}),
  };
}

export function readRoomMediaFile(input: {
  readonly attachmentsDir: string;
  readonly roomId: string;
  readonly attachmentId: string;
}): { readonly bytes: Uint8Array; readonly mimeType: string } | null {
  if (!SAFE_ID_RE.test(input.attachmentId)) return null;
  const dir = NodePath.join(input.attachmentsDir, "group-rooms", safeSegment(input.roomId));
  for (const ext of ALL_MEDIA_EXTENSIONS) {
    const candidate = NodePath.join(dir, `${input.attachmentId}${ext}`);
    if (NodeFS.existsSync(candidate)) {
      const stat = NodeFS.statSync(candidate);
      const maxBytes = ext === ".html" ? ROOM_HTML_MAX_BYTES : ROOM_MEDIA_MAX_BYTES;
      if (!stat.isFile() || stat.size === 0 || stat.size > maxBytes) return null;
      const bytes = new Uint8Array(NodeFS.readFileSync(candidate));
      const mimeType = ext === ".html" ? "text/html" : (EXT_TO_MIME[ext] ?? "image/png");
      return { bytes, mimeType };
    }
  }
  return null;
}

function resolveLocalImageFilePath(rawTarget: string): string | null {
  let target = rawTarget.trim();
  if (target.startsWith("<") && target.endsWith(">")) {
    target = target.slice(1, -1).trim();
  }
  if (/^https?:\/\//i.test(target) || target.startsWith("data:")) return null;
  if (target.startsWith("file://")) {
    try {
      target = NodeURL.fileURLToPath(target);
    } catch {
      return null;
    }
  }
  if (!NodePath.isAbsolute(target)) return null;
  const ext = NodePath.extname(target).toLowerCase();
  if (!(ext in EXT_TO_MIME)) return null;
  return target;
}

export function extractLocalImagesFromReply(input: {
  readonly text: string;
  readonly attachments?: ReadonlyArray<ChatAttachment> | undefined;
  readonly attachmentsDir?: string | null | undefined;
}): { readonly images: ReadonlyArray<RoomRawImage>; readonly cleanedText: string } {
  const images: Array<RoomRawImage> = [];
  const seenPaths = new Set<string>();

  if (input.attachmentsDir && input.attachments) {
    for (const att of input.attachments) {
      if (images.length >= ROOM_MEDIA_MAX_PER_MESSAGE) break;
      if (att.type !== "image") continue;
      const mime = normalizeImageMimeType(att.mimeType, att.name);
      if (!mime) continue;
      const resolved = resolveAttachmentPath({
        attachmentsDir: input.attachmentsDir,
        attachment: att,
      });
      if (!resolved || seenPaths.has(resolved) || !NodeFS.existsSync(resolved)) continue;
      try {
        const stat = NodeFS.statSync(resolved);
        if (!stat.isFile() || stat.size === 0 || stat.size > ROOM_MEDIA_MAX_BYTES) continue;
        seenPaths.add(resolved);
        images.push({
          name: att.name,
          mimeType: mime,
          bytes: new Uint8Array(NodeFS.readFileSync(resolved)),
        });
      } catch {
        continue;
      }
    }
  }

  const promotedRawMatches = new Set<string>();
  for (const match of input.text.matchAll(MARKDOWN_IMAGE_RE)) {
    if (images.length >= ROOM_MEDIA_MAX_PER_MESSAGE) break;
    const rawTarget = match[2];
    if (!rawTarget) continue;
    const localPath = resolveLocalImageFilePath(rawTarget);
    if (!localPath || seenPaths.has(localPath) || !NodeFS.existsSync(localPath)) continue;
    try {
      const stat = NodeFS.statSync(localPath);
      if (!stat.isFile() || stat.size === 0 || stat.size > ROOM_MEDIA_MAX_BYTES) continue;
      const ext = NodePath.extname(localPath).toLowerCase();
      const mime = EXT_TO_MIME[ext];
      if (!mime) continue;
      seenPaths.add(localPath);
      promotedRawMatches.add(match[0]);
      images.push({
        name: NodePath.basename(localPath),
        mimeType: mime,
        bytes: new Uint8Array(NodeFS.readFileSync(localPath)),
      });
    } catch {
      continue;
    }
  }

  let cleanedText = input.text;
  for (const rawMatch of promotedRawMatches) {
    cleanedText = cleanedText.replace(rawMatch, "").replace(/\n{3,}/g, "\n\n");
  }
  return {
    images,
    cleanedText: promotedRawMatches.size > 0 ? cleanedText.trim() : input.text,
  };
}

export function extractHtmlRendersFromTurnItems(input: {
  readonly turnItems: ReadonlyArray<OrchestrationV2TurnItem>;
  readonly matchingRunIds: ReadonlySet<string>;
  readonly attachmentsDir?: string | null | undefined;
}): ReadonlyArray<RoomRawImage> {
  if (!input.attachmentsDir) return [];
  const results: Array<RoomRawImage> = [];
  const seenAttachmentIds = new Set<string>();
  for (const item of input.turnItems) {
    if (results.length >= ROOM_MEDIA_MAX_PER_MESSAGE) break;
    if (item.type !== "dynamic_tool" || item.status !== "completed") continue;
    if (item.runId === null || !input.matchingRunIds.has(item.runId)) continue;
    const ref = htmlRenderFromToolItem(item);
    if (!ref || seenAttachmentIds.has(ref.attachmentId)) continue;
    const filePath = resolveAttachmentRelativePath({
      attachmentsDir: input.attachmentsDir,
      relativePath: `${ref.attachmentId}.html`,
    });
    if (!filePath || !NodeFS.existsSync(filePath)) continue;
    try {
      const stat = NodeFS.statSync(filePath);
      if (!stat.isFile() || stat.size === 0 || stat.size > ROOM_HTML_MAX_BYTES) continue;
      seenAttachmentIds.add(ref.attachmentId);
      results.push({
        name: `${ref.title.slice(0, 60).replace(/[^a-z0-9_-]+/gi, "-") || "card"}.html`,
        mimeType: "text/html",
        bytes: new Uint8Array(NodeFS.readFileSync(filePath)),
        htmlRender: {
          title: ref.title,
          height: ref.height,
          ...(ref.heights ? { heights: ref.heights } : {}),
        },
      });
    } catch {
      continue;
    }
  }
  return results;
}

export function materializeRoomHtmlForThread(input: {
  readonly attachmentsDir: string;
  readonly threadId: string;
  readonly attachment: GroupRoomAttachment;
  readonly bytes: Uint8Array;
}): HtmlRenderReference | null {
  if (input.bytes.byteLength === 0 || input.bytes.byteLength > ROOM_HTML_MAX_BYTES) {
    return null;
  }
  const attachmentId = createAttachmentId(input.threadId, "html");
  if (!attachmentId) return null;
  const filePath = resolveAttachmentRelativePath({
    attachmentsDir: input.attachmentsDir,
    relativePath: `${attachmentId}.html`,
  });
  if (!filePath) return null;
  NodeFS.mkdirSync(NodePath.dirname(filePath), { recursive: true });
  NodeFS.writeFileSync(filePath, input.bytes);
  const meta = input.attachment.htmlRender;
  return {
    attachmentId,
    title:
      (meta?.title ?? input.attachment.name.replace(/\.html$/i, ""))
        .trim()
        .slice(0, HTML_RENDER_MAX_TITLE_LENGTH) || "HTML",
    height: clampHtmlRenderHeight(meta?.height ?? 360),
    ...(meta?.heights ? { heights: meta.heights } : {}),
  };
}

export function materializeRoomImageForThread(input: {
  readonly attachmentsDir: string;
  readonly threadId: string;
  readonly attachment: GroupRoomAttachment;
  readonly bytes: Uint8Array;
}): ChatImageAttachment | null {
  const mime = normalizeImageMimeType(input.attachment.mimeType, input.attachment.name);
  if (!mime || input.bytes.byteLength === 0 || input.bytes.byteLength > ROOM_MEDIA_MAX_BYTES) {
    return null;
  }
  const ext = inferImageExtension({ mimeType: mime, fileName: input.attachment.name });
  const id = createAttachmentId(input.threadId, ext);
  if (!id) return null;
  const chatAttachment: ChatImageAttachment = {
    type: "image",
    id: ChatAttachmentId.make(id),
    name: input.attachment.name,
    mimeType: mime,
    sizeBytes: input.bytes.byteLength,
  };
  const destPath = resolveAttachmentPath({
    attachmentsDir: input.attachmentsDir,
    attachment: chatAttachment,
  });
  if (!destPath) return null;
  NodeFS.mkdirSync(NodePath.dirname(destPath), { recursive: true });
  NodeFS.writeFileSync(destPath, input.bytes);
  return chatAttachment;
}
