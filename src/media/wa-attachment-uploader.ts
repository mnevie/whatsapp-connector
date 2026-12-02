import { sanitizeErrorCode } from "@mnevie/connector-kit/diagnostics";
import {
  ALLOWED_MEDIA_MIME_TYPES,
  DEFAULT_MAX_ATTACHMENT_BYTES,
  isConversationAttachmentsEnabled,
  normalizeMediaMimeType,
  uploadAttachmentMedia,
} from "@mnevie/connector-kit/media";
import type { ErrorReactionResult } from "@mnevie/connector-kit/runtime";
import { IngestionApiClientError, type IngestionClient } from "@mnevie/ingestion-client";
import type {
  IngestEvent,
  InstallationPolicyResponse,
  MessageAttachment,
} from "@mnevie/ingestion-protocol";
import type { WAMessage } from "@whiskeysockets/baileys";
import {
  synthesizeAttachmentFileName,
  type DownloadableMediaDescriptor,
} from "../mapper/wa-to-ingest.js";

const ALLOWED_MEDIA_MIME_SET = new Set<string>(ALLOWED_MEDIA_MIME_TYPES);
const HEIC_BRANDS = new Set(["heic", "heix", "hevc", "hevx", "mif1", "msf1"]);

export function detectSupportedMimeTypeFromBytes(bytes: Uint8Array): string | undefined {
  if (bytes.byteLength >= 5) {
    // %PDF-
    if (
      bytes[0] === 0x25 &&
      bytes[1] === 0x50 &&
      bytes[2] === 0x44 &&
      bytes[3] === 0x46 &&
      bytes[4] === 0x2d
    ) {
      return "application/pdf";
    }
  }
  if (bytes.byteLength >= 8) {
    // PNG magic bytes: 89 50 4E 47 0D 0A 1A 0A
    if (
      bytes[0] === 0x89 &&
      bytes[1] === 0x50 &&
      bytes[2] === 0x4e &&
      bytes[3] === 0x47 &&
      bytes[4] === 0x0d &&
      bytes[5] === 0x0a &&
      bytes[6] === 0x1a &&
      bytes[7] === 0x0a
    ) {
      return "image/png";
    }
  }
  if (bytes.byteLength >= 3) {
    // JPEG magic bytes: FF D8 FF
    if (bytes[0] === 0xff && bytes[1] === 0xd8 && bytes[2] === 0xff) {
      return "image/jpeg";
    }
  }
  if (bytes.byteLength >= 12) {
    // WEBP: RIFF....WEBP
    const riff = String.fromCharCode(bytes[0]!, bytes[1]!, bytes[2]!, bytes[3]!);
    const webp = String.fromCharCode(bytes[8]!, bytes[9]!, bytes[10]!, bytes[11]!);
    if (riff === "RIFF" && webp === "WEBP") {
      return "image/webp";
    }
    // ISO BMFF HEIC/HEIF: ....ftyp<brand>
    const ftyp = String.fromCharCode(bytes[4]!, bytes[5]!, bytes[6]!, bytes[7]!);
    if (ftyp === "ftyp") {
      const brand = String.fromCharCode(bytes[8]!, bytes[9]!, bytes[10]!, bytes[11]!).toLowerCase();
      if (HEIC_BRANDS.has(brand)) {
        return "image/heic";
      }
    }
  }
  if (bytes.byteLength >= 15) {
    const prefix = Buffer.from(bytes.subarray(0, Math.min(bytes.byteLength, 256)))
      .toString("utf8")
      .trimStart();
    if (prefix.startsWith("BEGIN:VCALENDAR")) {
      return "text/calendar";
    }
  }
  return undefined;
}

function withReplacedAttachments(
  event: Extract<IngestEvent, { kind: "message.created" | "message.edited" }>,
  attachments: MessageAttachment[],
): IngestEvent {
  if (event.kind === "message.created") {
    return {
      ...event,
      message: {
        ...event.message,
        attachments,
      },
    };
  }
  return {
    ...event,
    message: {
      ...event.message,
      attachments,
    },
  };
}

function toSanitizedPlaceholder(att: MessageAttachment): MessageAttachment {
  return {
    kind: att.kind,
    uploaded: false,
    ...(att.mimeType ? { mimeType: att.mimeType } : {}),
    ...(att.fileName ? { fileName: att.fileName } : {}),
    ...(att.sizeBytes !== undefined ? { sizeBytes: att.sizeBytes } : {}),
  };
}

function isAuthOrUpgradeApiError(err: unknown): err is IngestionApiClientError {
  return (
    err instanceof IngestionApiClientError &&
    (err.status === 401 || err.status === 403 || err.status === 426)
  );
}

export interface ResolveEventAttachmentsDeps {
  isMapperAttachmentsEnabled: (conversationExternalId: string) => boolean;
  getCachedPolicy: () => InstallationPolicyResponse | null;
  shouldAllowDownloads: () => boolean;
  isRuntimeHalted: () => boolean;
  downloadMedia: (
    message: WAMessage,
    options: { maxBytes: number; timeoutMs?: number },
  ) => Promise<Uint8Array>;
  client: Pick<IngestionClient, "createMediaUpload">;
  handleApiError: (err: unknown) => Promise<ErrorReactionResult>;
  onAttachmentError?: (errorCode: string) => void;
  fetchImpl?: typeof fetch;
  now?: () => number;
  downloadTimeoutMs?: number;
}

export interface ResolveEventAttachmentsResult {
  events: IngestEvent[];
  aborted: boolean;
}

function makeDescriptorKey(
  eventKind: "message.created" | "message.edited",
  conversationExternalId: string,
  targetSourceEventId: string,
): string {
  return `${eventKind}:${conversationExternalId}:${targetSourceEventId}`;
}

export async function resolveEventAttachments(
  events: readonly IngestEvent[],
  descriptors: readonly DownloadableMediaDescriptor[],
  deps: ResolveEventAttachmentsDeps,
): Promise<ResolveEventAttachmentsResult> {
  if (events.length === 0) {
    return { events: [], aborted: false };
  }

  const descriptorQueueByKey = new Map<string, DownloadableMediaDescriptor[][]>();
  for (const desc of descriptors) {
    const key = makeDescriptorKey(
      desc.eventKind,
      desc.conversationExternalId,
      desc.targetSourceEventId,
    );
    let queue = descriptorQueueByKey.get(key);
    if (!queue) {
      queue = [];
      descriptorQueueByKey.set(key, queue);
    }
    let group = queue[queue.length - 1];
    if (!group || group.some((existing) => existing.attachmentIndex === desc.attachmentIndex)) {
      group = [];
      queue.push(group);
    }
    group.push(desc);
  }

  const resolvedEvents: IngestEvent[] = [];

  for (const event of events) {
    if (deps.isRuntimeHalted()) {
      return { events: resolvedEvents, aborted: true };
    }

    if (event.kind !== "message.created" && event.kind !== "message.edited") {
      resolvedEvents.push(event);
      continue;
    }

    const rawAttachments = event.message.attachments;
    if (!rawAttachments || rawAttachments.length === 0) {
      resolvedEvents.push(event);
      continue;
    }

    const convId = event.conversation.externalId;
    const targetId =
      event.kind === "message.edited" ? event.targetSourceEventId : event.sourceEventId;
    const key = makeDescriptorKey(event.kind, convId, targetId);
    const eventDescriptors = descriptorQueueByKey.get(key)?.shift() ?? [];

    const cachedPolicy = deps.getCachedPolicy();
    const optedIn =
      deps.shouldAllowDownloads() &&
      deps.isMapperAttachmentsEnabled(convId) &&
      (!cachedPolicy || isConversationAttachmentsEnabled(cachedPolicy, convId));

    if (!optedIn) {
      resolvedEvents.push(
        withReplacedAttachments(event, rawAttachments.map(toSanitizedPlaceholder)),
      );
      continue;
    }

    const maxBytes = cachedPolicy?.limits.maxAttachmentBytes ?? DEFAULT_MAX_ATTACHMENT_BYTES;
    const nextAttachments: MessageAttachment[] = [];

    for (let idx = 0; idx < rawAttachments.length; idx += 1) {
      const placeholder = toSanitizedPlaceholder(rawAttachments[idx]!);
      if (deps.isRuntimeHalted()) {
        return { events: resolvedEvents, aborted: true };
      }

      const descriptor = eventDescriptors.find((d) => d.attachmentIndex === idx);
      if (
        !deps.shouldAllowDownloads() ||
        !descriptor ||
        !descriptor.hasMediaKeys ||
        !descriptor.downloadableMessage
      ) {
        nextAttachments.push(placeholder);
        continue;
      }

      // 1. Enforce sizeBytes <= maxBytes BEFORE MIME allowlist check (D15 / T12).
      if (descriptor.sizeBytes !== undefined) {
        if (descriptor.sizeBytes <= 0) {
          deps.onAttachmentError?.("empty_file");
          nextAttachments.push(placeholder);
          continue;
        }
        if (descriptor.sizeBytes > maxBytes) {
          deps.onAttachmentError?.("payload_too_large");
          nextAttachments.push(placeholder);
          continue;
        }
      }

      // 2. Pre-flight MIME allowlist after size check so unsupported types (e.g. video/mp4)
      //    are never downloaded needlessly from WhatsApp CDN.
      let preNormalizedMime: string | undefined;
      if (descriptor.mimeType) {
        preNormalizedMime = normalizeMediaMimeType(descriptor.mimeType);
        if (!ALLOWED_MEDIA_MIME_SET.has(preNormalizedMime)) {
          deps.onAttachmentError?.("unsupported_mime_type");
          nextAttachments.push(placeholder);
          continue;
        }
      }

      // 3. Stream-download encrypted media bytes inside Baileys worker with bounded maxBytes & timeout.
      let bytes: Uint8Array;
      try {
        bytes = await deps.downloadMedia(descriptor.downloadableMessage, {
          maxBytes,
          timeoutMs: deps.downloadTimeoutMs ?? 30_000,
        });
      } catch (err) {
        deps.onAttachmentError?.(sanitizeErrorCode(err));
        nextAttachments.push(placeholder);
        continue;
      }

      if (deps.isRuntimeHalted()) {
        return { events: resolvedEvents, aborted: true };
      }

      // 4. Re-check actual downloaded size BEFORE MIME allowlist check.
      if (bytes.byteLength <= 0) {
        deps.onAttachmentError?.("empty_file");
        nextAttachments.push(placeholder);
        continue;
      }
      if (bytes.byteLength > maxBytes) {
        deps.onAttachmentError?.("payload_too_large");
        nextAttachments.push(placeholder);
        continue;
      }

      const effectiveMime = preNormalizedMime ?? detectSupportedMimeTypeFromBytes(bytes);
      if (!effectiveMime || !ALLOWED_MEDIA_MIME_SET.has(effectiveMime)) {
        deps.onAttachmentError?.("unsupported_mime_type");
        nextAttachments.push(placeholder);
        continue;
      }

      const fileName = synthesizeAttachmentFileName({
        kind: descriptor.kind,
        mimeType: effectiveMime,
        messageId: descriptor.targetSourceEventId,
        rawFileName: descriptor.fileName,
      });

      const attemptUpload = async (): Promise<MessageAttachment> =>
        await uploadAttachmentMedia({
          client: deps.client,
          conversationExternalId: convId,
          kind: descriptor.kind,
          fileName,
          mimeType: effectiveMime,
          bytes,
          ...(cachedPolicy ? { policy: cachedPolicy } : {}),
          maxAttachmentBytes: maxBytes,
          fetchImpl: deps.fetchImpl,
          now: deps.now,
        });

      try {
        const uploaded = await attemptUpload();
        nextAttachments.push(uploaded);
      } catch (err) {
        if (isAuthOrUpgradeApiError(err)) {
          const reaction = await deps.handleApiError(err);
          if (deps.isRuntimeHalted()) {
            return { events: resolvedEvents, aborted: true };
          }
          if (reaction.handled && reaction.action === "retry_once" && deps.shouldAllowDownloads()) {
            try {
              const retried = await attemptUpload();
              nextAttachments.push(retried);
              continue;
            } catch (retryErr) {
              if (isAuthOrUpgradeApiError(retryErr)) {
                await deps.handleApiError(retryErr);
                if (deps.isRuntimeHalted()) {
                  return { events: resolvedEvents, aborted: true };
                }
              }
              deps.onAttachmentError?.(sanitizeErrorCode(retryErr));
              nextAttachments.push(placeholder);
              continue;
            }
          }
          deps.onAttachmentError?.(sanitizeErrorCode(err));
          nextAttachments.push(placeholder);
          continue;
        }

        deps.onAttachmentError?.(sanitizeErrorCode(err));
        nextAttachments.push(placeholder);
      }
    }

    resolvedEvents.push(withReplacedAttachments(event, nextAttachments));
  }

  return { events: resolvedEvents, aborted: false };
}
