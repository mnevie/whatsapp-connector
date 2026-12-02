import crypto from "node:crypto";
import { EventEmitter } from "node:events";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { Readable } from "node:stream";
import { proto, type WASocket } from "@whiskeysockets/baileys";
import { SanitizedDiagnosticsSnapshotSchema, hasSevenOrMoreDigits } from "@mnevie/connector-kit/diagnostics";
import {
  createDirectoryAppPaths,
  createInMemoryLoginItemAdapter,
  createInMemorySecretStore,
  createNoopNotificationAdapter,
  createNoopTrayAdapter,
  createNoopUpdaterAdapter,
  ensureAppDirectories,
  getPlatformInfo,
  type PlatformAdapters,
} from "@mnevie/connector-kit/platform";
import { INGESTION_SCOPES } from "@mnevie/ingestion-protocol";
import { IngestionApiClientError } from "@mnevie/ingestion-client";
import { InMemoryIngestionMockServer } from "@mnevie/ingestion-client/testing";
import { afterEach, describe, expect, it, vi } from "vitest";
import { extractDownloadableMediaFromWAMessage } from "../src/mapper/wa-to-ingest.js";
import { resolveEventAttachments } from "../src/media/wa-attachment-uploader.js";
import { startWhatsAppConnectorService } from "../src/runtime/whatsapp-connector-service.js";
import { createBaileysWorkerController } from "../src/worker/baileys-worker.js";
import type { ParentPortLike, WorkerTransport } from "../src/worker/ipc-protocol.js";

const tempDirs: string[] = [];
const cleanups: Array<() => Promise<void> | void> = [];

function createTestAdapters(baseDir: string): PlatformAdapters {
  const paths = ensureAppDirectories(createDirectoryAppPaths(baseDir));
  return {
    info: getPlatformInfo(),
    paths,
    secretStore: createInMemorySecretStore(),
    tray: createNoopTrayAdapter(),
    loginItem: createInMemoryLoginItemAdapter(false),
    notifications: createNoopNotificationAdapter(),
    permissions: { getSettingsUrl: () => null, openSettings: async () => false },
    updater: createNoopUpdaterAdapter(),
    openExternalUrl: async () => {},
    acquireSingleInstanceLock: () => ({ acquired: true, release: () => {} }),
  };
}

function createPortPair(): { port: ParentPortLike; transport: WorkerTransport } {
  const toWorker = new EventEmitter();
  const toMain = new EventEmitter();
  const queuedToMain: unknown[] = [];
  let mainSubscribed = false;

  return {
    port: {
      postMessage: (msg) =>
        queueMicrotask(() => {
          if (!mainSubscribed) {
            queuedToMain.push(msg);
          } else {
            toMain.emit("message", msg);
          }
        }),
      on: (_ev, listener) => toWorker.on("message", listener),
      off: (_ev, listener) => toWorker.off("message", listener),
    },
    transport: {
      postMessage: (msg) => queueMicrotask(() => toWorker.emit("message", { data: msg })),
      onMessage: (listener) => {
        mainSubscribed = true;
        toMain.on("message", listener);
        while (queuedToMain.length > 0) {
          const buffered = queuedToMain.shift();
          queueMicrotask(() => listener(buffered));
        }
        return () => toMain.off("message", listener);
      },
      onExit: (listener) => {
        toMain.on("exit", listener);
        return () => toMain.off("exit", listener);
      },
      kill: () => true,
    },
  };
}

function makePngBytes(label: string): Buffer {
  return Buffer.concat([
    Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
    Buffer.from(label, "utf8"),
  ]);
}

function makePdfBytes(label: string): Buffer {
  return Buffer.from(`%PDF-1.7\n%${label}\n`, "utf8");
}

afterEach(async () => {
  while (cleanups.length > 0) {
    await Promise.resolve(cleanups.pop()!()).catch(() => {});
  }
  while (tempDirs.length > 0) {
    fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe("WhatsApp D15 Attachment Upload Pipeline", () => {
  it("keeps non-opted and excluded chats at 0 downloads/uploads, while uploading opted-in attachments across wrappers/edits with PUT headers-only and causal order", async () => {
    const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-d15-happy-"));
    tempDirs.push(baseDir);

    const optedJid = "15551112222@s.whatsapp.net";
    const nonOptedJid = "15553334444@s.whatsapp.net";
    const excludedJid = "120363099999999999@g.us";

    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_wa_d15_1",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [excludedJid],
      attachmentsEnabledConversationIds: [optedJid],
      status: "connected",
    });
    const bearer = ["test", "wa", "d15", "tok01"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_wa_d15_1",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const fixedNow = Date.parse("2026-12-01T16:00:00.000Z");
    const tsSec = Math.floor(fixedNow / 1000);
    const ev = new EventEmitter();
    const updateMediaMessage = vi.fn(async (m) => m);
    const downloadCalls: string[] = [];
    const mediaUploadGrantCalls: Array<Record<string, unknown>> = [];
    const putUploads: Array<{ url: string; hasAuthorization: boolean; headers: Record<string, string>; bytes: Buffer }> = [];

    const imgBytes = makePngBytes("img-one");
    const heicBytes = Buffer.from("heic-payload-bytes", "utf8");
    const pdfBytes = makePdfBytes("edited-doc");
    const stickerBytes = Buffer.from([0x52, 0x49, 0x46, 0x46, 0, 0, 0, 0, 0x57, 0x45, 0x42, 0x50]);

    let releaseSlowDownload!: () => void;
    const slowGate = new Promise<void>((resolve) => {
      releaseSlowDownload = resolve;
    });

    const { port, transport } = createPortPair();
    const controller = createBaileysWorkerController(port, {
      now: () => fixedNow,
      downloadMediaImpl: async (msg, _type, _opts, ctx) => {
        const id = msg.key?.id ?? "unknown";
        downloadCalls.push(id);
        if (id === "OPTED_SLOW_IMG") {
          await slowGate;
          // Simulate 404 reupload recovery before returning stream.
          await ctx!.reuploadRequest(msg);
          return Readable.from([imgBytes]);
        }
        if (id === "OPTED_HEIF_VIEWONCE") {
          return Readable.from([heicBytes]);
        }
        if (id === "OPTED_ORIG_DOC") {
          return Readable.from([pdfBytes]);
        }
        if (id === "OPTED_STICKER") {
          return Readable.from([stickerBytes]);
        }
        throw new Error(`Unexpected download for ${id}`);
      },
      socketFactory: () =>
        ({
          ev,
          user: { id: "15550001111@s.whatsapp.net", name: "Pat" },
          sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
          resyncAppState: vi.fn().mockResolvedValue(undefined),
          updateMediaMessage,
          end: vi.fn(),
          logout: vi.fn().mockResolvedValue(undefined),
        }) as unknown as WASocket,
    });

    const svc = await startWhatsAppConnectorService({
      adapters: createTestAdapters(baseDir),
      personalToken: bearer,
      baseUrl: "https://ingest.mnevie.test/v1",
      now: () => fixedNow,
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
      createWorkerTransport: () => transport,
      fetchImpl: async (input, init) => {
        const url = String(input);
        if (url.startsWith("https://storage.googleapis.test/upload/")) {
          const headersObj: Record<string, string> = {};
          const reqHeaders = new Headers(init?.headers);
          reqHeaders.forEach((v, k) => {
            headersObj[k.toLowerCase()] = v;
          });
          const rawBody = init?.body ? Buffer.from(init.body as Uint8Array) : Buffer.alloc(0);
          putUploads.push({
            url,
            hasAuthorization: reqHeaders.has("authorization"),
            headers: headersObj,
            bytes: rawBody,
          });
          return new Response("", { status: 200 });
        }
        if (url.endsWith("/v1/ingest/media-uploads") && init?.method === "POST") {
          const parsedBody = JSON.parse(String(init.body ?? "{}")) as Record<string, unknown>;
          mediaUploadGrantCalls.push(parsedBody);
          const ref = `med_test_${mediaUploadGrantCalls.length}`;
          return new Response(
            JSON.stringify({
              mediaRef: ref,
              uploadUrl: `https://storage.googleapis.test/upload/${ref}`,
              expiresAt: new Date(fixedNow + 600_000).toISOString(),
              headers: {
                "Content-Type": String(parsedBody.mimeType ?? "application/octet-stream"),
                "x-goog-content-length-range": `0,${String(parsedBody.sizeBytes ?? 0)}`,
              },
              maxBytes: 25 * 1024 * 1024,
            }),
            { status: 201, headers: { "Content-Type": "application/json" } },
          );
        }
        return await server.handleRequest(new Request(input, init));
      },
    });
    cleanups.push(async () => {
      await svc.stop();
      controller.dispose();
    });

    await svc.acceptRiskDisclosure();
    await svc.startBaileys();
    ev.emit("connection.update", { connection: "open" });

    // Non-opted chat + excluded chat MUST produce 0 downloads and 0 createMediaUpload calls.
    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: nonOptedJid, id: "NONOPT_IMG", fromMe: false },
          messageTimestamp: tsSec + 1,
          message: {
            imageMessage: {
              url: "https://mmg.whatsapp.net/nonopt",
              mediaKey: Buffer.alloc(32, 1),
              mimetype: "image/png",
              fileLength: imgBytes.byteLength,
              caption: "Non-opted caption",
            },
          },
        },
        {
          key: { remoteJid: excludedJid, id: "EXCL_IMG", fromMe: false },
          messageTimestamp: tsSec + 2,
          message: {
            imageMessage: {
              url: "https://mmg.whatsapp.net/excl",
              mediaKey: Buffer.alloc(32, 2),
              mimetype: "image/png",
              fileLength: imgBytes.byteLength,
            },
          },
        },
      ],
    });

    await vi.waitFor(() => {
      expect(
        svc.store!.peekHeadSpoolEvents(20).some((e) => e.sourceEventId === "NONOPT_IMG"),
      ).toBe(true);
    });
    expect(downloadCalls).toEqual([]);
    expect(mediaUploadGrantCalls).toEqual([]);

    // Opted-in chat: emit slow image message followed immediately by fast text message,
    // plus viewOnceV2 image/heif (missing fileName), stickerMessage (webp), and documentWithCaptionMessage edit.
    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: optedJid, id: "OPTED_SLOW_IMG", fromMe: false },
          messageTimestamp: tsSec + 3,
          message: {
            ephemeralMessage: {
              message: {
                imageMessage: {
                  directPath: "/v/t62/slow_img",
                  mediaKey: Buffer.alloc(32, 3),
                  mimetype: "image/png",
                  fileLength: imgBytes.byteLength,
                  caption: "Slow image",
                },
              },
            },
          },
        },
      ],
    });
    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: optedJid, id: "FAST_TEXT_AFTER_SLOW", fromMe: false },
          messageTimestamp: tsSec + 4,
          message: { conversation: "Must spool AFTER slow image" },
        },
      ],
    });

    // Fast text must wait behind slow image due to ingestChain causal ordering.
    await new Promise((r) => setTimeout(r, 40));
    expect(
      svc.store!.peekHeadSpoolEvents(50).some((e) => e.sourceEventId === "FAST_TEXT_AFTER_SLOW"),
    ).toBe(false);

    releaseSlowDownload();

    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: optedJid, id: "OPTED_HEIF_VIEWONCE", fromMe: false },
          messageTimestamp: tsSec + 5,
          message: {
            viewOnceMessageV2: {
              message: {
                imageMessage: {
                  url: "https://mmg.whatsapp.net/heif",
                  mediaKey: Buffer.alloc(32, 4),
                  mimetype: "image/heif; charset=utf-8",
                  fileLength: heicBytes.byteLength,
                },
              },
            },
          },
        },
        {
          key: { remoteJid: optedJid, id: "OPTED_STICKER", fromMe: false },
          messageTimestamp: tsSec + 6,
          message: {
            stickerMessage: {
              url: "https://mmg.whatsapp.net/sticker",
              mediaKey: Buffer.alloc(32, 5),
              mimetype: "image/webp",
              fileLength: stickerBytes.byteLength,
            },
          },
        },
      ],
    });

    ev.emit("messages.update", [
      {
        key: { remoteJid: optedJid, id: "OPTED_ORIG_DOC", fromMe: false },
        update: {
          messageTimestamp: tsSec + 7,
          message: {
            editedMessage: {
              message: {
                protocolMessage: {
                  key: { remoteJid: optedJid, id: "OPTED_ORIG_DOC", fromMe: false },
                  type: proto.Message.ProtocolMessage.Type.MESSAGE_EDIT,
                  timestampMs: (tsSec + 7) * 1000,
                  editedMessage: {
                    documentWithCaptionMessage: {
                      message: {
                        documentMessage: {
                          url: "https://mmg.whatsapp.net/doc_edit",
                          mediaKey: Buffer.alloc(32, 6),
                          mimetype: "application/pdf",
                          fileName: "updated.pdf",
                          fileLength: pdfBytes.byteLength,
                          caption: "Updated PDF",
                        },
                      },
                    },
                  },
                },
              },
            },
          },
        },
      },
    ]);

    await vi.waitFor(
      () => {
        const spooled = svc.store!.peekHeadSpoolEvents(100);
        expect(spooled.some((e) => e.kind === "message.edited")).toBe(true);
      },
      { timeout: 5_000 },
    );

    const drainRes = await svc.runtime!.drainNow();
    expect(drainRes.drained).toBeGreaterThanOrEqual(6);

    const stored = server.getStoredEvents("inst_wa_d15_1");
    const nonOptStored = stored.find((e) => e.sourceEventId === "NONOPT_IMG")?.event as
      | { message?: { attachments?: Array<Record<string, unknown>> } }
      | undefined;
    expect(nonOptStored?.message?.attachments?.[0]?.uploaded).toBe(false);
    expect(nonOptStored?.message?.attachments?.[0]?.mediaRef).toBeUndefined();
    expect(stored.some((e) => e.sourceEventId === "EXCL_IMG")).toBe(false);

    // Causal order preserved: OPTED_SLOW_IMG preceded FAST_TEXT_AFTER_SLOW.
    const slowIdx = stored.findIndex((e) => e.sourceEventId === "OPTED_SLOW_IMG");
    const fastIdx = stored.findIndex((e) => e.sourceEventId === "FAST_TEXT_AFTER_SLOW");
    expect(slowIdx).toBeGreaterThanOrEqual(0);
    expect(fastIdx).toBeGreaterThan(slowIdx);

    expect(updateMediaMessage).toHaveBeenCalledTimes(1);

    const slowEvent = stored[slowIdx]!.event as {
      message: { attachments: Array<Record<string, unknown>> };
    };
    expect(slowEvent.message.attachments[0]).toEqual({
      kind: "image",
      uploaded: true,
      mediaRef: "med_test_1",
      mimeType: "image/png",
      fileName: "image-OPTED_SLOW_IMG.png",
      sizeBytes: imgBytes.byteLength,
      sha256: crypto.createHash("sha256").update(imgBytes).digest("hex"),
    });

    const heifEvent = stored.find((e) => e.sourceEventId === "OPTED_HEIF_VIEWONCE")!.event as {
      message: { attachments: Array<Record<string, unknown>> };
    };
    expect(heifEvent.message.attachments[0]).toMatchObject({
      kind: "image",
      uploaded: true,
      mediaRef: "med_test_2",
      mimeType: "image/heic",
      fileName: "image-OPTED_HEIF_VIEWONCE.heic",
      sizeBytes: heicBytes.byteLength,
    });

    const stickerEvent = stored.find((e) => e.sourceEventId === "OPTED_STICKER")!.event as {
      message: { attachments: Array<Record<string, unknown>> };
    };
    expect(stickerEvent.message.attachments[0]).toMatchObject({
      kind: "sticker",
      uploaded: true,
      mediaRef: "med_test_3",
      mimeType: "image/webp",
      fileName: "sticker-OPTED_STICKER.webp",
      sizeBytes: stickerBytes.byteLength,
    });

    const editedEvent = stored.find((e) => e.event.kind === "message.edited")!.event as {
      message: { attachments: Array<Record<string, unknown>> };
    };
    expect(editedEvent.message.attachments[0]).toMatchObject({
      kind: "document",
      uploaded: true,
      mediaRef: "med_test_4",
      mimeType: "application/pdf",
      fileName: "updated.pdf",
      sizeBytes: pdfBytes.byteLength,
    });

    // Verify all signed PUT requests sent ONLY grant.headers and never Authorization.
    expect(putUploads).toHaveLength(4);
    for (const put of putUploads) {
      expect(put.hasAuthorization).toBe(false);
      expect(put.headers["x-goog-content-length-range"]).toBeDefined();
    }
  });

  it("enforces size-before-MIME, degrades 400/413/429/500/offline/stream-overflow/timeout to placeholders with zero PII, and handles 401/403/426", async () => {
    const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-d15-err-"));
    tempDirs.push(baseDir);

    const optedJid = "15557778888@s.whatsapp.net";
    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_wa_d15_err",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [optedJid],
      status: "connected",
    });
    const bearer = ["test", "wa", "d15", "err01"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_wa_d15_err",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const fixedNow = Date.parse("2026-12-01T17:00:00.000Z");
    const tsSec = Math.floor(fixedNow / 1000);
    const ev = new EventEmitter();
    const downloadCalls: string[] = [];
    const mediaUploadCalls: string[] = [];
    const reportedErrors: string[] = [];
    let mockUploadMode: "normal" | "429" | "500" | "400" | "offline" | "426" | "401" | "403_stale" =
      "normal";

    const validPng = makePngBytes("ok");
    const { port, transport } = createPortPair();
    const controller = createBaileysWorkerController(port, {
      now: () => fixedNow,
      downloadMediaImpl: async (msg) => {
        const id = msg.key?.id ?? "unknown";
        downloadCalls.push(id);
        if (id === "STREAM_OVERFLOW") {
          return Readable.from([Buffer.alloc(1024, 1), Buffer.alloc(26 * 1024 * 1024, 2)]);
        }
        if (id === "DOWNLOAD_TIMEOUT") {
          return new Readable({ read() {} });
        }
        return Readable.from([validPng]);
      },
      socketFactory: () =>
        ({
          ev,
          user: { id: "15550001111@s.whatsapp.net", name: "Pat" },
          sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
          resyncAppState: vi.fn().mockResolvedValue(undefined),
          updateMediaMessage: vi.fn(async (m) => m),
          end: vi.fn(),
          logout: vi.fn().mockResolvedValue(undefined),
        }) as unknown as WASocket,
    });

    const svc = await startWhatsAppConnectorService({
      adapters: createTestAdapters(baseDir),
      personalToken: bearer,
      baseUrl: "https://ingest.mnevie.test/v1",
      now: () => fixedNow,
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
      mediaDownloadTimeoutMs: 40,
      createWorkerTransport: () => transport,
      onError: (err) => {
        const code =
          err && typeof err === "object" && "code" in err
            ? String((err as { code?: unknown }).code)
            : String(err);
        reportedErrors.push(code);
      },
      fetchImpl: async (input, init) => {
        const url = String(input);
        if (url.endsWith("/v1/ingest/media-uploads") && init?.method === "POST") {
          const body = JSON.parse(String(init.body ?? "{}")) as { fileName?: string };
          mediaUploadCalls.push(body.fileName ?? "");
          if (mockUploadMode === "offline") {
            throw new TypeError("fetch failed ECONNREFUSED 127.0.0.1");
          }
          if (mockUploadMode === "429") {
            return new Response(
              JSON.stringify({ error: { code: "rate_limited", message: "Quota exceeded" } }),
              { status: 429, headers: { "Content-Type": "application/json", "Retry-After": "60" } },
            );
          }
          if (mockUploadMode === "500") {
            return new Response(
              JSON.stringify({ error: { code: "internal_error", message: "Server down" } }),
              { status: 500, headers: { "Content-Type": "application/json" } },
            );
          }
          if (mockUploadMode === "400") {
            return new Response(
              JSON.stringify({ error: { code: "invalid_schema", message: "Unopted" } }),
              { status: 400, headers: { "Content-Type": "application/json" } },
            );
          }
          if (mockUploadMode === "426") {
            return new Response(
              JSON.stringify({
                error: {
                  code: "connector_too_old",
                  message: "Upgrade required",
                  minClientVersion: "9.9.9",
                },
              }),
              { status: 426, headers: { "Content-Type": "application/json" } },
            );
          }
          if (mockUploadMode === "401") {
            return new Response(
              JSON.stringify({
                error: { code: "unauthenticated", message: "Expired token" },
              }),
              { status: 401, headers: { "Content-Type": "application/json" } },
            );
          }
          if (mockUploadMode === "403_stale") {
            return new Response(
              JSON.stringify({
                error: { code: "stale_generation", message: "Displaced" },
              }),
              { status: 403, headers: { "Content-Type": "application/json" } },
            );
          }
        }
        return await server.handleRequest(new Request(input, init));
      },
    });
    cleanups.push(async () => {
      await svc.stop();
      controller.dispose();
    });

    await svc.acceptRiskDisclosure();
    await svc.startBaileys();
    ev.emit("connection.update", { connection: "open" });

    // 1. Oversized unsupported MIME (>25 MiB video/mp4) MUST fail with payload_too_large BEFORE MIME check,
    //    never call downloadMedia or createMediaUpload, and degrade to placeholder.
    // 2. Stream overflow + download timeout degrade cleanly to placeholders without stalling ingestion.
    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: optedJid, id: "OVERSIZED_VID", fromMe: false },
          messageTimestamp: tsSec + 1,
          message: {
            videoMessage: {
              url: "https://mmg.whatsapp.net/vid",
              mediaKey: Buffer.alloc(32, 1),
              mimetype: "video/mp4",
              fileLength: 30 * 1024 * 1024,
              caption: "Too big video",
            },
          },
        },
        {
          key: { remoteJid: optedJid, id: "STREAM_OVERFLOW", fromMe: false },
          messageTimestamp: tsSec + 2,
          message: {
            imageMessage: {
              url: "https://mmg.whatsapp.net/overflow",
              mediaKey: Buffer.alloc(32, 2),
              mimetype: "image/png",
              fileLength: 500,
              caption: "Overflow stream",
            },
          },
        },
        {
          key: { remoteJid: optedJid, id: "DOWNLOAD_TIMEOUT", fromMe: false },
          messageTimestamp: tsSec + 3,
          message: {
            imageMessage: {
              url: "https://mmg.whatsapp.net/timeout",
              mediaKey: Buffer.alloc(32, 3),
              mimetype: "image/png",
              fileLength: 500,
              caption: "Timeout stream",
            },
          },
        },
      ],
    });

    await vi.waitFor(() => {
      expect(
        svc.store!.peekHeadSpoolEvents(20).some((e) => e.sourceEventId === "DOWNLOAD_TIMEOUT"),
      ).toBe(true);
    });
    expect(downloadCalls).not.toContain("OVERSIZED_VID");
    expect(mediaUploadCalls).toEqual([]);
    expect(reportedErrors).toContain("payload_too_large");
    expect(reportedErrors).toContain("wa_media_payload_too_large");
    expect(reportedErrors).toContain("wa_media_download_timeout");

    // 3. Server 400 / 429 / 500 / offline degrade cleanly to placeholder while spooling message text.
    for (const [mode, msgId] of [
      ["400", "ERR_400"],
      ["429", "ERR_429"],
      ["500", "ERR_500"],
      ["offline", "ERR_OFFLINE"],
    ] as const) {
      mockUploadMode = mode;
      ev.emit("messages.upsert", {
        type: "notify",
        messages: [
          {
            key: { remoteJid: optedJid, id: msgId, fromMe: false },
            messageTimestamp: tsSec + 10,
            message: {
              imageMessage: {
                url: "https://mmg.whatsapp.net/ok",
                mediaKey: Buffer.alloc(32, 4),
                mimetype: "image/png",
                fileLength: validPng.byteLength,
                caption: `Caption ${msgId}`,
              },
            },
          },
        ],
      });
      await vi.waitFor(() => {
        expect(svc.store!.peekHeadSpoolEvents(50).some((e) => e.sourceEventId === msgId)).toBe(
          true,
        );
      });
    }

    const spooledAfterServerErrors = svc.store!.peekHeadSpoolEvents(50);
    for (const msgId of ["OVERSIZED_VID", "STREAM_OVERFLOW", "DOWNLOAD_TIMEOUT", "ERR_400", "ERR_429", "ERR_500", "ERR_OFFLINE"]) {
      const row = spooledAfterServerErrors.find((e) => e.sourceEventId === msgId);
      expect(row, `Expected spooled row for ${msgId}`).toBeDefined();
      const parsed = JSON.parse(row!.payloadJson) as {
        message: { attachments: Array<Record<string, unknown>> };
      };
      expect(parsed.message.attachments[0]?.uploaded).toBe(false);
      expect(parsed.message.attachments[0]?.mediaRef).toBeUndefined();
    }

    // Diagnostics MUST contain zero JIDs, phones, or URLs.
    const diag = SanitizedDiagnosticsSnapshotSchema.parse(
      svc.runtime!.getDiagnosticsSnapshot("wa-desktop-1"),
    );
    const diagJson = JSON.stringify(diag);
    expect(diagJson).not.toContain(optedJid);
    expect(diagJson).not.toContain("mmg.whatsapp.net");
    expect(hasSevenOrMoreDigits(svc.getUiState().lastError ?? "")).toBe(false);

    // 4. 426 connector_too_old pauses ingestion (update_required) without wiping, still degrades attachment to placeholder.
    mockUploadMode = "426";
    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: optedJid, id: "ERR_426", fromMe: false },
          messageTimestamp: tsSec + 20,
          message: {
            imageMessage: {
              url: "https://mmg.whatsapp.net/426",
              mediaKey: Buffer.alloc(32, 5),
              mimetype: "image/png",
              fileLength: validPng.byteLength,
            },
          },
        },
      ],
    });
    await vi.waitFor(() => {
      expect(svc.runtime!.updateGate.isIngestionPaused()).toBe(true);
      expect(svc.store!.peekHeadSpoolEvents(50).some((e) => e.sourceEventId === "ERR_426")).toBe(
        true,
      );
    });
    expect(svc.runtime!.isWiped()).toBe(false);

    // Clear update gate for 401 & 403 tests by creating a fresh service instance.
    await svc.stop();
    controller.dispose();

    const baseDir2 = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-d15-auth-"));
    tempDirs.push(baseDir2);
    const ev2 = new EventEmitter();
    const { port: port2, transport: transport2 } = createPortPair();
    const controller2 = createBaileysWorkerController(port2, {
      now: () => fixedNow,
      downloadMediaImpl: async () => Readable.from([validPng]),
      socketFactory: () =>
        ({
          ev: ev2,
          user: { id: "15550001111@s.whatsapp.net", name: "Pat" },
          sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
          resyncAppState: vi.fn().mockResolvedValue(undefined),
          updateMediaMessage: vi.fn(async (m) => m),
          end: vi.fn(),
          logout: vi.fn().mockResolvedValue(undefined),
        }) as unknown as WASocket,
    });

    const wipedReasons: Array<{ reason: string; takeover: boolean }> = [];
    let force401Once = true;
    const svc2 = await startWhatsAppConnectorService({
      adapters: createTestAdapters(baseDir2),
      personalToken: bearer,
      baseUrl: "https://ingest.mnevie.test/v1",
      now: () => fixedNow,
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
      createWorkerTransport: () => transport2,
      onWiped: (p) => wipedReasons.push(p),
      fetchImpl: async (input, init) => {
        const url = String(input);
        if (url.endsWith("/v1/ingest/media-uploads") && init?.method === "POST") {
          if (force401Once) {
            force401Once = false;
            return new Response(
              JSON.stringify({ error: { code: "unauthenticated", message: "Expired" } }),
              { status: 401, headers: { "Content-Type": "application/json" } },
            );
          }
          return new Response(
            JSON.stringify({ error: { code: "stale_generation", message: "Takeover" } }),
            { status: 403, headers: { "Content-Type": "application/json" } },
          );
        }
        return await server.handleRequest(new Request(input, init));
      },
    });
    cleanups.push(async () => {
      await svc2.stop();
      controller2.dispose();
    });

    await svc2.acceptRiskDisclosure();
    await svc2.startBaileys();
    ev2.emit("connection.update", { connection: "open" });

    // 401 on PersonalTokenProvider transitions to requires_reconnect (authPaused) and degrades attachment to placeholder.
    ev2.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: optedJid, id: "ERR_401", fromMe: false },
          messageTimestamp: tsSec + 30,
          message: {
            imageMessage: {
              url: "https://mmg.whatsapp.net/401",
              mediaKey: Buffer.alloc(32, 6),
              mimetype: "image/png",
              fileLength: validPng.byteLength,
              caption: "Spools even on 401",
            },
          },
        },
      ],
    });
    await vi.waitFor(() => {
      expect(svc2.runtime!.isAuthPaused()).toBe(true);
      expect(svc2.store!.peekHeadSpoolEvents(20).some((e) => e.sourceEventId === "ERR_401")).toBe(
        true,
      );
    });

    // Resume auth, then trigger 403 stale_generation from media-uploads -> wipes cleanly and aborts enqueueing.
    await svc2.runtime!.resumeAfterReconnect();
    ev2.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: optedJid, id: "ERR_403_STALE", fromMe: false },
          messageTimestamp: tsSec + 31,
          message: {
            imageMessage: {
              url: "https://mmg.whatsapp.net/403",
              mediaKey: Buffer.alloc(32, 7),
              mimetype: "image/png",
              fileLength: validPng.byteLength,
            },
          },
        },
      ],
    });
    await vi.waitFor(() => {
      expect(svc2.runtime!.isWiped()).toBe(true);
    });
    expect(wipedReasons).toEqual([
      expect.objectContaining({ reason: "stale_generation", takeover: true }),
    ]);
    expect(svc2.getUiState().lastError).toBe("Active on another computer");
  });

  it("retries once on 401 retry_once and degrades GCS PUT 403 cleanly to placeholder", async () => {
    const pngBytes = makePngBytes("retry-test");
    const waMsg = {
      key: { remoteJid: "15551112222@s.whatsapp.net", id: "RETRY_1", fromMe: false },
      messageTimestamp: 1_764_600_000,
      message: {
        imageMessage: {
          url: "https://mmg.whatsapp.net/retry",
          mediaKey: Buffer.alloc(32, 8),
          mimetype: "image/png",
          fileLength: pngBytes.byteLength,
        },
      },
    };
    const descriptors = extractDownloadableMediaFromWAMessage(waMsg);
    const baseEvent = {
      sourceEventId: "RETRY_1",
      kind: "message.created" as const,
      occurredAt: new Date(1_764_600_000 * 1000).toISOString(),
      mode: "live" as const,
      conversation: { externalId: "15551112222@s.whatsapp.net", type: "direct" as const },
      direction: "inbound" as const,
      sender: {
        externalId: "15551112222@s.whatsapp.net",
        identifiers: [{ type: "phone_e164" as const, value: "+15551112222" }],
      },
      message: {
        transport: "whatsapp" as const,
        contentType: "image" as const,
        attachments: [
          { kind: "image" as const, uploaded: false as const, mimeType: "image/png", sizeBytes: pngBytes.byteLength },
        ],
      },
    };

    let attempt = 0;
    const retryRes = await resolveEventAttachments([baseEvent], descriptors, {
      isMapperAttachmentsEnabled: () => true,
      getCachedPolicy: () => null,
      shouldAllowDownloads: () => true,
      isRuntimeHalted: () => false,
      downloadMedia: async () => new Uint8Array(pngBytes),
      client: {
        createMediaUpload: async () => {
          attempt += 1;
          if (attempt === 1) {
            throw new IngestionApiClientError({
              status: 401,
              code: "unauthenticated",
              message: "Access token expired",
            });
          }
          return {
            mediaRef: "med_retry_ok",
            uploadUrl: "https://storage.googleapis.test/upload/retry",
            expiresAt: new Date(Date.now() + 60_000).toISOString(),
            headers: { "Content-Type": "image/png" },
            maxBytes: 25 * 1024 * 1024,
          };
        },
      },
      handleApiError: async () => ({ handled: true, action: "retry_once" }),
      fetchImpl: async () => new Response("", { status: 200 }),
    });

    expect(attempt).toBe(2);
    expect(retryRes.aborted).toBe(false);
    const retryEvt = retryRes.events[0] as typeof baseEvent;
    expect(retryEvt.message.attachments[0]).toMatchObject({
      uploaded: true,
      mediaRef: "med_retry_ok",
    });

    const gcsErrCodes: string[] = [];
    const gcsFailRes = await resolveEventAttachments([baseEvent], descriptors, {
      isMapperAttachmentsEnabled: () => true,
      getCachedPolicy: () => null,
      shouldAllowDownloads: () => true,
      isRuntimeHalted: () => false,
      downloadMedia: async () => new Uint8Array(pngBytes),
      client: {
        createMediaUpload: async () => ({
          mediaRef: "med_gcs_fail",
          uploadUrl: "https://storage.googleapis.test/upload/gcs-fail",
          expiresAt: new Date(Date.now() + 60_000).toISOString(),
          headers: { "Content-Type": "image/png" },
          maxBytes: 25 * 1024 * 1024,
        }),
      },
      handleApiError: async () => ({ handled: false }),
      onAttachmentError: (code) => gcsErrCodes.push(code),
      fetchImpl: async () => new Response("Forbidden", { status: 403 }),
    });
    expect(gcsErrCodes).toEqual(["gcs_upload_failed"]);
    const gcsFailEvt = gcsFailRes.events[0] as typeof baseEvent;
    expect(gcsFailEvt.message.attachments[0]).toMatchObject({ uploaded: false });
    expect((gcsFailEvt.message.attachments[0] as Record<string, unknown>).mediaRef).toBeUndefined();
  });
});
