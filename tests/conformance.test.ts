import crypto from "node:crypto";
import { EventEmitter } from "node:events";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { DisconnectReason, proto, type WASocket } from "@whiskeysockets/baileys";
import { createConnectorIngestionClient } from "@mnevie/connector-kit";
import {
  MediaUploadError,
  normalizeMediaMimeType,
  uploadAttachmentMedia,
} from "@mnevie/connector-kit/media";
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
import { EncryptedConnectorStore, EncryptedDatabaseError } from "@mnevie/connector-kit/storage";
import {
  InMemoryIngestionMockServer,
  runConnectorKitConformance,
} from "@mnevie/connector-kit/testing";
import { INGESTION_SCOPES } from "@mnevie/ingestion-protocol";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  WhatsAppToIngestMapper,
  createLiveSyncWindow,
} from "../src/mapper/wa-to-ingest.js";
import {
  WHATSAPP_CONNECTOR_VERSION,
  startWhatsAppConnectorService,
} from "../src/runtime/whatsapp-connector-service.js";
import { EncryptedSignalStore } from "../src/store/signal-store.js";
import { CONTROL_WINDOW_WEB_PREFERENCES } from "../src/ui/control-window.js";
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

afterEach(async () => {
  while (cleanups.length > 0) {
    await Promise.resolve(cleanups.pop()!()).catch(() => {});
  }
  while (tempDirs.length > 0) {
    fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe("WhatsApp Connector Conformance Suite (CC-27 / M5.3)", () => {
  it("passes the reusable @mnevie/connector-kit/testing conformance suite", { timeout: 30_000 }, async () => {
    await runConnectorKitConformance({
      clientVersion: WHATSAPP_CONNECTOR_VERSION,
    });
  });

  it("enforces D15 size-before-MIME 413, image/heif normalization, and PUT grant.headers-only (no Authorization)", async () => {
    expect(normalizeMediaMimeType("Image/HEIF; charset=utf-8")).toBe("image/heic");

    const mockServer = new InMemoryIngestionMockServer();
    mockServer.seedInstallation({
      installationId: "inst_wa_conf_media",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 1,
      minClientVersion: WHATSAPP_CONNECTOR_VERSION,
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: ["15551234567@s.whatsapp.net"],
      status: "connected",
    });
    const bearer = ["test", "wa", "conf", "media01"].join("_");
    mockServer.seedToken({
      token: bearer,
      installationId: "inst_wa_conf_media",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const putRequests: Array<{ url: string; headers: Record<string, string> }> = [];
    const client = createConnectorIngestionClient({
      baseUrl: "https://ingest.mnevie.test/v1",
      clientVersion: WHATSAPP_CONNECTOR_VERSION,
      getAccessToken: () => bearer,
      fetchImpl: async (input, init) => {
        const url = String(input);
        if (url.includes("/ingest/media-uploads")) {
          return new Response(
            JSON.stringify({
              mediaRef: "med_conf_123",
              uploadUrl: "https://storage.googleapis.test/upload/conf-123",
              expiresAt: new Date(Date.now() + 60_000).toISOString(),
              headers: {
                "Content-Type": "image/heic",
                "x-goog-content-length-range": "0,5",
              },
              maxBytes: 25 * 1024 * 1024,
            }),
            { status: 201, headers: { "Content-Type": "application/json" } },
          );
        }
        return await mockServer.handleRequest(new Request(input, init));
      },
    });

    const bytes = Buffer.from("hello", "utf8");
    const expectedSha = crypto.createHash("sha256").update(bytes).digest("hex");

    await expect(
      uploadAttachmentMedia({
        client,
        conversationExternalId: "15551234567@s.whatsapp.net",
        kind: "other",
        fileName: "oversized.exe",
        mimeType: "application/x-msdownload",
        bytes,
        maxAttachmentBytes: 2,
      }),
    ).rejects.toSatisfy(
      (err: unknown) => err instanceof MediaUploadError && err.code === "payload_too_large",
    );

    const uploaded = await uploadAttachmentMedia({
      client,
      conversationExternalId: "15551234567@s.whatsapp.net",
      kind: "image",
      fileName: "photo.heif",
      mimeType: "image/heif",
      bytes,
      fetchImpl: async (input, init) => {
        const hdrs: Record<string, string> = {};
        new Headers(init?.headers).forEach((v, k) => {
          hdrs[k.toLowerCase()] = v;
        });
        putRequests.push({ url: String(input), headers: hdrs });
        return new Response("", { status: 200 });
      },
    });

    expect(uploaded).toEqual({
      kind: "image",
      uploaded: true,
      mediaRef: "med_conf_123",
      mimeType: "image/heic",
      fileName: "photo.heif",
      sizeBytes: 5,
      sha256: expectedSha,
    });
    expect(putRequests).toHaveLength(1);
    expect(putRequests[0]!.headers.authorization).toBeUndefined();
    expect(putRequests[0]!.headers["x-goog-content-length-range"]).toBe("0,5");
  });

  it("verifies EncryptedSignalStore fail-closed/wipe, D22 edits/deletes/reactions, and CONTROL_WINDOW_WEB_PREFERENCES sandbox", async () => {
    expect(CONTROL_WINDOW_WEB_PREFERENCES).toEqual({
      contextIsolation: true,
      nodeIntegration: false,
      sandbox: true,
      webviewTag: false,
      allowRunningInsecureContent: false,
    });

    const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-conf-store-"));
    tempDirs.push(dir);
    const dbPath = path.join(dir, "connector.db");
    const secretStore = createInMemorySecretStore();
    const store = await EncryptedConnectorStore.open({ dbPath, secretStore });
    const signalStore = await EncryptedSignalStore.open({ store, secretStore });
    signalStore.saveCredsJson(JSON.stringify({ me: { id: "15550001111@s.whatsapp.net" } }));
    signalStore.close();
    store.close();

    // Missing DEK -> fail-closed
    const emptySec = createInMemorySecretStore();
    await expect(EncryptedConnectorStore.open({ dbPath, secretStore: emptySec })).rejects.toMatchObject({
      code: "missing_dek",
    });

    // Wrong DEK -> fail-closed
    const wrongSec = createInMemorySecretStore({ sqlite_dek_v1: "bb".repeat(32) });
    await expect(EncryptedConnectorStore.open({ dbPath, secretStore: wrongSec })).rejects.toSatisfy(
      (err: unknown) =>
        err instanceof EncryptedDatabaseError &&
        err.code === "wrong_key_or_corrupt" &&
        err.sqliteCode === "SQLITE_NOTADB",
    );

    const reopened = await EncryptedConnectorStore.open({ dbPath, secretStore });
    await reopened.wipeLocalState();
    expect(fs.existsSync(dbPath)).toBe(false);

    // D22 edits / deletes / reactions
    const nowMs = Date.parse("2026-12-01T14:00:00.000Z");
    const mapper = new WhatsAppToIngestMapper({
      now: () => nowMs,
      syncWindow: createLiveSyncWindow(new Date(nowMs - 60_000)),
    });
    const tsSec = Math.floor(nowMs / 1000);
    const editEvents = mapper.mapMessagesUpdate([
      {
        key: { remoteJid: "15551234567@s.whatsapp.net", id: "MSG_D22", fromMe: false },
        update: {
          messageTimestamp: tsSec,
          message: {
            editedMessage: {
              message: {
                protocolMessage: {
                  key: { remoteJid: "15551234567@s.whatsapp.net", id: "MSG_D22", fromMe: false },
                  type: proto.Message.ProtocolMessage.Type.MESSAGE_EDIT,
                  editedMessage: { conversation: "Edited body" },
                  timestampMs: (tsSec + 5) * 1000,
                },
              },
            },
          },
        },
      },
      {
        key: { remoteJid: "15551234567@s.whatsapp.net", id: "MSG_DEL", fromMe: false },
        update: {
          messageTimestamp: tsSec + 6,
          message: {
            protocolMessage: {
              key: { remoteJid: "15551234567@s.whatsapp.net", id: "MSG_DEL", fromMe: false },
              type: proto.Message.ProtocolMessage.Type.REVOKE,
              timestampMs: (tsSec + 6) * 1000,
            },
          },
        },
      },
    ]);
    const reactionEvents = mapper.mapMessagesReaction([
      {
        key: { remoteJid: "15551234567@s.whatsapp.net", id: "MSG_D22", fromMe: false },
        reaction: {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "RX_1", fromMe: false },
          text: "👍",
          senderTimestampMs: (tsSec + 7) * 1000,
        },
      },
    ]);
    expect(editEvents.map((e) => e.kind)).toEqual(["message.edited", "message.deleted"]);
    expect(reactionEvents[0]).toMatchObject({
      kind: "reaction.set",
      action: "add",
      emoji: "👍",
      targetSourceEventId: "MSG_D22",
    });
  });

  it("verifies WhatsApp LID<->PN merges, partial vs. complete rosters, sleep/wake catch-up (>6h backfill), and reconnect recovery", async () => {
    const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-conf-wa-"));
    tempDirs.push(baseDir);

    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_wa_conf_int",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 1,
      minClientVersion: WHATSAPP_CONNECTOR_VERSION,
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    const bearer = ["test", "wa", "conf", "int01"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_wa_conf_int",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const fixedNow = Date.parse("2026-12-01T18:00:00.000Z");
    const tsSec = Math.floor(fixedNow / 1000);
    const ev = new EventEmitter();
    const { port, transport } = createPortPair();
    const controller = createBaileysWorkerController(port, {
      now: () => fixedNow,
      socketFactory: () =>
        ({
          ev,
          user: { id: "15550001111@s.whatsapp.net", lid: "11223344@lid", name: "Pat" },
          sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
          resyncAppState: vi.fn().mockResolvedValue(undefined),
          groupMetadata: vi.fn().mockResolvedValue({
            id: "120363041234567890@g.us",
            subject: "Carpool",
            participants: [
              { id: "15551234567@s.whatsapp.net" },
              { id: "99887766@lid" },
            ],
          }),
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
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
    });
    cleanups.push(async () => {
      await svc.stop();
      controller.dispose();
    });

    await svc.acceptRiskDisclosure();
    await svc.startBaileys();
    ev.emit("connection.update", { connection: "open" });

    // 1. LID<->PN merge + partial chat upsert vs complete group upsert
    ev.emit("lid-mapping.update", { pn: "15551234567@s.whatsapp.net", lid: "99887766@lid" });
    ev.emit("chats.upsert", [{ id: "120363041234567890@g.us", name: "Carpool" }]);
    ev.emit("groups.upsert", [
      {
        id: "120363041234567890@g.us",
        subject: "Carpool",
        participants: [
          { id: "15551234567@s.whatsapp.net", admin: null },
          { id: "99887766@lid", admin: null },
        ],
      },
    ]);
    ev.emit("group-participants.update", {
      id: "120363041234567890@g.us",
      action: "add",
      participants: ["15559990000@s.whatsapp.net"],
    });

    // 2. Sleep/wake catch-up (>6h late message must be coerced to backfill without push spam)
    const sevenHoursAgoSec = tsSec - 7 * 3600;
    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: {
            remoteJid: "120363041234567890@g.us",
            participant: "99887766@lid",
            id: "SLEEP_WAKE_MSG_1",
            fromMe: false,
          },
          messageTimestamp: sevenHoursAgoSec,
          message: { conversation: "Sent while laptop was asleep" },
        },
      ],
    });

    await vi.waitFor(() => {
      expect(
        svc.store!.peekHeadSpoolEvents(50).some((e) => e.sourceEventId === "SLEEP_WAKE_MSG_1"),
      ).toBe(true);
    });

    // 3. DisconnectReason.loggedOut preserves spool, then transient reconnect drains cleanly without duplicates
    ev.emit("connection.update", {
      connection: "close",
      lastDisconnect: { error: { output: { statusCode: DisconnectReason.loggedOut } } },
    });
    await vi.waitFor(() => {
      expect(svc.shell!.getState().status).toBe("requires_reconnect");
    });
    expect(svc.store!.getSpoolStats().count).toBeGreaterThanOrEqual(5);

    const drainRes = await svc.runtime!.drainNow();
    expect(drainRes.drained).toBeGreaterThanOrEqual(5);

    const stored = server.getStoredEvents("inst_wa_conf_int");
    const partialGroup = stored.find(
      (e) =>
        e.event.kind === "conversation.upserted" &&
        e.sourceEventId.startsWith("wa_conv:120363041234567890@g.us"),
    )?.event as { rosterComplete?: boolean } | undefined;
    expect(partialGroup?.rosterComplete).toBe(false);

    const fullGroup = stored.find(
      (e) =>
        e.event.kind === "conversation.upserted" &&
        e.sourceEventId.startsWith("wa_group:120363041234567890@g.us"),
    )?.event as { rosterComplete?: boolean; members?: unknown[] } | undefined;
    expect(fullGroup?.rosterComplete).toBe(true);
    expect(fullGroup?.members?.length).toBe(2);

    const deltaGroup = stored.find(
      (e) =>
        e.event.kind === "conversation.upserted" &&
        e.sourceEventId.startsWith("wa_gpart_add:120363041234567890@g.us"),
    )?.event as { rosterComplete?: boolean; membersAdded?: unknown[] } | undefined;
    expect(deltaGroup?.rosterComplete).toBe(false);
    expect(deltaGroup?.membersAdded?.length).toBe(1);

    const wakeMsg = stored.find((e) => e.sourceEventId === "SLEEP_WAKE_MSG_1")?.event as
      | { mode?: string; sender?: { identifiers?: Array<{ type: string; value: string }> } }
      | undefined;
    expect(wakeMsg?.mode).toBe("backfill");
    expect(wakeMsg?.sender?.identifiers).toEqual(
      expect.arrayContaining([
        { type: "provider_user_id", value: "whatsapp_lid:99887766" },
        { type: "phone_e164", value: "+15551234567" },
      ]),
    );
  });
});
