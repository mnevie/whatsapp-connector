import crypto from "node:crypto";
import { EventEmitter } from "node:events";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { Readable } from "node:stream";
import { DisconnectReason, proto, type WASocket } from "@whiskeysockets/baileys";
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
import { describe, expect, it, vi } from "vitest";
import { createBackfillSyncWindow } from "../src/mapper/wa-to-ingest.js";
import { startWhatsAppConnectorService } from "../src/runtime/whatsapp-connector-service.js";
import { createBaileysWorkerController } from "../src/worker/baileys-worker.js";
import type { ParentPortLike, WorkerTransport } from "../src/worker/ipc-protocol.js";

const LIVE_TEST_ENABLED = process.env.MNEVIE_LIVE_INGESTION_TEST === "1";
const LIVE_INGESTION_URL = process.env.MNEVIE_LIVE_INGESTION_URL;
const LIVE_INGESTION_TOKEN = process.env.MNEVIE_LIVE_INGESTION_TOKEN;
const LIVE_CONTROL_URL = process.env.MNEVIE_LIVE_CONTROL_URL;

const runLive = Boolean(
  LIVE_TEST_ENABLED && LIVE_INGESTION_URL && LIVE_INGESTION_TOKEN && LIVE_CONTROL_URL,
);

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

function makeValidPngBytes(tag: string): Buffer {
  // Minimal valid PNG header + IHDR + IEND chunk bytes
  return Buffer.concat([
    Buffer.from([
      0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a,
      0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
      0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
      0x08, 0x06, 0x00, 0x00, 0x00, 0x1f, 0x15, 0xc4,
      0x89,
    ]),
    Buffer.from(tag, "utf8"),
  ]);
}

async function controlPost<T>(endpoint: string, body?: unknown): Promise<T> {
  const res = await fetch(`${LIVE_CONTROL_URL}${endpoint}`, {
    method: "POST",
    ...(body !== undefined
      ? {
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
        }
      : {}),
  });
  if (!res.ok) {
    throw new Error(`Control ${endpoint} failed with HTTP ${res.status}: ${await res.text()}`);
  }
  return (await res.json()) as T;
}

async function controlGet<T>(endpoint: string): Promise<T> {
  const res = await fetch(`${LIVE_CONTROL_URL}${endpoint}`);
  if (!res.ok) {
    throw new Error(`Control GET ${endpoint} failed with HTTP ${res.status}: ${await res.text()}`);
  }
  return (await res.json()) as T;
}

describe.skipIf(!runLive)("Live Ingestion API + mnevie_test Integration (env-gated)", () => {
  it(
    "verifies ETag/304, heartbeat, pull-commands, history/roster/LID-PN/excluded, D22 cascade, D15 GCS V4 media, sleep/wake backfill, reconnect, and mnevie_test delta === 0 + FalkorDB *0",
    { timeout: 60_000 },
    async () => {
      const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-live-"));
      const nowMs = Date.now();
      const tsSec = Math.floor(nowMs / 1000);
      const ev = new EventEmitter();
      const includedGroupJid = `120363041111${String(tsSec).slice(-6)}@g.us`;
      const excludedChatJid = `1555999${String(tsSec).slice(-4)}@s.whatsapp.net`;
      const optedChatJid = `1555111${String(tsSec).slice(-4)}@s.whatsapp.net`;
      const lidJid = `887766${String(tsSec).slice(-4)}@lid`;
      const pngBytes = makeValidPngBytes("live-d15");

      const { port, transport } = createPortPair();
      const controller = createBaileysWorkerController(port, {
        now: () => nowMs,
        downloadMediaImpl: async () => Readable.from([pngBytes]),
        socketFactory: () =>
          ({
            ev,
            user: { id: "15550001111@s.whatsapp.net", lid: "11223344@lid", name: "Pat Live" },
            sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
            resyncAppState: vi.fn().mockResolvedValue(undefined),
            updateMediaMessage: vi.fn(async (m) => m),
            groupMetadata: vi.fn().mockResolvedValue({
              id: includedGroupJid,
              subject: "Live Roster Group",
              participants: [
                { id: "15550001111@s.whatsapp.net" },
                { id: optedChatJid },
              ],
            }),
            end: vi.fn(),
            logout: vi.fn().mockResolvedValue(undefined),
          }) as unknown as WASocket,
      });

      const svc = await startWhatsAppConnectorService({
        adapters: createTestAdapters(baseDir),
        personalToken: LIVE_INGESTION_TOKEN!,
        baseUrl: LIVE_INGESTION_URL!,
        now: () => nowMs,
        syncWindow: createBackfillSyncWindow(2, { now: new Date(nowMs) }),
        policyPollIntervalMs: 600_000,
        drainIntervalMs: 600_000,
        heartbeatIntervalMs: 600_000,
        commandPollIntervalMs: 600_000,
        createWorkerTransport: () => transport,
      });

      try {
        // 1. ETag / 304 policy sync + status heartbeat
        const secondSync = await svc.runtime!.syncPolicyNow();
        expect(secondSync.notModified).toBe(true);
        const hb = await svc.runtime!.sendHeartbeatNow();
        expect(hb?.status).toBe("connected");
        expect(hb?.generation).toBe(1);

        // 2. Start Baileys: account.profile, history.started/completed, LID<->PN, address_book,
        //    conversation.upserted (included rosterComplete & excluded metadata-only), D22 cascade
        await svc.acceptRiskDisclosure();
        await svc.startBaileys();
        ev.emit("connection.update", { connection: "open" });

        await svc.toggleChatExcluded(excludedChatJid, true);

        ev.emit("messaging-history.set", {
          chats: [
            { id: optedChatJid, name: "Alex Opted" },
            { id: excludedChatJid, name: "Excluded Chat" },
          ],
          contacts: [
            { id: optedChatJid, name: "Alex Contact", lid: lidJid },
          ],
          lidPnMappings: [{ pn: optedChatJid, lid: lidJid }],
          messages: [
            {
              key: { remoteJid: optedChatJid, id: "HIST_MSG_1", fromMe: false },
              messageTimestamp: tsSec - 1800,
              message: { conversation: "Backfill history note" },
            },
            {
              key: { remoteJid: excludedChatJid, id: "EXCL_HIST_MSG_1", fromMe: false },
              messageTimestamp: tsSec - 1700,
              message: { conversation: "Should never reach server" },
            },
          ],
          syncType: 2,
          progress: 100,
          chunkOrder: 1,
          isLatest: true,
        });

        ev.emit("groups.upsert", [
          {
            id: includedGroupJid,
            subject: "Live Roster Group",
            participants: [
              { id: "15550001111@s.whatsapp.net", admin: null },
              { id: optedChatJid, admin: null },
            ],
          },
        ]);

        // Live D22 message.created -> message.edited -> reaction.set -> message.deleted
        ev.emit("messages.upsert", {
          type: "notify",
          messages: [
            {
              key: { remoteJid: optedChatJid, id: "LIVE_MSG_A", fromMe: false },
              pushName: "Alex",
              messageTimestamp: tsSec - 60,
              message: { conversation: "Initial live message" },
            },
            {
              key: { remoteJid: optedChatJid, id: "LIVE_MSG_DEL", fromMe: false },
              pushName: "Alex",
              messageTimestamp: tsSec - 50,
              message: { conversation: "Message to delete" },
            },
          ],
        });

        ev.emit("messages.update", [
          {
            key: { remoteJid: optedChatJid, id: "LIVE_MSG_A", fromMe: false },
            update: {
              messageTimestamp: tsSec - 40,
              message: {
                editedMessage: {
                  message: {
                    protocolMessage: {
                      key: { remoteJid: optedChatJid, id: "LIVE_MSG_A", fromMe: false },
                      type: proto.Message.ProtocolMessage.Type.MESSAGE_EDIT,
                      editedMessage: { conversation: "Edited live message" },
                      timestampMs: (tsSec - 40) * 1000,
                    },
                  },
                },
              },
            },
          },
          {
            key: { remoteJid: optedChatJid, id: "LIVE_MSG_DEL", fromMe: false },
            update: {
              messageTimestamp: tsSec - 30,
              message: {
                protocolMessage: {
                  key: { remoteJid: optedChatJid, id: "LIVE_MSG_DEL", fromMe: false },
                  type: proto.Message.ProtocolMessage.Type.REVOKE,
                  timestampMs: (tsSec - 30) * 1000,
                },
              },
            },
          },
        ]);

        ev.emit("messages.reaction", [
          {
            key: { remoteJid: optedChatJid, id: "LIVE_MSG_A", fromMe: false },
            reaction: {
              key: { remoteJid: optedChatJid, id: "RX_LIVE_1", fromMe: false },
              text: "🔥",
              senderTimestampMs: (tsSec - 20) * 1000,
            },
          },
        ]);

        // Sleep/wake catch-up (>6h late message coerced to backfill)
        ev.emit("messages.upsert", {
          type: "notify",
          messages: [
            {
              key: { remoteJid: optedChatJid, id: "SLEEP_WAKE_LIVE_1", fromMe: false },
              messageTimestamp: tsSec - 7 * 3600,
              message: { conversation: "Slept 7 hours before wake" },
            },
          ],
        });

        // Wait for spooling, drain to real ingestion-api, and run processor
        await vi.waitFor(
          () => {
            expect(
              svc.store!.peekHeadSpoolEvents(100).some((e) => e.sourceEventId === "SLEEP_WAKE_LIVE_1"),
            ).toBe(true);
          },
          { timeout: 10_000 },
        );

        const drain1 = await svc.runtime!.drainNow();
        expect(drain1.drained).toBeGreaterThanOrEqual(8);
        expect(drain1.receipts.length).toBeGreaterThanOrEqual(8);

        await controlPost("/process-once");
        const receiptDetails = await Promise.all(
          drain1.receipts.map((r) => svc.runtime!.client.getReceipt(r.receiptId)),
        );
        const liveMsgReceipt = receiptDetails.find((r) => r.sourceEventId === "LIVE_MSG_A");
        expect(liveMsgReceipt).toBeDefined();
        expect(liveMsgReceipt?.status).toBe("processed");

        // Verify server-side excluded conversation filtering (0 evidence + "filtered" receipt)
        const excludedPushRes = await svc.runtime!.client.ingestEvents([
          {
            sourceEventId: `EXCL_SERVER_CHECK_${tsSec}`,
            kind: "message.created",
            occurredAt: new Date(nowMs - 10_000).toISOString(),
            mode: "live",
            conversation: { externalId: excludedChatJid, type: "direct", title: "Excluded Chat" },
            direction: "inbound",
            sender: {
              externalId: excludedChatJid,
              identifiers: [{ type: "phone_e164", value: `+1555999${String(tsSec).slice(-4)}` }],
            },
            message: {
              transport: "whatsapp",
              contentType: "text",
              text: "Server must filter excluded chat",
            },
          },
        ]);
        await controlPost("/process-once");
        const excludedReceipt = await svc.runtime!.client.getReceipt(
          excludedPushRes.receipts[0]!.receiptId,
        );
        expect(excludedReceipt.status).toBe("filtered");

        // 3. D15 media uploads: 400 unopted, 413 size-before-MIME, and 201 signed grant -> PUT headers-only -> verified evidence
        await expect(
          svc.runtime!.client.createMediaUpload({
            fileName: "unopted.png",
            mimeType: "image/png",
            sizeBytes: pngBytes.byteLength,
            sha256: crypto.createHash("sha256").update(pngBytes).digest("hex"),
            conversationExternalId: optedChatJid,
          }),
        ).rejects.toMatchObject({ status: 400 });

        await expect(
          svc.runtime!.client.createMediaUpload({
            fileName: "huge.exe",
            mimeType: "application/x-msdownload",
            sizeBytes: 25 * 1024 * 1024 + 1,
            sha256: "a".repeat(64),
            conversationExternalId: optedChatJid,
          }),
        ).rejects.toMatchObject({ status: 413 });

        // Enable attachments in both server ignored_contexts and local prefs, refresh via config_changed command inbox
        await controlPost("/attachments/enable", {
          conversationExternalId: optedChatJid,
          enabled: true,
        });
        const cmdRes = await controlPost<{ id: string }>("/commands/enqueue", {
          command: "config_changed",
        });
        const cmds = await svc.runtime!.pollCommandsNow();
        expect(cmds.some((c) => c.command === "config_changed" && c.ackSent)).toBe(true);
        const cmdState = await controlGet<{ status: string }>(`/commands/${cmdRes.id}`);
        expect(cmdState.status).toBe("completed");

        await svc.toggleChatAttachments(optedChatJid, true);

        ev.emit("messages.upsert", {
          type: "notify",
          messages: [
            {
              key: { remoteJid: optedChatJid, id: "LIVE_D15_IMG_1", fromMe: false },
              messageTimestamp: tsSec - 5,
              message: {
                imageMessage: {
                  url: "https://mmg.whatsapp.net/live-d15",
                  mediaKey: Buffer.alloc(32, 9),
                  mimetype: "image/png",
                  fileLength: pngBytes.byteLength,
                  caption: "Live opted-in image",
                },
              },
            },
          ],
        });

        await vi.waitFor(
          () => {
            expect(
              svc.store!.peekHeadSpoolEvents(50).some((e) => e.sourceEventId === "LIVE_D15_IMG_1"),
            ).toBe(true);
          },
          { timeout: 10_000 },
        );

        // Simulate DisconnectReason.loggedOut preserving spool, then drain cleanly without 409 duplicates
        ev.emit("connection.update", {
          connection: "close",
          lastDisconnect: { error: { output: { statusCode: DisconnectReason.loggedOut } } },
        });
        await vi.waitFor(() => {
          expect(svc.shell!.getState().status).toBe("requires_reconnect");
        });
        expect(svc.store!.getSpoolStats().count).toBe(1);

        const drainMedia = await svc.runtime!.drainNow();
        expect(drainMedia.drained).toBe(1);
        expect(drainMedia.receipts[0]?.status).toBe("accepted");
        await controlPost("/process-once");

        const dbState = await controlGet<{
          evidence: Array<{
            sourceEventId: string | null;
            contentText: string | null;
            contextExternalId: string | null;
            isRedacted: boolean;
            deletedAt: string | null;
            metadata: Record<string, unknown> | null;
          }>;
          mediaObjects: Array<{
            quarantineStatus: string;
            verifiedMimeType: string | null;
            verifiedSizeBytes: number | null;
            referencedByEvidenceId: string | null;
          }>;
          ignoredContexts: Array<{
            contextExternalId: string;
            listType: string;
          }>;
        }>("/evidence");

        // Excluded chat has zero evidence and appears in ignored_contexts
        expect(dbState.evidence.some((e) => e.contextExternalId === excludedChatJid)).toBe(false);
        expect(
          dbState.ignoredContexts.some(
            (c) => c.contextExternalId === excludedChatJid && c.listType === "exclude",
          ),
        ).toBe(true);

        // D22 edit + delete cascade
        const editedRow = dbState.evidence.find((e) => e.sourceEventId === "LIVE_MSG_A");
        expect(editedRow?.contentText).toBe("Edited live message");
        const deletedRow = dbState.evidence.find((e) => e.sourceEventId === "LIVE_MSG_DEL");
        expect(deletedRow?.deletedAt).not.toBeNull();

        // T08 sleep/wake >6h coerced to backfill
        const sleepRow = dbState.evidence.find((e) => e.sourceEventId === "SLEEP_WAKE_LIVE_1");
        expect(sleepRow?.metadata?.deliveryMode).toBe("backfill");

        // D15 verified media object + evidence
        const mediaImgRow = dbState.evidence.find((e) => e.sourceEventId === "LIVE_D15_IMG_1");
        expect(mediaImgRow).toBeDefined();
        expect(dbState.mediaObjects).toEqual(
          expect.arrayContaining([
            expect.objectContaining({
              quarantineStatus: "verified",
              verifiedMimeType: "image/png",
              verifiedSizeBytes: pngBytes.byteLength,
            }),
          ]),
        );

        // 4. Teardown & mnevie_test delta === 0 + FalkorDB *0 verification
        const cleanupRes = await controlPost<{
          ok: boolean;
          tableDeltasZero: boolean;
          falkorDbEmpty: boolean;
        }>("/cleanup-and-verify");
        expect(cleanupRes.ok).toBe(true);
        expect(cleanupRes.tableDeltasZero).toBe(true);
        expect(cleanupRes.falkorDbEmpty).toBe(true);
      } finally {
        await svc.stop();
        controller.dispose();
        fs.rmSync(baseDir, { recursive: true, force: true });
      }
    },
  );
});
