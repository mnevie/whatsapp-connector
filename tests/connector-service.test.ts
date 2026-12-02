import { EventEmitter } from "node:events";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { DisconnectReason, type WASocket } from "@whiskeysockets/baileys";
import { INGESTION_SCOPES } from "@mnevie/ingestion-protocol";
import { InMemoryIngestionMockServer } from "@mnevie/ingestion-client/testing";
import {
  createDirectoryAppPaths,
  createInMemoryLoginItemAdapter,
  createInMemorySecretStore,
  createNoopTrayAdapter,
  createNoopUpdaterAdapter,
  ensureAppDirectories,
  getPlatformInfo,
  type PlatformAdapters,
} from "@mnevie/connector-kit/platform";
import { afterEach, describe, expect, it, vi } from "vitest";
import { startWhatsAppConnectorService } from "../src/runtime/whatsapp-connector-service.js";
import { createBaileysWorkerController } from "../src/worker/baileys-worker.js";
import type { ParentPortLike, WorkerTransport } from "../src/worker/ipc-protocol.js";

const tempDirs: string[] = [];

function createTestAdapters(baseDir: string): PlatformAdapters {
  const paths = ensureAppDirectories(createDirectoryAppPaths(baseDir));
  return {
    info: getPlatformInfo(),
    paths,
    secretStore: createInMemorySecretStore(),
    tray: createNoopTrayAdapter(),
    loginItem: createInMemoryLoginItemAdapter(false),
    notifications: { isSupported: () => false, show: () => {} },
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

afterEach(() => {
  while (tempDirs.length > 0) {
    fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe("WhatsAppConnectorService full runtime integration", () => {
  it("streams Baileys events through mapper -> encrypted spool -> InMemoryIngestionMockServer, handles loggedOut preserving spool, and cleanly wipes on unlink", async () => {
    const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-svc-"));
    tempDirs.push(baseDir);

    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_wa_svc_1",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: ["120363099999999999@g.us"],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    const bearer = ["test", "wa", "svc", "token01"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_wa_svc_1",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const ev = new EventEmitter();
    const logout = vi.fn().mockResolvedValue(undefined);
    const { port, transport } = createPortPair();
    const fixedNow = Date.parse("2026-12-01T15:00:00.000Z");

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
            subject: "Soccer Parents",
            participants: [{ id: "15551234567@s.whatsapp.net" }],
          }),
          end: vi.fn(),
          logout,
        }) as unknown as WASocket,
    });

    const reconnectReasons: string[] = [];
    const adapters = createTestAdapters(baseDir);

    const svc = await startWhatsAppConnectorService({
      adapters,
      personalToken: bearer,
      baseUrl: "https://ingest.mnevie.test/v1",
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
      now: () => fixedNow,
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
      createWorkerTransport: () => transport,
      onRequiresReconnect: (reason) => reconnectReasons.push(reason),
    });

    await svc.startBaileys();

    // Emit open + live message + excluded chat message.
    ev.emit("connection.update", { connection: "open" });
    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "LIVE_MSG_1", fromMe: false },
          pushName: "Alex",
          messageTimestamp: Math.floor(fixedNow / 1000) + 1,
          message: { conversation: "Meet at 4pm" },
        },
        {
          key: { remoteJid: "120363099999999999@g.us", id: "EXCL_MSG_1", fromMe: false },
          messageTimestamp: Math.floor(fixedNow / 1000) + 2,
          message: { conversation: "Secret excluded body" },
        },
      ],
    });

    await new Promise((r) => setTimeout(r, 40));

    // Drain spooled events to mock ingestion API.
    const drainRes = await svc.runtime!.drainNow();
    expect(drainRes.drained).toBeGreaterThanOrEqual(3); // account.profile + identity.observed + LIVE_MSG_1

    const ingested = server.getStoredEvents("inst_wa_svc_1");
    expect(ingested.some((e) => e.event.kind === "account.profile")).toBe(true);
    expect(ingested.some((e) => e.sourceEventId === "LIVE_MSG_1")).toBe(true);
    expect(ingested.some((e) => e.sourceEventId === "EXCL_MSG_1")).toBe(false);

    // Enqueue another message while offline, then simulate DisconnectReason.loggedOut ->
    // spool MUST be preserved while WA auth creds reset and shell becomes requires_reconnect.
    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "OFFLINE_MSG_2", fromMe: false },
          messageTimestamp: Math.floor(fixedNow / 1000) + 3,
          message: { conversation: "Buffered before logout" },
        },
      ],
    });
    await new Promise((r) => setTimeout(r, 30));
    expect(svc.store!.getSpoolStats().count).toBeGreaterThanOrEqual(1);

    ev.emit("connection.update", {
      connection: "close",
      lastDisconnect: { error: { output: { statusCode: DisconnectReason.loggedOut } } },
    });
    await new Promise((r) => setTimeout(r, 30));

    expect(reconnectReasons).toContain("whatsapp_logged_out");
    expect(svc.shell!.getState().status).toBe("requires_reconnect");
    expect(svc.store!.getInstallationMetadata()?.authState).toBe("requires_reconnect");
    expect(svc.signalStore!.loadCredsJson()).toBeNull();
    expect(svc.store!.getSpoolStats().count).toBeGreaterThanOrEqual(1);

    // Unlink wipe closes signalStore + revokes Baileys + deletes DB/WAL/SHM cleanly.
    await svc.runtime!.executeWipe({ reason: "user_unlink", takeover: false });
    expect(logout).toHaveBeenCalledOnce();
    expect(svc.signalStore!.isClosed()).toBe(true);
    expect(fs.existsSync(adapters.paths.dbPath)).toBe(false);

    await svc.stop();
    controller.dispose();
  });
});
