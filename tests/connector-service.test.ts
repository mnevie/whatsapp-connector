import { EventEmitter } from "node:events";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { DisconnectReason, type WASocket } from "@whiskeysockets/baileys";
import { INGESTION_SCOPES } from "@mnevie/ingestion-protocol";
import { InMemoryIngestionMockServer } from "@mnevie/ingestion-client/testing";
import { SanitizedDiagnosticsSnapshotSchema } from "@mnevie/connector-kit/diagnostics";
import {
  createDirectoryAppPaths,
  createInMemoryLoginItemAdapter,
  createInMemorySecretStore,
  createNoopNotificationAdapter,
  createNoopTrayAdapter,
  createNoopUpdaterAdapter,
  ensureAppDirectories,
  getPlatformInfo,
  type NotificationOptions,
  type PlatformAdapters,
  type UpdaterAdapter,
} from "@mnevie/connector-kit/platform";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  createWhatsAppAutoUpdaterAdapter,
  loadElectronAutoUpdater,
  startWhatsAppConnectorService,
} from "../src/runtime/whatsapp-connector-service.js";
import { createBaileysWorkerController } from "../src/worker/baileys-worker.js";
import type { ParentPortLike, WorkerTransport } from "../src/worker/ipc-protocol.js";

const tempDirs: string[] = [];
const activeCleanups: Array<() => Promise<void> | void> = [];

function createTestAdapters(
  baseDir: string,
  overrides: {
    updater?: UpdaterAdapter;
    notifications?: NotificationOptions[];
  } = {},
): PlatformAdapters {
  const paths = ensureAppDirectories(createDirectoryAppPaths(baseDir));
  return {
    info: getPlatformInfo(),
    paths,
    secretStore: createInMemorySecretStore(),
    tray: createNoopTrayAdapter(),
    loginItem: createInMemoryLoginItemAdapter(false),
    notifications: createNoopNotificationAdapter((n) => overrides.notifications?.push(n)),
    permissions: { getSettingsUrl: () => null, openSettings: async () => false },
    updater: overrides.updater ?? createNoopUpdaterAdapter(),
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
  while (activeCleanups.length > 0) {
    await Promise.resolve(activeCleanups.pop()!()).catch(() => {});
  }
  while (tempDirs.length > 0) {
    fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe("WhatsAppConnectorService full runtime integration", () => {
  it("blocks pairing until risk disclosure is accepted, streams events, handles loggedOut preserving spool, and cleanly wipes on unlink", async () => {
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
    activeCleanups.push(async () => {
      await svc.stop();
      controller.dispose();
    });

    // Risk disclosure gate MUST reject startBaileys() and requestPairingCode() before acceptance.
    await expect(svc.startBaileys()).rejects.toThrow(/risk disclosure/i);
    await expect(svc.requestPairingCode("+15551234567")).rejects.toThrow(/risk disclosure/i);
    await svc.acceptRiskDisclosure();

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

    await vi.waitFor(
      () => {
        expect(
          svc.store!.peekHeadSpoolEvents(50).some((r) => r.sourceEventId === "LIVE_MSG_1"),
        ).toBe(true);
      },
      { timeout: 5_000 },
    );

    // Drain spooled events to mock ingestion API.
    const drainRes = await svc.runtime!.drainNow();
    expect(drainRes.drained).toBeGreaterThanOrEqual(3);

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
    await vi.waitFor(
      () => {
        expect(svc.store!.getSpoolStats().count).toBeGreaterThanOrEqual(1);
      },
      { timeout: 5_000 },
    );

    ev.emit("connection.update", {
      connection: "close",
      lastDisconnect: { error: { output: { statusCode: DisconnectReason.loggedOut } } },
    });
    await vi.waitFor(
      () => {
        expect(reconnectReasons).toContain("whatsapp_logged_out");
        expect(svc.shell!.getState().status).toBe("requires_reconnect");
      },
      { timeout: 5_000 },
    );
    expect(svc.store!.getInstallationMetadata()?.authState).toBe("requires_reconnect");
    expect(svc.signalStore!.loadCredsJson()).toBeNull();
    expect(svc.store!.getSpoolStats().count).toBeGreaterThanOrEqual(1);

    // Unlink wipe closes signalStore + revokes Baileys + deletes DB/WAL/SHM cleanly.
    await svc.disconnectAndUnlink();
    expect(logout).toHaveBeenCalledOnce();
    expect(svc.signalStore!.isClosed()).toBe(true);
    expect(fs.existsSync(adapters.paths.dbPath)).toBe(false);

    await svc.stop();
    controller.dispose();
  });

  it("supports QR data URL, phone-number pairing code, relink, Pause/Resume, local exclusion spool purge, D15 attachment switch, and diagnostics export", async () => {
    const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-controls-"));
    tempDirs.push(baseDir);

    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_wa_ctrl_1",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      // Server opt_in omits includedConversationIds; must not drop local chat discovery.
      filterMode: "opt_in",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    const bearer = ["test", "wa", "ctrl", "tok01"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_wa_ctrl_1",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const ev = new EventEmitter();
    const requestPairingCode = vi.fn().mockResolvedValue("ABCD-1234");
    const { port, transport } = createPortPair();
    let clockMs = Date.parse("2026-12-01T15:00:00.000Z");

    const controller = createBaileysWorkerController(port, {
      now: () => clockMs,
      socketFactory: () =>
        ({
          ev,
          user: { id: "15550001111@s.whatsapp.net", name: "Pat" },
          sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
          resyncAppState: vi.fn().mockResolvedValue(undefined),
          requestPairingCode,
          end: vi.fn(),
          logout: vi.fn().mockResolvedValue(undefined),
        }) as unknown as WASocket,
    });

    const notifications: NotificationOptions[] = [];
    const adapters = createTestAdapters(baseDir, { notifications });
    const svc = await startWhatsAppConnectorService({
      adapters,
      personalToken: bearer,
      baseUrl: "https://ingest.mnevie.test/v1",
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
      now: () => clockMs,
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
      createWorkerTransport: () => transport,
    });
    activeCleanups.push(async () => {
      await svc.stop();
      controller.dispose();
    });

    await svc.acceptRiskDisclosure();
    await svc.startBaileys({ pairingCodeMode: false });

    // Local QR data URL generation (zero remote fetches).
    ev.emit("connection.update", { qr: "2@qr-smoke-payload" });
    await vi.waitFor(
      () => {
        expect(svc.getUiState().pairingState).toBe("qr_ready");
        expect(svc.getUiState().qrDataUrl).toMatch(/^data:image\/png;base64,/);
      },
      { timeout: 5_000 },
    );

    // Phone pairing code switches worker into pairingCodeMode=true and normalizes digits.
    const code = await svc.requestPairingCode("+1 (555) 222-3333");
    expect(code).toBe("ABCD-1234");
    expect(requestPairingCode).toHaveBeenCalledWith("15552223333");
    expect(svc.getUiState().pairingState).toBe("code_ready");
    expect(svc.getUiState().pairingCode).toBe("ABCD-1234");

    // Connect and discover chats.
    ev.emit("connection.update", { connection: "open" });
    ev.emit("chats.upsert", [
      { id: "15551234567@s.whatsapp.net", name: "Alex" },
      { id: "120363041234567890@g.us", name: "Project Group" },
    ]);
    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: "120363041234567890@g.us", id: "GRP_MSG_1", fromMe: false },
          messageTimestamp: Math.floor(clockMs / 1000) + 1,
          message: { conversation: "Sensitive group body" },
        },
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "DM_MSG_1", fromMe: false },
          messageTimestamp: Math.floor(clockMs / 1000) + 1,
          message: { conversation: "Keep direct body" },
        },
      ],
    });
    await vi.waitFor(
      () => {
        expect(
          svc.store!.peekHeadSpoolEvents(50).some((r) => r.sourceEventId === "DM_MSG_1"),
        ).toBe(true);
      },
      { timeout: 5_000 },
    );

    // Attachment opt-in defaults false; toggling on enables M5.3 predicate.
    expect(svc.isConversationAttachmentsEnabled("15551234567@s.whatsapp.net")).toBe(false);
    await svc.toggleChatAttachments("15551234567@s.whatsapp.net", true);
    expect(svc.isConversationAttachmentsEnabled("15551234567@s.whatsapp.net")).toBe(true);

    // Excluding a chat purges its spooled message bodies and blocks attachment opt-in.
    await svc.toggleChatExcluded("120363041234567890@g.us", true);
    await expect(svc.toggleChatAttachments("120363041234567890@g.us", true)).rejects.toThrow();

    await svc.runtime!.drainNow();
    const stored = server.getStoredEvents("inst_wa_ctrl_1");
    expect(stored.some((e) => e.sourceEventId === "DM_MSG_1")).toBe(true);
    expect(stored.some((e) => e.sourceEventId === "GRP_MSG_1")).toBe(false);
    const exclConv = stored.find(
      (e) =>
        e.event.kind === "conversation.upserted" &&
        e.event.conversation.externalId === "120363041234567890@g.us" &&
        e.event.excluded === true,
    );
    expect(exclConv).toBeDefined();
    expect("members" in (exclConv!.event as Record<string, unknown>)).toBe(false);

    // Pause stops capture while preserving spool; Resume restores connected.
    await svc.pauseCapture();
    expect(svc.shell!.getState().status).toBe("paused");
    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "PAUSED_MSG", fromMe: false },
          messageTimestamp: Math.floor(clockMs / 1000) + 5,
          message: { conversation: "Should not capture while paused" },
        },
      ],
    });
    await new Promise((r) => setTimeout(r, 30));
    expect(
      svc.store!.peekHeadSpoolEvents(50).some((r) => r.sourceEventId === "PAUSED_MSG"),
    ).toBe(false);

    await svc.resumeCapture();
    expect(svc.shell!.getState().status).toBe("connected");

    // >24h offline nudge triggers once after connection closes for >24h.
    ev.emit("connection.update", { connection: "close", lastDisconnect: {} });
    await new Promise((r) => setTimeout(r, 20));
    clockMs += 25 * 3600 * 1000;
    const nudgeState = svc.getUiState();
    expect(nudgeState.offlineNudgeActive).toBe(true);
    expect(nudgeState.lastSeenAtIso).not.toBeNull();
    expect(notifications).toHaveLength(1);

    // Redacted diagnostics export writes 0o600 file and validates schema with zero PII.
    const diag = await svc.exportDiagnostics();
    const parsedDiag = SanitizedDiagnosticsSnapshotSchema.parse(diag.snapshot);
    expect(parsedDiag.installationId).toBe("inst_wa_ctrl_1");
    expect(fs.existsSync(diag.filePath)).toBe(true);
    expect(JSON.stringify(parsedDiag)).not.toContain("15551234567");
    expect(JSON.stringify(parsedDiag)).not.toContain(bearer);

    // Relink preserves outbound_spool and prefs while resetting WA creds.
    svc.signalStore!.saveCredsJson('{"registered":true}');
    await svc.relinkWhatsApp();
    expect(svc.signalStore!.loadCredsJson()).toBeNull();
    expect(svc.prefsStore!.isRiskDisclosureAccepted()).toBe(true);

    await svc.stop();
    controller.dispose();
  });

  it("handles takeover command wipe + takeOverHere re-initialization and 426 connector_too_old", async () => {
    const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-takeover-"));
    tempDirs.push(baseDir);

    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_wa_tk_1",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    const bearer = ["test", "wa", "tk", "tok001"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_wa_tk_1",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const checkForUpdates = vi.fn().mockResolvedValue(null);
    const updater: UpdaterAdapter = {
      checkForUpdates,
      quitAndInstall: () => {},
      onStatus: () => () => {},
    };
    const adapters = createTestAdapters(baseDir, { updater });
    const { port, transport } = createPortPair();
    const logout = vi.fn().mockResolvedValue(undefined);
    const ev = new EventEmitter();
    const controller = createBaileysWorkerController(port, {
      socketFactory: () =>
        ({
          ev,
          user: { id: "15550001111@s.whatsapp.net", name: "Pat" },
          sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
          resyncAppState: vi.fn().mockResolvedValue(undefined),
          end: vi.fn(),
          logout,
        }) as unknown as WASocket,
    });

    const svc = await startWhatsAppConnectorService({
      adapters,
      personalToken: bearer,
      baseUrl: "https://ingest.mnevie.test/v1",
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
      createWorkerTransport: () => transport,
    });
    activeCleanups.push(async () => {
      await svc.stop();
      controller.dispose();
    });
    server.seedInstallation({
      installationId: "inst_wa_tk_1",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "9.9.9",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    await svc.refreshPolicy();
    expect(svc.shell!.getState().status).toBe("update_required");
    expect(svc.getUiState().updateRequiredMinVersion).toBe("9.9.9");
    expect(checkForUpdates).toHaveBeenCalled();

    // Reset minClientVersion and issue takeover command -> wipes local state + shows "Active on another computer".
    server.seedInstallation({
      installationId: "inst_wa_tk_1",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    server.enqueueCommand("inst_wa_tk_1", "takeover", {
      reason: "new_device_enrolled",
    });
    await svc.runtime!.pollCommandsNow();

    expect(svc.runtime!.isWiped()).toBe(true);
    expect(svc.shell!.getState().status).toBe("takeover_displaced");
    expect(svc.shell!.getState().statusDetail).toBe("Active on another computer");
    expect(svc.getUiState().takeoverDisplaced).toBe(true);
    expect(fs.existsSync(adapters.paths.dbPath)).toBe(false);

    // takeOverHere() cleanly re-initializes fresh store/runtime after wipe.
    const nextState = await svc.takeOverHere();
    expect(nextState.takeoverDisplaced).toBe(false);
    expect(svc.runtime!.isWiped()).toBe(false);
    expect(fs.existsSync(adapters.paths.dbPath)).toBe(true);

    await svc.stop();
    controller.dispose();
  });

  it("remediates r1 findings: ESM updaterLoader fallback, post-403 refreshPolicy, paused status on drain, server/opt_in spool purge, clean post-unlink UI state, and server-paused resume", async () => {
    const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-r2-regressions-"));
    tempDirs.push(baseDir);

    // 1. Verify ESM-CJS default.autoUpdater resolution in loadElectronAutoUpdater & createWhatsAppAutoUpdaterAdapter.
    const fakeCheckForUpdates = vi.fn().mockResolvedValue({ isUpdateAvailable: false });
    const fakeInnerUpdater = {
      autoDownload: true,
      allowDowngrade: true,
      setFeedURL: vi.fn(),
      getFeedURL: () => "https://github.com/mnevie/whatsapp-connector/releases/latest/download",
      checkForUpdates: fakeCheckForUpdates,
      downloadUpdate: vi.fn().mockResolvedValue([]),
      quitAndInstall: vi.fn(),
    };
    const resolvedFromDefault = await loadElectronAutoUpdater(async () => ({
      default: { autoUpdater: fakeInnerUpdater },
    }));
    expect(resolvedFromDefault).toBe(fakeInnerUpdater);
    const resolvedFromNamed = await loadElectronAutoUpdater(async () => ({
      autoUpdater: fakeInnerUpdater,
    }));
    expect(resolvedFromNamed).toBe(fakeInnerUpdater);
    await expect(loadElectronAutoUpdater(async () => ({}))).rejects.toThrow(
      /did not expose autoUpdater/i,
    );

    const adapter = createWhatsAppAutoUpdaterAdapter({
      currentVersion: "0.1.0",
      feedUrl: "https://github.com/mnevie/whatsapp-connector/releases/latest/download",
      updaterLoader: () =>
        loadElectronAutoUpdater(async () => ({
          default: { autoUpdater: fakeInnerUpdater },
        })),
    });
    await adapter.checkForUpdates();
    expect(fakeInnerUpdater.autoDownload).toBe(false);
    expect(fakeInnerUpdater.allowDowngrade).toBe(false);
    expect(fakeCheckForUpdates).toHaveBeenCalledOnce();

    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_wa_r2_1",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    const bearer = ["test", "wa", "r2", "tok0001"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_wa_r2_1",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const ev = new EventEmitter();
    const { port, transport } = createPortPair();
    const fixedNow = Date.parse("2026-12-01T16:00:00.000Z");
    const controller = createBaileysWorkerController(port, {
      now: () => fixedNow,
      socketFactory: () =>
        ({
          ev,
          user: { id: "15550001111@s.whatsapp.net", name: "Pat" },
          sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
          resyncAppState: vi.fn().mockResolvedValue(undefined),
          end: vi.fn(),
          logout: vi.fn().mockResolvedValue(undefined),
        }) as unknown as WASocket,
    });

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
    });
    activeCleanups.push(async () => {
      await svc.stop();
      controller.dispose();
    });

    await svc.acceptRiskDisclosure();
    await svc.startBaileys();
    ev.emit("connection.update", { connection: "open" });

    // 2. SpoolDrainer.onStatusHint("connected") MUST NOT flip paused -> connected while localCapturePaused=true.
    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "PRE_PAUSE_MSG", fromMe: false },
          messageTimestamp: Math.floor(fixedNow / 1000) + 1,
          message: { conversation: "Buffered before pause" },
        },
      ],
    });
    await vi.waitFor(
      () => {
        expect(
          svc.store!.peekHeadSpoolEvents(50).some((r) => r.sourceEventId === "PRE_PAUSE_MSG"),
        ).toBe(true);
      },
      { timeout: 5_000 },
    );

    await svc.pauseCapture();
    expect(svc.shell!.getState().status).toBe("paused");
    expect(svc.shell!.getState().statusDetail).toBe("user_paused");

    const drainWhilePaused = await svc.runtime!.drainNow();
    expect(drainWhilePaused.drained).toBeGreaterThanOrEqual(1);
    expect(svc.shell!.getState().status).toBe("paused");
    expect(svc.shell!.getState().statusDetail).toBe("user_paused");

    await svc.resumeCapture();
    expect(svc.shell!.getState().status).toBe("connected");

    // 3. Server-initiated config_changed exclusion MUST purge already-spooled events from outbound_spool.
    const serverExclChat = "15557776666@s.whatsapp.net";
    const keepChat = "15558889999@s.whatsapp.net";
    ev.emit("chats.upsert", [
      { id: serverExclChat, name: "Soon Excluded" },
      { id: keepChat, name: "Keep Chat" },
    ]);
    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: serverExclChat, id: "SRV_EXCL_PRE_1", fromMe: false },
          messageTimestamp: Math.floor(fixedNow / 1000) + 2,
          message: { conversation: "Must be purged before drain" },
        },
        {
          key: { remoteJid: keepChat, id: "KEEP_OPT_IN_TARGET", fromMe: false },
          messageTimestamp: Math.floor(fixedNow / 1000) + 3,
          message: { conversation: "Kept initially" },
        },
      ],
    });
    await vi.waitFor(
      () => {
        expect(
          svc.store!.peekHeadSpoolEvents(50).some((r) => r.sourceEventId === "SRV_EXCL_PRE_1"),
        ).toBe(true);
        expect(
          svc.store!.peekHeadSpoolEvents(50).some((r) => r.sourceEventId === "KEEP_OPT_IN_TARGET"),
        ).toBe(true);
      },
      { timeout: 5_000 },
    );

    server.seedInstallation({
      installationId: "inst_wa_r2_1",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [serverExclChat],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    server.enqueueCommand("inst_wa_r2_1", "config_changed", {});
    await svc.runtime!.pollCommandsNow();

    expect(
      svc.store!.peekHeadSpoolEvents(50).some((r) => r.sourceEventId === "SRV_EXCL_PRE_1"),
    ).toBe(false);

    // 4. Switching to local opt_in mode purges/scrubs already-spooled events for non-included chats.
    await svc.setLocalFilterMode("opt_in");
    expect(
      svc.store!.peekHeadSpoolEvents(50).some((r) => r.sourceEventId === "KEEP_OPT_IN_TARGET"),
    ).toBe(false);
    const scrubbedKeepConv = svc.store!
      .peekHeadSpoolEvents(50)
      .find(
        (r) =>
          r.kind === "conversation.upserted" &&
          JSON.parse(r.payloadJson).conversation?.externalId === keepChat,
      );
    expect(scrubbedKeepConv).toBeDefined();
    expect(JSON.parse(scrubbedKeepConv!.payloadJson).excluded).toBe(true);

    await svc.runtime!.drainNow();
    const uploaded = server.getStoredEvents("inst_wa_r2_1");
    expect(uploaded.some((e) => e.sourceEventId === "SRV_EXCL_PRE_1")).toBe(false);
    expect(uploaded.some((e) => e.sourceEventId === "KEEP_OPT_IN_TARGET")).toBe(false);

    // Toggle opt_in back to opt_out and include keepChat -> new message flows; then excluding in opt_in purges.
    await svc.toggleChatExcluded(keepChat, false);
    ev.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: keepChat, id: "OPT_IN_EXCL_PRE", fromMe: false },
          messageTimestamp: Math.floor(fixedNow / 1000) + 4,
          message: { conversation: "Will be removed when excluded in opt_in" },
        },
      ],
    });
    await vi.waitFor(
      () => {
        expect(
          svc.store!.peekHeadSpoolEvents(50).some((r) => r.sourceEventId === "OPT_IN_EXCL_PRE"),
        ).toBe(true);
      },
      { timeout: 5_000 },
    );
    await svc.toggleChatExcluded(keepChat, true);
    expect(
      svc.store!.peekHeadSpoolEvents(50).some((r) => r.sourceEventId === "OPT_IN_EXCL_PRE"),
    ).toBe(false);
    await svc.setLocalFilterMode("opt_out");

    // 5. resumeCapture() preserves paused + capture_disabled when serverCapturePaused === true.
    server.seedInstallation({
      installationId: "inst_wa_r2_1",
      provider: "whatsapp",
      captureEnabled: false,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [serverExclChat],
      attachmentsEnabledConversationIds: [],
      status: "paused",
    });
    await svc.refreshPolicy();
    expect(svc.shell!.getState().status).toBe("paused");
    expect(svc.shell!.getState().statusDetail).toBe("capture_disabled");

    await svc.pauseCapture();
    const resumedWhileServerPaused = await svc.resumeCapture();
    expect(resumedWhileServerPaused.shellStatus).toBe("paused");
    expect(resumedWhileServerPaused.statusDetail).toBe("capture_disabled");

    // Re-enable on server and refresh -> restores connected cleanly.
    server.seedInstallation({
      installationId: "inst_wa_r2_1",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [serverExclChat],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    await svc.refreshPolicy();
    expect(svc.shell!.getState().status).toBe("connected");

    // 6. refreshPolicy() after 403 stale_generation wipe MUST NOT throw database_closed.
    server.advanceGeneration("inst_wa_r2_1");
    const staleUi = await svc.refreshPolicy();
    expect(staleUi.wiped).toBe(true);
    expect(staleUi.takeoverDisplaced).toBe(true);
    expect(staleUi.shellStatus).toBe("takeover_displaced");

    // Public control methods must reject cleanly instead of throwing database_closed while wiped.
    await expect(svc.toggleChatExcluded(keepChat, true)).rejects.toThrow(/unavailable/i);
    await expect(svc.toggleChatAttachments(keepChat, true)).rejects.toThrow(/unavailable/i);
    await expect(svc.setLocalFilterMode("opt_in")).rejects.toThrow(/unavailable/i);
    await expect(svc.setSyncSettings({ mode: "live" })).rejects.toThrow(/unavailable/i);
    await expect(svc.pauseCapture()).rejects.toThrow(/unavailable/i);
    await expect(svc.resumeCapture()).rejects.toThrow(/unavailable/i);
    await expect(svc.acceptRiskDisclosure()).rejects.toThrow(/active on another computer/i);

    // 7. Re-initialize via takeOverHere(), then disconnectAndUnlink() -> clean post-unlink state.
    server.seedInstallation({
      installationId: "inst_wa_r2_1",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 2,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    server.seedToken({
      token: bearer,
      installationId: "inst_wa_r2_1",
      generation: 2,
      scopes: [...INGESTION_SCOPES],
    });
    await svc.takeOverHere();
    const unlinkedUi = await svc.disconnectAndUnlink();
    expect(unlinkedUi.wiped).toBe(true);
    expect(unlinkedUi.takeoverDisplaced).toBe(false);
    expect(unlinkedUi.shellStatus).toBe("disconnected");
    expect(unlinkedUi.lastError).toBeNull();
    expect(unlinkedUi.riskDisclosure.accepted).toBe(false);

    // Calling acceptRiskDisclosure() or signInMnevie() post-unlink cleanly re-initializes without throwing.
    const postUnlinkAccepted = await svc.acceptRiskDisclosure();
    expect(postUnlinkAccepted.wiped).toBe(false);
    expect(postUnlinkAccepted.riskDisclosure.accepted).toBe(true);

    await svc.stop();
    controller.dispose();
  });

  it("surfaces non-restart connection close status codes in lastError and clears lastError on qr", async () => {
    const baseDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-err-"));
    tempDirs.push(baseDir);
    const server = new InMemoryIngestionMockServer({
      now: () => new Date("2026-12-03T10:00:00.000Z"),
    });
    server.seedInstallation({
      installationId: "inst_wa_err_1",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    const bearer = ["test", "wa", "err", "tok01"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_wa_err_1",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const ev = new EventEmitter();
    const { port, transport } = createPortPair();
    const controller = createBaileysWorkerController(port, {
      resolveVersion: async () => [2, 3000, 1057137051],
      socketFactory: () =>
        ({
          ev,
          user: { id: "15550001111:1@s.whatsapp.net", name: "Pat" },
          sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
          resyncAppState: vi.fn().mockResolvedValue(undefined),
          requestPairingCode: vi.fn().mockResolvedValue("ABCD-1234"),
          end: vi.fn(),
          logout: vi.fn().mockResolvedValue(undefined),
        }) as unknown as WASocket,
    });

    const svc = await startWhatsAppConnectorService({
      baseUrl: "https://ingest.mnevie.test/v1",
      personalToken: bearer,
      adapters: createTestAdapters(baseDir),
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
      policyPollIntervalMs: 60_000,
      drainIntervalMs: 60_000,
      heartbeatIntervalMs: 60_000,
      commandPollIntervalMs: 60_000,
      createWorkerTransport: () => transport,
    });
    activeCleanups.push(async () => {
      await svc.stop();
      controller.dispose();
    });

    await svc.acceptRiskDisclosure();
    await svc.startBaileys({ pairingCodeMode: false });

    ev.emit("connection.update", {
      connection: "close",
      lastDisconnect: {
        error: Object.assign(new Error("Connection Failure"), { output: { statusCode: 405 } }),
      },
    });

    await vi.waitFor(
      () => {
        expect(svc.getUiState().lastError).toBe("wa_connection_closed_405");
      },
      { timeout: 5_000 },
    );

    ev.emit("connection.update", { qr: "2@recovered-qr" });
    await vi.waitFor(
      () => {
        expect(svc.getUiState().pairingState).toBe("qr_ready");
        expect(svc.getUiState().lastError).toBeNull();
      },
      { timeout: 5_000 },
    );

    await svc.stop();
    controller.dispose();
  });
});
