import assert from "node:assert/strict";
import fs from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { app, BrowserWindow, ipcMain } from "electron";
import { INGESTION_SCHEMA_VERSION } from "@mnevie/ingestion-protocol";
import { createContentFreeCrashReporter } from "@mnevie/connector-kit/diagnostics";
import {
  ElectronSafeStorageSecretStore,
  SecretStoreUnavailableError,
  createDirectoryAppPaths,
  createInMemorySecretStore,
  getPlatformKind,
} from "@mnevie/connector-kit/platform";
import { EncryptedConnectorStore, EncryptedDatabaseError } from "@mnevie/connector-kit/storage";
import { APP_NAME } from "./index.js";
import {
  WHATSAPP_CONNECTOR_APP_ID,
  WHATSAPP_CONNECTOR_VERSION,
  createWhatsAppAutoUpdaterAdapter,
  loadElectronAutoUpdater,
  startWhatsAppConnectorService,
  type WhatsAppConnectorServiceHandle,
} from "./runtime/whatsapp-connector-service.js";
import { EncryptedSignalStore, serializeWithBufferJson } from "./store/signal-store.js";
import {
  CONTROL_WINDOW_WEB_PREFERENCES,
  createControlWindowController,
  resolveControlWindowAssetPaths,
} from "./ui/control-window.js";
import {
  BaileysWorkerBridge,
  createElectronUtilityProcessTransport,
} from "./worker/electron-worker-host.js";

async function runWhatsAppElectronSmoke(): Promise<{
  ok: true;
  app: typeof APP_NAME;
  platform: string;
  electron: string | undefined;
  protocolVersion: typeof INGESTION_SCHEMA_VERSION;
  safeStorageAvailable: boolean;
  signalStoreOk: boolean;
  utilityProcessOk: boolean;
  uiSandboxOk: boolean;
  updaterOk: boolean;
}> {
  const tempDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-smoke-"));
  try {
    const paths = createDirectoryAppPaths(tempDir);
    const osSecretStore = new ElectronSafeStorageSecretStore({
      secretsDir: paths.secretsDir,
    });

    let safeStorageAvailable = false;
    try {
      await osSecretStore.setSecret("wa_smoke_key", "wa_smoke_val");
      assert.equal(await osSecretStore.getSecret("wa_smoke_key"), "wa_smoke_val");
      await osSecretStore.clearAll();
      safeStorageAvailable = true;
    } catch (err) {
      if (!(err instanceof SecretStoreUnavailableError)) {
        throw err;
      }
      safeStorageAvailable = false;
    }

    const secretStore = safeStorageAvailable ? osSecretStore : createInMemorySecretStore();
    const store = await EncryptedConnectorStore.open({
      dbPath: paths.dbPath,
      secretStore,
    });
    const signalStore = await EncryptedSignalStore.open({
      store,
      secretStore,
    });

    const batchRes = signalStore.setKeysJsonBatched([
      {
        category: "pre-key",
        id: "smoke-1",
        valueJson: serializeWithBufferJson({
          public: Buffer.from("pub-smoke"),
          private: Buffer.from("priv-smoke"),
        }),
      },
    ]);
    assert.equal(batchRes.written, 1);
    assert.equal(batchRes.transactions, 1);
    signalStore.close();
    store.close();

    // Verify fail-closed wrong DEK rejection on SignalStore.
    let wrongKeyRejected = false;
    const wrongSecretStore = createInMemorySecretStore({
      sqlite_dek_v1: "aa".repeat(32),
    });
    try {
      await EncryptedConnectorStore.open({
        dbPath: paths.dbPath,
        secretStore: wrongSecretStore,
      });
    } catch (err) {
      if (err instanceof EncryptedDatabaseError && err.sqliteCode === "SQLITE_NOTADB") {
        wrongKeyRejected = true;
      } else {
        throw err;
      }
    }
    assert.equal(wrongKeyRejected, true);

    const reopened = await EncryptedConnectorStore.open({
      dbPath: paths.dbPath,
      secretStore,
    });
    await reopened.wipeLocalState();
    assert.equal(fs.existsSync(paths.dbPath), false);

    // Verify Electron ESM utilityProcess worker launch and ping round-trip.
    const bridge = new BaileysWorkerBridge({
      transport: createElectronUtilityProcessTransport({
        serviceName: "mnevie-whatsapp-baileys-smoke",
      }),
      handlers: {
        onKeysGet: () => ({}),
        onKeysSet: () => {},
        onCredsUpdate: () => {},
      },
    });
    try {
      await bridge.waitUntilReady(10_000);
      const pingOk = await bridge.ping();
      assert.equal(pingOk, true);
    } finally {
      bridge.dispose();
    }

    // Verify sandboxed UI HTML + CSP + CJS preload bridge in hidden BrowserWindow.
    const { appHtmlPath, preloadPath } = resolveControlWindowAssetPaths();
    assert.equal(fs.existsSync(appHtmlPath), true, `Missing UI HTML: ${appHtmlPath}`);
    assert.equal(fs.existsSync(preloadPath), true, `Missing CJS preload: ${preloadPath}`);
    const htmlContent = fs.readFileSync(appHtmlPath, "utf8");
    assert.match(
      htmlContent,
      /default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'none';/,
    );
    const preloadContent = fs.readFileSync(preloadPath, "utf8");
    assert.equal(/\bexport\s+/.test(preloadContent), false);

    ipcMain.removeHandler("wa:get-state");
    ipcMain.handle("wa:get-state", async () => ({
      clientVersion: WHATSAPP_CONNECTOR_VERSION,
      shellStatus: "disconnected",
      statusDetail: null,
      accountLabel: null,
      authState: "signed_out",
      installationId: null,
      generation: 1,
      queuedEvents: 0,
      queueAgeSec: 0,
      riskDisclosure: { accepted: false, version: "2026-12-01", acceptedAtIso: null },
      syncSettings: { mode: "live", backfillDays: 7, localCapturePaused: false },
      localFilterMode: "opt_out",
      serverFilterMode: null,
      pairingState: "idle",
      qrDataUrl: null,
      pairingCode: null,
      lastSeenAtIso: null,
      offlineSinceIso: null,
      offlineDurationSec: 0,
      offlineNudgeActive: false,
      wiped: false,
      takeoverDisplaced: false,
      updateRequiredMinVersion: null,
      updaterStatus: { state: "idle" },
      lastPolicySyncAtIso: null,
      chats: [],
      lastError: null,
      webChannelSettingsUrl: "https://mnevie.com/settings/whatsapp-channels",
    }));

    const smokeWin = new BrowserWindow({
      show: false,
      webPreferences: {
        ...CONTROL_WINDOW_WEB_PREFERENCES,
        preload: preloadPath,
      },
    });
    try {
      await smokeWin.loadFile(appHtmlPath);
      const bridgeCheck = (await smokeWin.webContents.executeJavaScript(
        `(() => ({
          hasBridge: typeof window.mnevieWhatsApp === "object" && typeof window.mnevieWhatsApp.acceptRiskDisclosure === "function",
          noProcess: typeof process === "undefined",
          noRequire: typeof require === "undefined",
          noIpcRenderer: typeof window.ipcRenderer === "undefined"
        }))()`,
      )) as {
        hasBridge: boolean;
        noProcess: boolean;
        noRequire: boolean;
        noIpcRenderer: boolean;
      };
      assert.equal(bridgeCheck.hasBridge, true);
      assert.equal(bridgeCheck.noProcess, true);
      assert.equal(bridgeCheck.noRequire, true);
      assert.equal(bridgeCheck.noIpcRenderer, true);
    } finally {
      ipcMain.removeHandler("wa:get-state");
      if (!smokeWin.isDestroyed()) {
        smokeWin.destroy();
      }
    }

    // Verify ElectronAutoUpdaterAdapter resolves a valid electron-updater singleton (MacUpdater/NsisUpdater) in Electron ESM.
    const resolvedUpdater = await loadElectronAutoUpdater();
    assert.equal(typeof resolvedUpdater, "object");
    assert.notEqual(resolvedUpdater, null);
    assert.equal(typeof resolvedUpdater.checkForUpdates, "function");
    assert.equal(typeof resolvedUpdater.downloadUpdate, "function");
    assert.equal(typeof resolvedUpdater.quitAndInstall, "function");

    const rejectServer = net.createServer((socket) => socket.destroy());
    await new Promise<void>((resolve, reject) => {
      rejectServer.once("error", reject);
      rejectServer.listen(0, "127.0.0.1", () => resolve());
    });
    try {
      const addr = rejectServer.address();
      assert.ok(addr && typeof addr !== "string", "Expected ephemeral local TCP port");
      const testFeedUrl = `https://127.0.0.1:${addr.port}/updates`;
      const updaterAdapter = createWhatsAppAutoUpdaterAdapter({
        currentVersion: WHATSAPP_CONNECTOR_VERSION,
        feedUrl: testFeedUrl,
      });
      resolvedUpdater.autoDownload = true;
      try {
        await updaterAdapter.checkForUpdates();
      } catch (err) {
        if (err instanceof TypeError) {
          throw err;
        }
      }
      assert.equal(resolvedUpdater.autoDownload, false);
      assert.equal(resolvedUpdater.allowDowngrade, false);
      if (typeof resolvedUpdater.getFeedURL === "function") {
        assert.ok(resolvedUpdater.getFeedURL());
      }
    } finally {
      await new Promise<void>((resolve) => rejectServer.close(() => resolve()));
    }

    return {
      ok: true,
      app: APP_NAME,
      platform: getPlatformKind(),
      electron: process.versions.electron,
      protocolVersion: INGESTION_SCHEMA_VERSION,
      safeStorageAvailable,
      signalStoreOk: true,
      utilityProcessOk: true,
      uiSandboxOk: true,
      updaterOk: true,
    };
  } finally {
    fs.rmSync(tempDir, { recursive: true, force: true });
  }
}

if (process.env.MNEVIE_ELECTRON_SMOKE === "1") {
  app.on("window-all-closed", () => {
    // Keep smoke process alive after temporary BrowserWindow disposal until smoke checks complete.
  });

  const timeout = setTimeout(() => {
    console.error("Electron smoke timed out waiting for app.whenReady() / checks");
    app.exit(1);
  }, 20_000);

  void app
    .whenReady()
    .then(() => runWhatsAppElectronSmoke())
    .then((summary) => {
      clearTimeout(timeout);
      console.log(JSON.stringify(summary));
      app.exit(0);
    })
    .catch((err) => {
      clearTimeout(timeout);
      console.error("Electron smoke failed:", err);
      app.exit(1);
    });
} else {
  let isQuitting = false;
  let activeHandle: WhatsAppConnectorServiceHandle | null = null;
  let controlWindow: ReturnType<typeof createControlWindowController> | null = null;

  const crashReporter = createContentFreeCrashReporter({
    appId: WHATSAPP_CONNECTOR_APP_ID,
    clientVersion: WHATSAPP_CONNECTOR_VERSION,
    getContext: () => {
      const ui = activeHandle?.getUiState();
      return {
        installationId: ui?.installationId ?? null,
        deviceId: "wa-desktop-1",
        counters: ui
          ? {
              queuedEvents: ui.queuedEvents,
              queueAgeSec: ui.queueAgeSec,
            }
          : undefined,
      };
    },
    writeReport: (report) => {
      const crashDir = activeHandle?.adapters?.paths.crashDir;
      if (!crashDir) return;
      fs.mkdirSync(crashDir, { recursive: true, mode: 0o700 });
      const stamp = report.occurredAt.replace(/[:.]/g, "-");
      const filePath = path.join(crashDir, `crash-${stamp}.json`);
      fs.writeFileSync(filePath, JSON.stringify(report, null, 2), { mode: 0o600 });
    },
  });

  process.on("uncaughtException", (err) => {
    void crashReporter.captureException(err).catch(() => {});
  });
  process.on("unhandledRejection", (reason) => {
    void crashReporter.captureException(reason).catch(() => {});
  });

  app.on("window-all-closed", () => {
    // Registering a non-quitting listener keeps the menu-bar / tray daemon alive when windows close.
  });

  app.on("before-quit", (event) => {
    if (!isQuitting) {
      isQuitting = true;
      event.preventDefault();
      controlWindow?.dispose();
      void Promise.resolve(activeHandle?.stop())
        .catch(() => {})
        .finally(() => {
          app.quit();
        });
    }
  });

  app.on("activate", () => {
    void controlWindow?.open("overview");
  });

  void app
    .whenReady()
    .then(async () => {
      const handle = await startWhatsAppConnectorService({
        autoStartWorker: false,
      });
      if (!handle.acquired) {
        isQuitting = true;
        app.exit(0);
        return;
      }
      activeHandle = handle;
      controlWindow = createControlWindowController({
        service: handle,
        isQuitting: () => isQuitting,
      });
      handle.setWindowOpener((tab) => controlWindow!.open(tab));

      const uiState = handle.getUiState();
      if (uiState.riskDisclosure.accepted && handle.signalStore?.loadCredsJson()) {
        await handle.startBaileys();
      } else {
        await controlWindow.open("overview");
      }
    })
    .catch((err) => {
      void crashReporter.captureException(err).catch(() => {});
      console.error("WhatsApp connector startup failed:", err);
      app.exit(1);
    });
}
