import assert from "node:assert/strict";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { app } from "electron";
import { INGESTION_SCHEMA_VERSION } from "@mnevie/ingestion-protocol";
import {
  ElectronSafeStorageSecretStore,
  SecretStoreUnavailableError,
  createDirectoryAppPaths,
  createInMemorySecretStore,
  getPlatformKind,
} from "@mnevie/connector-kit/platform";
import { EncryptedConnectorStore, EncryptedDatabaseError } from "@mnevie/connector-kit/storage";
import { APP_NAME } from "./index.js";
import { startWhatsAppConnectorService } from "./runtime/whatsapp-connector-service.js";
import { EncryptedSignalStore, serializeWithBufferJson } from "./store/signal-store.js";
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

    return {
      ok: true,
      app: APP_NAME,
      platform: getPlatformKind(),
      electron: process.versions.electron,
      protocolVersion: INGESTION_SCHEMA_VERSION,
      safeStorageAvailable,
      signalStoreOk: true,
      utilityProcessOk: true,
    };
  } finally {
    fs.rmSync(tempDir, { recursive: true, force: true });
  }
}

if (process.env.MNEVIE_ELECTRON_SMOKE === "1") {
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
  void app
    .whenReady()
    .then(async () => {
      const handle = await startWhatsAppConnectorService({
        autoStartWorker: false,
      });
      if (!handle.acquired) {
        app.exit(0);
      }
    })
    .catch((err) => {
      console.error("WhatsApp connector startup failed:", err);
      app.exit(1);
    });
}
