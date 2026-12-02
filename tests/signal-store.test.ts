import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { proto } from "@whiskeysockets/baileys";
import { createInMemorySecretStore } from "@mnevie/connector-kit/platform";
import {
  EncryptedConnectorStore,
  EncryptedDatabaseError,
  SQLITE_DEK_SECRET_KEY,
} from "@mnevie/connector-kit/storage";
import { afterEach, describe, expect, it } from "vitest";
import {
  EncryptedSignalStore,
  serializeWithBufferJson,
  type SignalKeyBatchEntry,
} from "../src/store/signal-store.js";

const tempDirs: string[] = [];

function makeTempDbPath(): string {
  const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-sigstore-"));
  tempDirs.push(dir);
  return path.join(dir, "connector.db");
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

describe("EncryptedSignalStore", () => {
  it("persists 812 pre-keys atomically in 1 transaction with BufferJSON and AppStateSyncKeyData hydration", async () => {
    const dbPath = makeTempDbPath();
    const secretStore = createInMemorySecretStore();
    const store = await EncryptedConnectorStore.open({ dbPath, secretStore });
    const signalStore = await EncryptedSignalStore.open({ store, secretStore });

    const { state, saveCreds } = signalStore.createAuthenticationState();
    state.creds.me = { id: "15550001111@s.whatsapp.net", name: "Pat" };
    await saveCreds();

    // Absorb 812 pre-key startup burst in a single batched SQLite transaction.
    const entries: SignalKeyBatchEntry[] = [];
    for (let i = 1; i <= 812; i += 1) {
      entries.push({
        category: "pre-key",
        id: String(i),
        valueJson: serializeWithBufferJson({
          public: Uint8Array.from([1, 2, i & 0xff]),
          private: Buffer.from(`priv-${i}`),
        }),
      });
    }
    const batchRes = signalStore.setKeysJsonBatched(entries);
    expect(batchRes).toEqual({ written: 812, deleted: 0, transactions: 1 });
    expect(signalStore.countSignalKeys("pre-key")).toBe(812);

    // Store an app-state-sync-key and verify proto hydration on keys.get.
    const syncKeyId = "AAAA/123:key";
    await state.keys.set({
      "app-state-sync-key": {
        [syncKeyId]: {
          keyData: Uint8Array.from([10, 20, 30, 40]),
          fingerprint: { rawId: 7, currentIndex: 1, deviceIndexes: [0, 1] },
          timestamp: 1700000000,
        },
      },
    });

    signalStore.close();
    store.close();

    // Reopen and verify BufferJSON + AppStateSyncKeyData prototype hydration.
    const reopenedStore = await EncryptedConnectorStore.open({ dbPath, secretStore });
    const reopenedSignal = await EncryptedSignalStore.open({ store: reopenedStore, secretStore });
    const reloaded = reopenedSignal.createAuthenticationState();

    expect(reloaded.state.creds.me?.id).toBe("15550001111@s.whatsapp.net");
    expect(Buffer.isBuffer(reloaded.state.creds.noiseKey.public) || reloaded.state.creds.noiseKey.public instanceof Uint8Array).toBe(true);

    const loadedPreKeys = await reloaded.state.keys.get("pre-key", ["1", "400", "812"]);
    expect(Object.keys(loadedPreKeys)).toEqual(["1", "400", "812"]);
    expect(Buffer.from(loadedPreKeys["812"]!.private).toString("utf8")).toBe("priv-812");

    const loadedSyncKeys = await reloaded.state.keys.get("app-state-sync-key", [syncKeyId]);
    const hydrated = loadedSyncKeys[syncKeyId]!;
    expect(hydrated).toBeInstanceOf(proto.Message.AppStateSyncKeyData);
    expect(Buffer.from(hydrated.keyData!).toString("hex")).toBe("0a141e28");

    // Verify null deletion in keys.set.
    await reloaded.state.keys.set({ "pre-key": { "1": null } });
    const afterDelete = await reloaded.state.keys.get("pre-key", ["1", "2"]);
    expect(afterDelete["1"]).toBeUndefined();
    expect(afterDelete["2"]).toBeDefined();

    reopenedSignal.close();
    reopenedStore.close();
  });

  it("fails closed when DEK is missing or wrong, and preserves spool on clearWhatsAppAuthState", async () => {
    const dbPath = makeTempDbPath();
    const secretStore = createInMemorySecretStore();
    const store = await EncryptedConnectorStore.open({ dbPath, secretStore });
    const signalStore = await EncryptedSignalStore.open({ store, secretStore });

    store.enqueueSpoolEvent({
      sourceEventId: "evt_keep_on_logout",
      kind: "message.created",
      payloadJson: JSON.stringify({ keep: true }),
    });
    signalStore.saveCredsJson(serializeWithBufferJson({ registered: true }));
    signalStore.setKeysJsonBatched([
      { category: "session", id: "15551234567:0", valueJson: JSON.stringify({ ok: true }) },
    ]);

    // Wrong DEK fails closed.
    const wrongSecrets = createInMemorySecretStore({ [SQLITE_DEK_SECRET_KEY]: "ff".repeat(32) });
    await expect(
      EncryptedSignalStore.open({ store, secretStore: wrongSecrets }),
    ).rejects.toMatchObject({
      name: "EncryptedDatabaseError",
      code: "wrong_key_or_corrupt",
    });

    // Missing DEK fails closed.
    const emptySecrets = createInMemorySecretStore();
    await expect(
      EncryptedSignalStore.open({ store, secretStore: emptySecrets }),
    ).rejects.toThrow(EncryptedDatabaseError);

    // clearWhatsAppAuthState resets WA auth/signal keys while preserving outbound_spool.
    const cleared = signalStore.clearWhatsAppAuthState();
    expect(cleared.deletedRows).toBeGreaterThanOrEqual(2);
    expect(signalStore.loadCredsJson()).toBeNull();
    expect(signalStore.countSignalKeys()).toBe(0);
    expect(store.getSpoolStats().count).toBe(1);

    // Close signalStore before wipeLocalState so SQLite handles release cleanly.
    signalStore.close();
    await store.wipeLocalState();
    expect(fs.existsSync(dbPath)).toBe(false);
    expect(fs.existsSync(`${dbPath}-wal`)).toBe(false);
    expect(fs.existsSync(`${dbPath}-shm`)).toBe(false);
  });

  it("preserves injective Signal key IDs without collision between ':'/'-' and '/'/'__'", async () => {
    const dbPath = makeTempDbPath();
    const secretStore = createInMemorySecretStore();
    const store = await EncryptedConnectorStore.open({ dbPath, secretStore });
    const signalStore = await EncryptedSignalStore.open({ store, secretStore });

    signalStore.setKeysJsonBatched([
      { category: "session", id: "15550001:1", valueJson: JSON.stringify({ who: "colon" }) },
      { category: "session", id: "15550001-1", valueJson: JSON.stringify({ who: "dash" }) },
      { category: "app-state-sync-key", id: "foo/bar", valueJson: JSON.stringify({ keyData: "slash" }) },
      { category: "app-state-sync-key", id: "foo__bar", valueJson: JSON.stringify({ keyData: "underscores" }) },
    ]);

    const sessions = signalStore.getKeysJson("session", ["15550001:1", "15550001-1"]);
    expect(JSON.parse(sessions["15550001:1"]!)).toEqual({ who: "colon" });
    expect(JSON.parse(sessions["15550001-1"]!)).toEqual({ who: "dash" });

    const syncKeys = signalStore.getKeysJson("app-state-sync-key", ["foo/bar", "foo__bar"]);
    expect(JSON.parse(syncKeys["foo/bar"]!)).toEqual({ keyData: "slash" });
    expect(JSON.parse(syncKeys["foo__bar"]!)).toEqual({ keyData: "underscores" });

    signalStore.close();
    store.close();
  });
});
