import { EventEmitter } from "node:events";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { Readable } from "node:stream";
import { type WASocket } from "@whiskeysockets/baileys";
import { createInMemorySecretStore } from "@mnevie/connector-kit/platform";
import { EncryptedConnectorStore } from "@mnevie/connector-kit/storage";
import { afterEach, describe, expect, it, vi } from "vitest";
import { EncryptedSignalStore, serializeWithBufferJson } from "../src/store/signal-store.js";
import { createBaileysWorkerController } from "../src/worker/baileys-worker.js";
import { BaileysWorkerBridge } from "../src/worker/electron-worker-host.js";
import type { ParentPortLike, WorkerTransport } from "../src/worker/ipc-protocol.js";

const tempDirs: string[] = [];

function makeTempDbPath(): string {
  const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-ipc-"));
  tempDirs.push(dir);
  return path.join(dir, "connector.db");
}

afterEach(() => {
  while (tempDirs.length > 0) {
    fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

function createInMemoryPortAndTransport(): {
  port: ParentPortLike;
  transport: WorkerTransport;
  emitExit: (code: number) => void;
} {
  const toWorker = new EventEmitter();
  const toMain = new EventEmitter();

  const port: ParentPortLike = {
    postMessage(msg: unknown) {
      queueMicrotask(() => toMain.emit("message", msg));
    },
    on(_event: "message", listener: (ev: { data: unknown }) => void) {
      toWorker.on("message", listener);
    },
    off(_event: "message", listener: (ev: { data: unknown }) => void) {
      toWorker.off("message", listener);
    },
  };

  const transport: WorkerTransport = {
    postMessage(msg: unknown) {
      queueMicrotask(() => toWorker.emit("message", { data: msg }));
    },
    onMessage(listener: (msg: unknown) => void) {
      toMain.on("message", listener);
      return () => toMain.off("message", listener);
    },
    onExit(listener: (code: number) => void) {
      toMain.on("exit", listener);
      return () => toMain.off("exit", listener);
    },
    kill() {
      return true;
    },
  };

  return {
    port,
    transport,
    emitExit: (code: number) => toMain.emit("exit", code),
  };
}

describe("Baileys IPC worker controller + main bridge", () => {
  it("routes keys_get, 812-key batched keys_set, creds_update, and metadata RPCs over IPC", async () => {
    const dbPath = makeTempDbPath();
    const secretStore = createInMemorySecretStore();
    const store = await EncryptedConnectorStore.open({ dbPath, secretStore });
    const signalStore = await EncryptedSignalStore.open({ store, secretStore });

    const { port, transport } = createInMemoryPortAndTransport();
    const ev = new EventEmitter();
    let socketAuth: {
      creds: { me?: { id: string; name?: string } };
      keys: {
        get: (type: string, ids: string[]) => Promise<Record<string, unknown>>;
        set: (data: Record<string, Record<string, unknown>>) => Promise<void>;
      };
    } | null = null;

    const controller = createBaileysWorkerController(port, {
      downloadMediaImpl: async (msg) => {
        if (msg.key?.id === "MEDIA_TOO_BIG") {
          return Readable.from([Buffer.alloc(16, 7)]);
        }
        return Readable.from([Buffer.from("ipc-media-bytes")]);
      },
      socketFactory: (config) => {
        socketAuth = config.auth as unknown as typeof socketAuth;
        return {
          ev,
          user: { id: "15550001111@s.whatsapp.net", lid: "11223344@lid", name: "Pat" },
          sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
          resyncAppState: vi.fn().mockResolvedValue(undefined),
          updateMediaMessage: vi.fn(async (m) => m),
          requestPairingCode: vi.fn().mockResolvedValue("PAIR-8899"),
          groupMetadata: vi.fn().mockResolvedValue({
            id: "120363041234567890@g.us",
            subject: "Family",
            participants: [{ id: "15551234567@s.whatsapp.net" }],
          }),
          newsletterMetadata: vi.fn().mockResolvedValue({
            id: "120363213688640216@newsletter",
            thread_metadata: { name: { text: "Announcements" } },
          }),
          signalRepository: {
            lidMapping: {
              getLIDForPN: vi.fn().mockResolvedValue("99887766@lid"),
              getPNForLID: vi.fn().mockResolvedValue("15551234567@s.whatsapp.net"),
            },
          },
          end: vi.fn(),
          logout: vi.fn().mockResolvedValue(undefined),
        } as unknown as WASocket;
      },
    });

    const receivedQr: string[] = [];
    const connections: Array<{ state: string; ownId?: string }> = [];

    const bridge = new BaileysWorkerBridge({
      transport,
      handlers: {
        onKeysGet: (category, ids) => signalStore.getKeysJson(category, ids),
        onKeysSet: (entries) => {
          signalStore.setKeysJsonBatched(entries);
        },
        onCredsUpdate: (credsJson) => {
          signalStore.saveCredsJson(credsJson);
        },
        onQr: (qr) => receivedQr.push(qr),
        onConnection: (c) => {
          connections.push({ state: c.state, ownId: c.own?.id });
        },
      },
    });

    await bridge.waitUntilReady();
    expect(await bridge.ping()).toBe(true);

    await bridge.start(signalStore.loadCredsJson());
    expect(socketAuth).not.toBeNull();

    // Simulate 812 pre-key startup burst from worker -> IPC -> single-tx SQLCipher store.
    const preKeyBatch: Record<string, { public: Uint8Array; private: Uint8Array }> = {};
    for (let i = 1; i <= 812; i += 1) {
      preKeyBatch[String(i)] = {
        public: Uint8Array.from([1, i & 0xff]),
        private: Uint8Array.from([2, i & 0xff]),
      };
    }
    await socketAuth!.keys.set({ "pre-key": preKeyBatch });
    expect(signalStore.countSignalKeys("pre-key")).toBe(812);

    const fetched = await socketAuth!.keys.get("pre-key", ["1", "812"]);
    expect(Object.keys(fetched)).toEqual(["1", "812"]);

    // Verify creds.update over IPC persists to encrypted SQLite.
    socketAuth!.creds.me = { id: "15550001111@s.whatsapp.net", name: "Pat" };
    ev.emit("creds.update", { me: socketAuth!.creds.me });
    await new Promise((r) => setTimeout(r, 20));
    expect(signalStore.loadCredsJson()).toContain("15550001111@s.whatsapp.net");

    // Verify QR, pairing code, open, and metadata RPCs.
    ev.emit("connection.update", { qr: "qr-code-ipc" });
    await new Promise((r) => setTimeout(r, 10));
    expect(receivedQr).toEqual(["qr-code-ipc"]);

    expect(await bridge.requestPairingCode("15550001111")).toBe("PAIR-8899");

    ev.emit("connection.update", { connection: "open" });
    await new Promise((r) => setTimeout(r, 10));
    expect(connections).toEqual([{ state: "open", ownId: "15550001111@s.whatsapp.net" }]);

    expect(await bridge.getGroupMetadata("120363041234567890@g.us")).toEqual({
      jid: "120363041234567890@g.us",
      subject: "Family",
      participantJids: ["15551234567@s.whatsapp.net"],
    });
    expect(await bridge.getNewsletterMetadata("120363213688640216@newsletter")).toEqual({
      jid: "120363213688640216@newsletter",
      name: "Announcements",
    });
    expect(await bridge.getLidPnMappings(["15551234567@s.whatsapp.net"])).toEqual([
      { pn: "15551234567@s.whatsapp.net", lid: "99887766@lid" },
    ]);

    const downloaded = await bridge.downloadMedia(
      {
        key: { remoteJid: "15551234567@s.whatsapp.net", id: "MEDIA_OK" },
        message: { imageMessage: { url: "https://mmg.whatsapp.net/ok", mediaKey: Buffer.alloc(32, 1) } },
      },
      { maxBytes: 1024, timeoutMs: 5_000 },
    );
    expect(Buffer.from(downloaded).toString("utf8")).toBe("ipc-media-bytes");

    await expect(
      bridge.downloadMedia(
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "MEDIA_TOO_BIG" },
          message: { imageMessage: { url: "https://mmg.whatsapp.net/big", mediaKey: Buffer.alloc(32, 1) } },
        },
        { maxBytes: 8, timeoutMs: 5_000 },
      ),
    ).rejects.toMatchObject({
      code: "wa_media_payload_too_large",
    });

    await bridge.stop(false);
    bridge.dispose();
    controller.dispose();
    signalStore.close();
    store.close();
  });

  it("rejects in-flight RPCs cleanly if worker exits unexpectedly", async () => {
    const { port, transport, emitExit } = createInMemoryPortAndTransport();
    // Do not reply to ping; simulate crash exit.
    void port;

    const onExit = vi.fn();
    const bridge = new BaileysWorkerBridge({
      transport,
      handlers: {
        onKeysGet: () => ({}),
        onKeysSet: () => {},
        onCredsUpdate: () => {},
        onExit,
      },
    });

    const pingPromise = bridge.ping();
    emitExit(1);

    await expect(pingPromise).rejects.toThrow(/exited with code 1/);
    expect(onExit).toHaveBeenCalledWith(1);
    bridge.dispose();

    // Also verify serializeWithBufferJson export works in worker path.
    expect(serializeWithBufferJson({ buf: Buffer.from("ok") })).toContain("Buffer");
  });

  it("does not emit unhandledRejection if bridge.dispose() runs while onKeysSet/onKeysGet/onCredsUpdate are pending", async () => {
    const toMain = new EventEmitter();
    const transport: WorkerTransport = {
      postMessage() {},
      onMessage(listener) {
        toMain.on("message", listener);
        return () => toMain.off("message", listener);
      },
      onExit(listener) {
        toMain.on("exit", listener);
        return () => toMain.off("exit", listener);
      },
      kill() {
        return true;
      },
    };

    let resolveKeysSet!: () => void;
    let rejectKeysGet!: (err: Error) => void;
    let resolveCreds!: () => void;

    const bridge = new BaileysWorkerBridge({
      transport,
      handlers: {
        onKeysGet: () =>
          new Promise<Record<string, string>>((_resolve, reject) => {
            rejectKeysGet = reject;
          }),
        onKeysSet: () =>
          new Promise<void>((resolve) => {
            resolveKeysSet = resolve;
          }),
        onCredsUpdate: () =>
          new Promise<void>((resolve) => {
            resolveCreds = resolve;
          }),
      },
    });

    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => {
      unhandled.push(reason);
    };
    process.on("unhandledRejection", onUnhandled);

    try {
      toMain.emit("message", {
        type: "keys_set",
        requestId: "req-keys-set-1",
        entries: [{ category: "pre-key", id: "1", valueJson: "{}" }],
      });
      toMain.emit("message", {
        type: "keys_get",
        requestId: "req-keys-get-1",
        category: "pre-key",
        ids: ["1"],
      });
      toMain.emit("message", {
        type: "creds_update",
        requestId: "req-creds-1",
        credsJson: "{}",
      });

      bridge.dispose();

      resolveKeysSet();
      rejectKeysGet(new Error("late failure"));
      resolveCreds();

      await new Promise((r) => setTimeout(r, 30));
      expect(unhandled).toEqual([]);
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
  });
});
