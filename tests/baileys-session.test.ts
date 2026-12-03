import crypto from "node:crypto";
import { EventEmitter } from "node:events";
import http from "node:http";
import { Readable } from "node:stream";
import { Boom } from "@hapi/boom";
import {
  DisconnectReason,
  downloadMediaMessage,
  getMediaKeys,
  initAuthCreds,
  type WASocket,
} from "@whiskeysockets/baileys";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  APP_STATE_SYNC_COLLECTIONS,
  BACKOFF_STEPS_MS,
  BaileysPassiveSession,
  createSilentBaileysLogger,
  extractNewsletterName,
} from "../src/worker/baileys-session.js";

afterEach(() => {
  vi.useRealTimers();
});

describe("BaileysPassiveSession", () => {
  it("stays passive (markOnlineOnConnect=false, unavailable presence, resyncAppState) and forwards QR/pairing/metadata", async () => {
    const ev = new EventEmitter();
    const sendPresenceUpdate = vi.fn().mockResolvedValue(undefined);
    const resyncAppState = vi.fn().mockResolvedValue(undefined);
    const requestPairingCode = vi.fn().mockResolvedValue("WXYZ-1234");
    const groupMetadata = vi.fn().mockResolvedValue({
      id: "120363041234567890@g.us",
      subject: "Soccer Parents",
      participants: [{ id: "15551234567@s.whatsapp.net" }],
    });
    const newsletterMetadata = vi.fn().mockResolvedValue({
      id: "120363213688640216@newsletter",
      thread_metadata: { name: { id: "1", text: "Community Updates", update_time: "1" } },
    });
    const getLIDForPN = vi.fn().mockResolvedValue("99887766@lid");
    const getPNForLID = vi.fn().mockResolvedValue("15551234567@s.whatsapp.net");
    const end = vi.fn();

    const capturedConfigs: Array<Record<string, unknown>> = [];
    const creds = initAuthCreds();
    const onQr = vi.fn();
    const onOpen = vi.fn();

    const session = new BaileysPassiveSession({
      loadAuth: async () => ({
        state: {
          creds,
          keys: { get: async () => ({}), set: async () => {} },
        },
        saveCreds: async () => {},
      }),
      socketFactory: (config) => {
        capturedConfigs.push(config as unknown as Record<string, unknown>);
        return {
          ev,
          user: { id: "15550001111:1@s.whatsapp.net", lid: "11223344:2@lid", name: "Pat" },
          sendPresenceUpdate,
          resyncAppState,
          requestPairingCode,
          groupMetadata,
          newsletterMetadata,
          signalRepository: { lidMapping: { getLIDForPN, getPNForLID } },
          end,
          logout: vi.fn().mockResolvedValue(undefined),
        } as unknown as WASocket;
      },
      handlers: { onQr, onOpen },
    });

    await session.connect();
    const capturedConfig = capturedConfigs[0];
    expect(capturedConfig?.markOnlineOnConnect).toBe(false);
    expect(capturedConfig?.printQRInTerminal).toBe(false);
    expect(capturedConfig?.shouldSyncHistoryMessage).toBeUndefined();

    ev.emit("connection.update", { qr: "qr-payload-1" });
    expect(onQr).toHaveBeenCalledWith("qr-payload-1");

    expect(await session.requestPairingCode("15550001111")).toBe("WXYZ-1234");
    expect(requestPairingCode).toHaveBeenCalledWith("15550001111");

    ev.emit("connection.update", { connection: "open" });
    expect(onOpen).toHaveBeenCalledWith(
      expect.objectContaining({
        own: {
          id: "15550001111@s.whatsapp.net",
          lid: "11223344@lid",
          name: "Pat",
        },
      }),
    );
    expect(sendPresenceUpdate).toHaveBeenCalledWith("unavailable");
    expect(resyncAppState).toHaveBeenCalledWith([...APP_STATE_SYNC_COLLECTIONS], false);

    const group = await session.getGroupMetadata("120363041234567890@g.us");
    expect(group).toEqual({
      jid: "120363041234567890@g.us",
      subject: "Soccer Parents",
      participantJids: ["15551234567@s.whatsapp.net"],
    });

    const nl = await session.getNewsletterMetadata("120363213688640216@newsletter");
    expect(nl).toEqual({
      jid: "120363213688640216@newsletter",
      name: "Community Updates",
    });

    const mappings = await session.getCachedLidPnMappings([
      "15551234567@s.whatsapp.net",
      "99887766@lid",
    ]);
    expect(mappings).toEqual([
      { pn: "15551234567@s.whatsapp.net", lid: "99887766@lid" },
      { pn: "15551234567@s.whatsapp.net", lid: "99887766@lid" },
    ]);

    await session.disconnect(false);
    expect(end).toHaveBeenCalled();
  });

  it("handles isNewLogin flush + restartRequired (0ms), exponential backoff, and loggedOut without auto-reconnect", async () => {
    vi.useFakeTimers();

    const firstEv = new EventEmitter();
    const secondEv = new EventEmitter();
    const thirdEv = new EventEmitter();

    const makeMockSocket = (ev: EventEmitter) =>
      ({
        ev,
        sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
        resyncAppState: vi.fn().mockResolvedValue(undefined),
        end: vi.fn(),
        logout: vi.fn().mockResolvedValue(undefined),
      }) as unknown as WASocket;

    const socketFactory = vi
      .fn()
      .mockReturnValueOnce(makeMockSocket(firstEv))
      .mockReturnValueOnce(makeMockSocket(secondEv))
      .mockReturnValueOnce(makeMockSocket(thirdEv));

    const creds = initAuthCreds();
    let releaseSave!: () => void;
    const saveCreds = vi
      .fn()
      .mockImplementationOnce(
        () =>
          new Promise<void>((resolve) => {
            releaseSave = resolve;
          }),
      )
      .mockResolvedValue(undefined);
    const loadAuth = vi.fn(async () => ({
      state: { creds, keys: { get: async () => ({}), set: async () => {} } },
      saveCreds,
    }));

    const onPairingApproved = vi.fn();
    const onClose = vi.fn();
    const onOpen = vi.fn();

    const session = new BaileysPassiveSession({
      loadAuth,
      socketFactory,
      handlers: { onPairingApproved, onClose, onOpen },
    });

    await session.connect();
    expect(socketFactory).toHaveBeenCalledTimes(1);

    // isNewLogin flushes saveCreds before second socket spins up on restartRequired.
    creds.me = { id: "15550001111@s.whatsapp.net", name: "Pat" };
    firstEv.emit("creds.update", { me: creds.me });
    firstEv.emit("connection.update", { isNewLogin: true });
    firstEv.emit("connection.update", {
      connection: "close",
      lastDisconnect: { error: { output: { statusCode: DisconnectReason.restartRequired } } },
    });

    await vi.advanceTimersByTimeAsync(0);
    expect(socketFactory).toHaveBeenCalledTimes(1);
    expect(onPairingApproved).not.toHaveBeenCalled();

    releaseSave();
    await vi.advanceTimersByTimeAsync(0);
    expect(onPairingApproved).toHaveBeenCalledOnce();
    expect(socketFactory).toHaveBeenCalledTimes(2);
    expect(loadAuth).toHaveBeenCalledOnce();

    // Transient disconnect uses BACKOFF_STEPS_MS[0] = 1000ms (since restartRequired consumed backoffIndex 0? Wait: restartRequired uses 0ms, still increments backoffIndex to 1 -> 2000ms; let's verify timer!).
    secondEv.emit("connection.update", {
      connection: "close",
      lastDisconnect: { error: { output: { statusCode: DisconnectReason.connectionLost } } },
    });
    await vi.advanceTimersByTimeAsync(BACKOFF_STEPS_MS[1]!);
    expect(socketFactory).toHaveBeenCalledTimes(3);

    // Opening resets backoff; loggedOut emits loggedOut: true and never reconnects.
    thirdEv.emit("connection.update", { connection: "open" });
    expect(onOpen).toHaveBeenCalledOnce();

    thirdEv.emit("connection.update", {
      connection: "close",
      lastDisconnect: { error: { output: { statusCode: DisconnectReason.loggedOut } } },
    });
    expect(onClose).toHaveBeenLastCalledWith({
      loggedOut: true,
      restartRequired: false,
      statusCode: DisconnectReason.loggedOut,
    });
    expect(session.getState()).toBe("logged_out");

    await vi.advanceTimersByTimeAsync(120_000);
    expect(socketFactory).toHaveBeenCalledTimes(3);
  });

  it("extractNewsletterName handles runtime object, string, top-level, and null", () => {
    expect(extractNewsletterName(null)).toBeNull();
    expect(
      extractNewsletterName({
        id: "1@newsletter",
        thread_metadata: { name: { id: "1", text: "Obj Name", update_time: "1" } },
      } as unknown as Parameters<typeof extractNewsletterName>[0]),
    ).toBe("Obj Name");
    expect(
      extractNewsletterName({
        id: "1@newsletter",
        thread_metadata: { name: "Str Name" },
      } as unknown as Parameters<typeof extractNewsletterName>[0]),
    ).toBe("Str Name");
    expect(
      extractNewsletterName({
        id: "1@newsletter",
        name: "Top Name",
      } as unknown as Parameters<typeof extractNewsletterName>[0]),
    ).toBe("Top Name");
  });

  it("downloadMedia streams bytes, forwards reuploadRequest on 404, destroys oversized streams, enforces timeout, and sanitizes errors", async () => {
    const ev = new EventEmitter();
    const updateMediaMessage = vi.fn(async (msg) => msg);
    let streamDestroyed = false;

    const downloadMediaImpl = vi
      .fn()
      // 1. Happy path + 404 reuploadRequest invocation
      .mockImplementationOnce(async (msg, _type, _opts, ctx) => {
        await ctx!.reuploadRequest(msg);
        return Readable.from([Buffer.from("hello "), Buffer.from("world")]);
      })
      // 2. Oversized stream -> destroyed before buffering remaining chunks
      .mockImplementationOnce(async () => {
        const chunks = [Buffer.alloc(6, 1), Buffer.alloc(6, 2), Buffer.alloc(6, 3)];
        let idx = 0;
        const stream = new Readable({
          read() {
            if (idx < chunks.length) {
              this.push(chunks[idx++]);
            } else {
              this.push(null);
            }
          },
          destroy(err, cb) {
            streamDestroyed = true;
            cb(err);
          },
        });
        return stream;
      })
      // 3. Timeout
      .mockImplementationOnce(async () => {
        const hanging = new Readable({ read() {} });
        return hanging;
      })
      // 4. Raw URL / token error sanitized
      .mockRejectedValueOnce(new Error("GET https://mmg.whatsapp.net/secret?token=abc failed for 15551234567@s.whatsapp.net"));

    const session = new BaileysPassiveSession({
      loadAuth: async () => ({
        state: { creds: initAuthCreds(), keys: { get: async () => ({}), set: async () => {} } },
        saveCreds: async () => {},
      }),
      socketFactory: () =>
        ({
          ev,
          sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
          resyncAppState: vi.fn().mockResolvedValue(undefined),
          updateMediaMessage,
          end: vi.fn(),
          logout: vi.fn().mockResolvedValue(undefined),
        }) as unknown as WASocket,
      downloadMediaImpl,
      handlers: {},
    });

    await session.connect();

    const sampleMsg = {
      key: { remoteJid: "15551234567@s.whatsapp.net", id: "MEDIA_1" },
      message: { imageMessage: { url: "https://mmg.whatsapp.net/1", mediaKey: Buffer.alloc(32, 1) } },
    };

    const bytes = await session.downloadMedia(sampleMsg, { maxBytes: 100 });
    expect(Buffer.from(bytes).toString("utf8")).toBe("hello world");
    expect(updateMediaMessage).toHaveBeenCalledTimes(1);

    await expect(session.downloadMedia(sampleMsg, { maxBytes: 10 })).rejects.toMatchObject({
      code: "wa_media_payload_too_large",
    });
    expect(streamDestroyed).toBe(true);

    await expect(
      session.downloadMedia(sampleMsg, { maxBytes: 100, timeoutMs: 25 }),
    ).rejects.toMatchObject({
      code: "wa_media_download_timeout",
    });

    const sanitizedErr = await session
      .downloadMedia(sampleMsg, { maxBytes: 100 })
      .catch((err: unknown) => err);
    expect((sanitizedErr as { code?: string }).code).toBe("wa_media_download_failed");
    expect((sanitizedErr as Error).message).not.toContain("mmg.whatsapp.net");
    expect((sanitizedErr as Error).message).not.toContain("15551234567");

    await session.disconnect(false);
  });

  it("real Baileys downloadMediaMessage invokes reuploadRequest on HTTP 404/410 and maps reupload failure cleanly", async () => {
    const mediaKey = crypto.randomBytes(32);
    const { cipherKey, iv, macKey } = await getMediaKeys(mediaKey, "image");
    if (!macKey) {
      throw new Error("Expected macKey from getMediaKeys");
    }
    const encryptPayload = (plaintext: Buffer): Buffer => {
      const cipher = crypto.createCipheriv("aes-256-cbc", cipherKey, iv);
      const enc = Buffer.concat([cipher.update(plaintext), cipher.final()]);
      const mac = crypto.createHmac("sha256", macKey).update(iv).update(enc).digest().subarray(0, 10);
      return Buffer.concat([enc, mac]);
    };

    const payload404 = encryptPayload(Buffer.from("real-baileys-404-reupload-payload", "utf8"));
    const payload410 = encryptPayload(Buffer.from("real-baileys-410-reupload-payload", "utf8"));
    const requests: string[] = [];

    const server = http.createServer((req, res) => {
      requests.push(req.url ?? "");
      if (req.url === "/expired-404") {
        res.writeHead(404);
        res.end();
        return;
      }
      if (req.url === "/expired-410") {
        res.writeHead(410);
        res.end();
        return;
      }
      if (req.url === "/fresh-404") {
        res.writeHead(200, { "Content-Type": "application/octet-stream" });
        res.end(payload404);
        return;
      }
      if (req.url === "/fresh-410") {
        res.writeHead(200, { "Content-Type": "application/octet-stream" });
        res.end(payload410);
        return;
      }
      res.writeHead(404);
      res.end();
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address();
    if (!addr || typeof addr === "string") {
      throw new Error("Expected ephemeral TCP port");
    }
    const baseUrl = `http://127.0.0.1:${addr.port}`;

    try {
      let mode: "404_ok" | "410_ok" | "reupload_fail" = "404_ok";
      const updateMediaMessage = vi.fn(async (msg: Parameters<WASocket["updateMediaMessage"]>[0]) => {
        if (mode === "reupload_fail") {
          throw new Boom("Media re-upload failed", { statusCode: 404 });
        }
        const nextPath = mode === "404_ok" ? "/fresh-404" : "/fresh-410";
        return {
          ...msg,
          message: {
            imageMessage: {
              ...(msg.message?.imageMessage ?? {}),
              url: `${baseUrl}${nextPath}`,
            },
          },
        };
      });

      const session = new BaileysPassiveSession({
        loadAuth: async () => ({
          state: { creds: initAuthCreds(), keys: { get: async () => ({}), set: async () => {} } },
          saveCreds: async () => {},
        }),
        socketFactory: () =>
          ({
            ev: new EventEmitter(),
            sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
            resyncAppState: vi.fn().mockResolvedValue(undefined),
            updateMediaMessage,
            end: vi.fn(),
            logout: vi.fn().mockResolvedValue(undefined),
          }) as unknown as WASocket,
        handlers: {},
      });

      await session.connect();

      const bytes404 = await session.downloadMedia(
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "REAL_404" },
          message: { imageMessage: { url: `${baseUrl}/expired-404`, mediaKey } },
        },
        { maxBytes: 1024 },
      );
      expect(Buffer.from(bytes404).toString("utf8")).toBe("real-baileys-404-reupload-payload");
      expect(updateMediaMessage).toHaveBeenCalledTimes(1);

      mode = "410_ok";
      const bytes410 = await session.downloadMedia(
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "REAL_410" },
          message: { imageMessage: { url: `${baseUrl}/expired-410`, mediaKey } },
        },
        { maxBytes: 1024 },
      );
      expect(Buffer.from(bytes410).toString("utf8")).toBe("real-baileys-410-reupload-payload");
      expect(updateMediaMessage).toHaveBeenCalledTimes(2);

      mode = "reupload_fail";
      await expect(
        session.downloadMedia(
          {
            key: { remoteJid: "15551234567@s.whatsapp.net", id: "REAL_FAIL" },
            message: { imageMessage: { url: `${baseUrl}/expired-404`, mediaKey } },
          },
          { maxBytes: 1024 },
        ),
      ).rejects.toMatchObject({ code: "wa_media_not_found" });
      expect(updateMediaMessage).toHaveBeenCalledTimes(3);

      expect(requests).toEqual([
        "/expired-404",
        "/fresh-404",
        "/expired-410",
        "/fresh-410",
        "/expired-404",
      ]);

      await session.disconnect(false);
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("real Baileys downloadMediaMessage survives maxBytes overflow and timeoutMs teardown followed by remote socket reset with zero uncaught errors", async () => {
    const mediaKey = crypto.randomBytes(32);
    const { cipherKey, iv } = await getMediaKeys(mediaKey, "image");
    const cipher = crypto.createCipheriv("aes-256-cbc", cipherKey, iv);
    const largeEncryptedChunk = Buffer.concat([
      cipher.update(Buffer.alloc(1024, 0x41)),
      cipher.final(),
    ]);

    const server = http.createServer((req, res) => {
      if (req.url === "/overflow-then-reset") {
        res.writeHead(200, { "Content-Type": "application/octet-stream" });
        res.write(largeEncryptedChunk);
        const timer = setTimeout(() => {
          req.socket.destroy(new Error("remote reset"));
        }, 80);
        req.on("close", () => clearTimeout(timer));
        return;
      }
      if (req.url === "/slow-partial-then-reset") {
        res.writeHead(200, { "Content-Type": "application/octet-stream" });
        res.write(largeEncryptedChunk.subarray(0, 32));
        const timer = setTimeout(() => {
          req.socket.destroy(new Error("remote reset"));
        }, 120);
        req.on("close", () => clearTimeout(timer));
        return;
      }
      if (req.url === "/hung-headers") {
        const timer = setTimeout(() => {
          if (!res.destroyed) {
            req.socket.destroy(new Error("remote reset"));
          }
        }, 200);
        req.on("close", () => clearTimeout(timer));
        return;
      }
      res.writeHead(404);
      res.end();
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address();
    if (!addr || typeof addr === "string") {
      throw new Error("Expected ephemeral TCP port");
    }
    const baseUrl = `http://127.0.0.1:${addr.port}`;

    const uncaughtErrors: unknown[] = [];
    const unhandledRejections: unknown[] = [];
    const onUncaught = (err: unknown): void => {
      uncaughtErrors.push(err);
    };
    const onUnhandled = (err: unknown): void => {
      unhandledRejections.push(err);
    };
    process.on("uncaughtException", onUncaught);
    process.on("unhandledRejection", onUnhandled);

    try {
      const session = new BaileysPassiveSession({
        loadAuth: async () => ({
          state: { creds: initAuthCreds(), keys: { get: async () => ({}), set: async () => {} } },
          saveCreds: async () => {},
        }),
        socketFactory: () =>
          ({
            ev: new EventEmitter(),
            sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
            resyncAppState: vi.fn().mockResolvedValue(undefined),
            updateMediaMessage: vi.fn(async (m) => m),
            end: vi.fn(),
            logout: vi.fn().mockResolvedValue(undefined),
          }) as unknown as WASocket,
        handlers: {},
      });

      await session.connect();

      await expect(
        session.downloadMedia(
          {
            key: { remoteJid: "15551234567@s.whatsapp.net", id: "REAL_OVERFLOW" },
            message: { imageMessage: { url: `${baseUrl}/overflow-then-reset`, mediaKey } },
          },
          { maxBytes: 100, timeoutMs: 2_000 },
        ),
      ).rejects.toMatchObject({ code: "wa_media_payload_too_large" });

      await expect(
        session.downloadMedia(
          {
            key: { remoteJid: "15551234567@s.whatsapp.net", id: "REAL_TIMEOUT" },
            message: { imageMessage: { url: `${baseUrl}/slow-partial-then-reset`, mediaKey } },
          },
          { maxBytes: 10_000, timeoutMs: 35 },
        ),
      ).rejects.toMatchObject({ code: "wa_media_download_timeout" });

      await expect(
        session.downloadMedia(
          {
            key: { remoteJid: "15551234567@s.whatsapp.net", id: "REAL_HUNG_HEADERS" },
            message: { imageMessage: { url: `${baseUrl}/hung-headers`, mediaKey } },
          },
          { maxBytes: 10_000, timeoutMs: 35 },
        ),
      ).rejects.toMatchObject({ code: "wa_media_download_timeout" });

      // Also verify patched downloadMediaMessage without AbortSignal survives stream.destroy() + remote socket reset.
      const rawStream = await downloadMediaMessage(
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "REAL_NO_SIGNAL" },
          message: { imageMessage: { url: `${baseUrl}/overflow-then-reset`, mediaKey } },
        },
        "stream",
        {},
        {
          reuploadRequest: async (m) => m,
          logger: createSilentBaileysLogger(),
        },
      );
      for await (const chunk of rawStream) {
        expect(Buffer.byteLength(chunk as Buffer)).toBeGreaterThan(0);
        rawStream.destroy();
        break;
      }

      // Allow any delayed socket reset callbacks on the server side to settle.
      await new Promise((resolve) => setTimeout(resolve, 250));

      expect(uncaughtErrors).toEqual([]);
      expect(unhandledRejections).toEqual([]);

      await session.disconnect(false);
    } finally {
      process.off("uncaughtException", onUncaught);
      process.off("unhandledRejection", onUnhandled);
      server.closeAllConnections?.();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("resolves and caches WA Web version, invalidates cache on HTTP 405, and awaits pairing readiness before requestPairingCode", async () => {
    vi.useFakeTimers();

    const ev = new EventEmitter();
    const requestPairingCode = vi.fn().mockResolvedValue("PAIR-5678");
    const end = vi.fn();
    const capturedVersions: unknown[] = [];

    const resolveVersion = vi
      .fn<() => Promise<[number, number, number] | undefined>>()
      .mockResolvedValueOnce([2, 3000, 1057137051])
      .mockResolvedValueOnce([2, 3000, 1057999999]);

    const creds = initAuthCreds();
    const session = new BaileysPassiveSession({
      loadAuth: async () => ({
        state: {
          creds,
          keys: { get: async () => ({}), set: async () => {} },
        },
        saveCreds: async () => {},
      }),
      resolveVersion,
      pairingReadyTimeoutMs: 500,
      socketFactory: (config) => {
        capturedVersions.push(config.version);
        return {
          ev,
          ws: { isOpen: true },
          requestPairingCode,
          end,
          logout: vi.fn().mockResolvedValue(undefined),
          sendPresenceUpdate: vi.fn().mockResolvedValue(undefined),
          resyncAppState: vi.fn().mockResolvedValue(undefined),
        } as unknown as WASocket;
      },
      handlers: {},
      pairingCodeMode: true,
    });

    await session.connect();
    expect(resolveVersion).toHaveBeenCalledTimes(1);
    expect(capturedVersions[0]).toEqual([2, 3000, 1057137051]);

    // requestPairingCode must wait for qr/pairing-ready when ws is present.
    let resolvedCode: string | null = null;
    const pairingPromise = session.requestPairingCode("15550001111").then((code) => {
      resolvedCode = code;
      return code;
    });
    await Promise.resolve();
    expect(requestPairingCode).not.toHaveBeenCalled();
    expect(resolvedCode).toBeNull();

    ev.emit("connection.update", { qr: "qr-handshake-ready" });
    await expect(pairingPromise).resolves.toBe("PAIR-5678");
    expect(requestPairingCode).toHaveBeenCalledWith("15550001111");

    // 515 restartRequired keeps cached version.
    ev.emit("connection.update", {
      connection: "close",
      lastDisconnect: { error: new Boom("restart", { statusCode: DisconnectReason.restartRequired }) },
    });
    await vi.advanceTimersByTimeAsync(0);
    expect(resolveVersion).toHaveBeenCalledTimes(1);
    expect(capturedVersions[1]).toEqual([2, 3000, 1057137051]);

    // 405 invalidates cached version so next reconnect re-fetches.
    ev.emit("connection.update", {
      connection: "close",
      lastDisconnect: { error: new Boom("Connection Failure", { statusCode: 405 }) },
    });
    await vi.advanceTimersByTimeAsync(2_000);
    expect(resolveVersion).toHaveBeenCalledTimes(2);
    expect(capturedVersions[2]).toEqual([2, 3000, 1057999999]);

    // Timeout if qr never arrives after close reset pairingReady=false.
    const timeoutPromise = session.requestPairingCode("15550002222");
    const timeoutExpectation = expect(timeoutPromise).rejects.toThrow(
      /Timed out waiting for WhatsApp pairing readiness/,
    );
    await vi.advanceTimersByTimeAsync(500);
    await timeoutExpectation;

    await session.disconnect(false);
  });
});
