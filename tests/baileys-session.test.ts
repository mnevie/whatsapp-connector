import { EventEmitter } from "node:events";
import { DisconnectReason, initAuthCreds, type WASocket } from "@whiskeysockets/baileys";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  APP_STATE_SYNC_COLLECTIONS,
  BACKOFF_STEPS_MS,
  BaileysPassiveSession,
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
});
