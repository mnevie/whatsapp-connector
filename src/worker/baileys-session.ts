import type { Readable } from "node:stream";
import type { Boom } from "@hapi/boom";
import makeWASocket, {
  DisconnectReason,
  downloadMediaMessage,
  fetchLatestBaileysVersion,
  fetchLatestWaWebVersion,
  jidNormalizedUser,
  type AuthenticationState,
  type BaileysEventMap,
  type GroupMetadata,
  type LIDMapping,
  type MediaDownloadOptions,
  type NewsletterMetadata,
  type UserFacingSocketConfig,
  type WAMessage,
  type WASocket,
  type WAVersion,
} from "@whiskeysockets/baileys";
import type { ILogger } from "@whiskeysockets/baileys/lib/Utils/logger.js";
import type {
  GroupMetadataSummary,
  NewsletterMetadataSummary,
  OwnIdentityInfo,
} from "./ipc-protocol.js";

export const BACKOFF_STEPS_MS = [1_000, 2_000, 5_000, 10_000, 30_000, 60_000] as const;

export const APP_STATE_SYNC_COLLECTIONS = [
  "critical_block",
  "critical_unblock_low",
  "regular_high",
  "regular_low",
  "regular",
] as const;

export function createSilentBaileysLogger(): ILogger {
  const noop = (): void => {};
  const logger: ILogger = {
    level: "silent",
    child: () => logger,
    trace: noop,
    debug: noop,
    info: noop,
    warn: noop,
    error: noop,
  };
  return logger;
}

function withTimeout<T>(promise: Promise<T>, ms: number): Promise<T> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`Timed out after ${ms}ms`)), ms);
    promise.then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (error: unknown) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

export function extractNewsletterName(metadata: NewsletterMetadata | null): string | null {
  if (!metadata) return null;

  const threadName: unknown = metadata.thread_metadata?.name;
  if (typeof threadName === "string" && threadName) return threadName;
  if (threadName && typeof threadName === "object" && "text" in threadName) {
    const text = (threadName as { text?: unknown }).text;
    if (typeof text === "string" && text) return text;
  }

  const topName = (metadata as { name?: unknown }).name;
  return typeof topName === "string" && topName ? topName : null;
}

export interface BaileysSessionHandlers {
  onQr?: (qr: string) => void;
  onPairingReady?: () => void;
  onPairingApproved?: () => Promise<void> | void;
  onOpen?: (params: { connectedAtIso: string; own?: OwnIdentityInfo }) => void;
  onClose?: (params: {
    loggedOut: boolean;
    restartRequired: boolean;
    statusCode?: number;
  }) => void;
  onHistorySet?: (event: BaileysEventMap["messaging-history.set"]) => void;
  onHistoryStatus?: (event: BaileysEventMap["messaging-history.status"]) => void;
  onMessagesUpsert?: (event: BaileysEventMap["messages.upsert"]) => void;
  onMessagesUpdate?: (updates: BaileysEventMap["messages.update"]) => void;
  onMessagesDelete?: (deletion: BaileysEventMap["messages.delete"]) => void;
  onMessagesReaction?: (reactions: BaileysEventMap["messages.reaction"]) => void;
  onChatsUpsert?: (chats: BaileysEventMap["chats.upsert"]) => void;
  onChatsUpdate?: (chats: BaileysEventMap["chats.update"]) => void;
  onContactsUpsert?: (contacts: BaileysEventMap["contacts.upsert"]) => void;
  onContactsUpdate?: (contacts: BaileysEventMap["contacts.update"]) => void;
  onGroupsUpsert?: (groups: GroupMetadata[]) => void;
  onGroupsUpdate?: (groups: Array<Partial<GroupMetadata>>) => void;
  onGroupParticipantsUpdate?: (update: BaileysEventMap["group-participants.update"]) => void;
  onLidMappingUpdate?: (mapping: LIDMapping) => void;
  onError?: (errorCode: string) => void;
}

export type SocketFactory = (config: UserFacingSocketConfig) => WASocket;

export type ResolveWaVersionImpl = () => Promise<WAVersion | undefined>;

export async function fetchLatestWhatsAppWebVersion(
  timeoutMs = 8_000,
): Promise<WAVersion | undefined> {
  try {
    const res = await withTimeout(
      fetchLatestWaWebVersion({ signal: AbortSignal.timeout(timeoutMs) }),
      timeoutMs,
    );
    if (res.isLatest && Array.isArray(res.version)) {
      return res.version;
    }
  } catch {
    // Fall through to Baileys GitHub version lookup.
  }
  try {
    const res = await withTimeout(fetchLatestBaileysVersion(), timeoutMs);
    if (res.isLatest && Array.isArray(res.version)) {
      return res.version;
    }
  } catch {
    // Fall back to Baileys' bundled default version.
  }
  return undefined;
}

export type DownloadMediaImpl = (
  message: WAMessage,
  type: "stream",
  options: MediaDownloadOptions,
  ctx?: {
    reuploadRequest: (msg: WAMessage) => Promise<WAMessage>;
    logger: ILogger;
  },
) => Promise<Readable>;

function createSanitizedMediaError(code: string, message: string): Error & { code: string } {
  return Object.assign(new Error(message), { code });
}

function mapMediaDownloadError(err: unknown): Error & { code: string } {
  if (err && typeof err === "object" && "code" in err) {
    const existingCode = (err as { code?: unknown }).code;
    if (typeof existingCode === "string" && existingCode.startsWith("wa_media_")) {
      return createSanitizedMediaError(existingCode, existingCode);
    }
  }
  const statusCode =
    (err as { output?: { statusCode?: unknown }; status?: unknown; statusCode?: unknown })?.output
      ?.statusCode ??
    (err as { status?: unknown })?.status ??
    (err as { statusCode?: unknown })?.statusCode;
  if (statusCode === 404 || statusCode === 410) {
    return createSanitizedMediaError(
      "wa_media_not_found",
      "WhatsApp media asset not found or expired.",
    );
  }
  if (statusCode === 401 || statusCode === 403) {
    return createSanitizedMediaError(
      "wa_media_unauthorized",
      "WhatsApp media download unauthorized.",
    );
  }
  return createSanitizedMediaError("wa_media_download_failed", "WhatsApp media download failed.");
}

export interface BaileysPassiveSessionOptions {
  loadAuth: () => Promise<{
    state: AuthenticationState;
    saveCreds: () => Promise<void>;
  }>;
  handlers: BaileysSessionHandlers;
  socketFactory?: SocketFactory;
  downloadMediaImpl?: DownloadMediaImpl;
  resolveVersion?: ResolveWaVersionImpl;
  pairingReadyTimeoutMs?: number;
  now?: () => number;
  newsletterTimeoutMs?: number;
  pairingCodeMode?: boolean;
}

export class BaileysPassiveSession {
  private readonly loadAuth: BaileysPassiveSessionOptions["loadAuth"];
  private readonly handlers: BaileysSessionHandlers;
  private readonly socketFactory: SocketFactory;
  private readonly downloadMediaImpl: DownloadMediaImpl;
  private readonly resolveVersion?: ResolveWaVersionImpl;
  private readonly pairingReadyTimeoutMs: number;
  private readonly now: () => number;
  private readonly newsletterTimeoutMs: number;
  private readonly pairingCodeMode: boolean;

  private socket: WASocket | null = null;
  private authState: AuthenticationState | null = null;
  private loadedAuth: { state: AuthenticationState; saveCreds: () => Promise<void> } | null = null;
  private credentialWrites: Promise<void> = Promise.resolve();
  private approval: Promise<void> | null = null;
  private connecting: Promise<void> | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private backoffIndex = 0;
  private manuallyDisconnected = false;
  private cachedVersion: WAVersion | null = null;
  private pairingReady = false;
  private pairingReadyWaiters: Array<{ resolve: () => void; reject: (err: Error) => void }> = [];
  private state: "disconnected" | "pairing" | "connected" | "logged_out" = "disconnected";

  constructor(options: BaileysPassiveSessionOptions) {
    this.loadAuth = options.loadAuth;
    this.handlers = options.handlers;
    this.socketFactory = options.socketFactory ?? makeWASocket;
    this.downloadMediaImpl =
      options.downloadMediaImpl ??
      ((message, type, mediaOpts, ctx) => downloadMediaMessage(message, type, mediaOpts, ctx));
    this.resolveVersion =
      options.resolveVersion ?? (options.socketFactory ? undefined : fetchLatestWhatsAppWebVersion);
    this.pairingReadyTimeoutMs = options.pairingReadyTimeoutMs ?? 20_000;
    this.now = options.now ?? (() => Date.now());
    this.newsletterTimeoutMs = options.newsletterTimeoutMs ?? 10_000;
    this.pairingCodeMode = options.pairingCodeMode ?? false;
  }

  getState(): "disconnected" | "pairing" | "connected" | "logged_out" {
    return this.state;
  }

  async connect(): Promise<void> {
    if (this.connecting) {
      return await this.connecting;
    }
    const task = this.connectSocket();
    this.connecting = task;
    try {
      await task;
    } finally {
      if (this.connecting === task) {
        this.connecting = null;
      }
    }
  }

  private async connectSocket(): Promise<void> {
    this.manuallyDisconnected = false;
    this.state = "pairing";

    if (this.approval) {
      await this.approval;
    }
    await this.credentialWrites;
    if (this.manuallyDisconnected) {
      return;
    }

    this.loadedAuth ??= await this.loadAuth();
    if (this.manuallyDisconnected) {
      return;
    }
    const { state: authState, saveCreds } = this.loadedAuth;
    this.authState = authState;
    this.pairingReady = false;

    if (!this.cachedVersion && this.resolveVersion) {
      const resolved = await this.resolveVersion().catch(() => undefined);
      if (this.manuallyDisconnected) {
        return;
      }
      if (resolved) {
        this.cachedVersion = resolved;
      }
    }

    const socket = this.socketFactory({
      auth: authState,
      ...(this.cachedVersion ? { version: this.cachedVersion } : {}),
      logger: createSilentBaileysLogger(),
      printQRInTerminal: false,
      markOnlineOnConnect: false,
      // Keep shouldSyncHistoryMessage enabled (Baileys default) so initial lidPnMappings
      // and contact names always arrive; D12 live-only filtering runs in the mapper.
    });
    this.socket = socket;

    socket.ev.on("creds.update", () => {
      if (this.socket !== socket) return;
      this.credentialWrites = this.credentialWrites.catch(() => {}).then(saveCreds);
      void this.credentialWrites.catch(() => {
        this.handlers.onError?.("wa_credentials_save_failed");
      });
    });

    socket.ev.on("connection.update", (update) => {
      if (this.socket !== socket) return;
      if (update.isNewLogin && !this.approval) {
        this.credentialWrites = this.credentialWrites.catch(() => {}).then(saveCreds);
        this.approval = this.credentialWrites.then(async () => {
          await this.handlers.onPairingApproved?.();
        });
        void this.approval.catch(async () => {
          this.handlers.onError?.("wa_pairing_approval_save_failed");
          await this.disconnect(false);
        });
      }
      this.handleConnectionUpdate(update);
    });

    socket.ev.on("messaging-history.set", (event) => {
      if (this.socket !== socket || this.manuallyDisconnected) return;
      this.handlers.onHistorySet?.(event);
    });

    socket.ev.on("messaging-history.status", (event) => {
      if (this.socket !== socket || this.manuallyDisconnected) return;
      this.handlers.onHistoryStatus?.(event);
    });

    socket.ev.on("messages.upsert", (event) => {
      if (this.socket !== socket || this.manuallyDisconnected) return;
      this.handlers.onMessagesUpsert?.(event);
    });

    socket.ev.on("messages.update", (updates) => {
      if (this.socket !== socket || this.manuallyDisconnected) return;
      this.handlers.onMessagesUpdate?.(updates);
    });

    socket.ev.on("messages.delete", (deletion) => {
      if (this.socket !== socket || this.manuallyDisconnected) return;
      this.handlers.onMessagesDelete?.(deletion);
    });

    socket.ev.on("messages.reaction", (reactions) => {
      if (this.socket !== socket || this.manuallyDisconnected) return;
      this.handlers.onMessagesReaction?.(reactions);
    });

    socket.ev.on("chats.upsert", (chats) => {
      if (this.socket !== socket || this.manuallyDisconnected) return;
      this.handlers.onChatsUpsert?.(chats);
    });

    socket.ev.on("chats.update", (chats) => {
      if (this.socket !== socket || this.manuallyDisconnected) return;
      this.handlers.onChatsUpdate?.(chats);
    });

    socket.ev.on("contacts.upsert", (contacts) => {
      if (this.socket !== socket || this.manuallyDisconnected) return;
      this.handlers.onContactsUpsert?.(contacts);
    });

    socket.ev.on("contacts.update", (contacts) => {
      if (this.socket !== socket || this.manuallyDisconnected) return;
      this.handlers.onContactsUpdate?.(contacts);
    });

    socket.ev.on("groups.upsert", (groups) => {
      if (this.socket !== socket || this.manuallyDisconnected) return;
      this.handlers.onGroupsUpsert?.(groups);
    });

    socket.ev.on("groups.update", (groups) => {
      if (this.socket !== socket || this.manuallyDisconnected) return;
      this.handlers.onGroupsUpdate?.(groups);
    });

    socket.ev.on("group-participants.update", (update) => {
      if (this.socket !== socket || this.manuallyDisconnected) return;
      this.handlers.onGroupParticipantsUpdate?.(update);
    });

    socket.ev.on("lid-mapping.update", (mapping) => {
      if (this.socket !== socket || this.manuallyDisconnected) return;
      this.handlers.onLidMappingUpdate?.(mapping);
    });
  }

  private handleConnectionUpdate(update: BaileysEventMap["connection.update"]): void {
    const { connection, lastDisconnect, qr } = update;

    if (qr) {
      this.pairingReady = true;
      this.resolvePairingReadyWaiters();
      if (this.pairingCodeMode && this.handlers.onPairingReady) {
        this.handlers.onPairingReady();
      } else {
        this.handlers.onQr?.(qr);
      }
    }

    if (connection === "open") {
      this.state = "connected";
      this.backoffIndex = 0;
      const connectedAtIso = new Date(this.now()).toISOString();
      const own = this.getOwnIdentityInfo() ?? undefined;
      this.handlers.onOpen?.({ connectedAtIso, own });

      this.socket?.sendPresenceUpdate("unavailable").catch(() => {
        this.handlers.onError?.("wa_presence_unavailable_failed");
      });

      this.socket?.resyncAppState([...APP_STATE_SYNC_COLLECTIONS], false).catch(() => {
        this.handlers.onError?.("wa_app_state_resync_failed");
      });
      return;
    }

    if (connection === "close") {
      this.pairingReady = false;
      const statusCode = (lastDisconnect?.error as Boom | undefined)?.output?.statusCode;
      const loggedOut = statusCode === DisconnectReason.loggedOut;
      const restartRequired = statusCode === DisconnectReason.restartRequired;

      if (statusCode === 405) {
        this.cachedVersion = null;
      }

      if (!this.manuallyDisconnected) {
        this.handlers.onClose?.({ loggedOut, restartRequired, statusCode });
      }

      if (loggedOut) {
        this.state = "logged_out";
        this.rejectPairingReadyWaiters(
          new Error("WhatsApp session logged out before pairing completed."),
        );
        return;
      }

      this.state = "disconnected";
      if (!this.manuallyDisconnected) {
        this.scheduleReconnect(restartRequired);
      }
    }
  }

  private scheduleReconnect(restartRequired = false): void {
    if (this.reconnectTimer) {
      return;
    }
    const delayMs = restartRequired
      ? 0
      : (BACKOFF_STEPS_MS[Math.min(this.backoffIndex, BACKOFF_STEPS_MS.length - 1)] ?? 60_000);
    this.backoffIndex += 1;

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      void this.connect().catch(() => {
        if (!this.manuallyDisconnected) {
          this.scheduleReconnect(false);
        }
      });
    }, delayMs);
  }

  private resolvePairingReadyWaiters(): void {
    const waiters = this.pairingReadyWaiters.splice(0);
    for (const waiter of waiters) {
      waiter.resolve();
    }
  }

  private rejectPairingReadyWaiters(err: Error): void {
    const waiters = this.pairingReadyWaiters.splice(0);
    for (const waiter of waiters) {
      waiter.reject(err);
    }
  }

  private waitForPairingReady(): Promise<void> {
    if (this.pairingReady) {
      return Promise.resolve();
    }
    return new Promise<void>((resolve, reject) => {
      const waiter = {
        resolve: () => {
          clearTimeout(timer);
          resolve();
        },
        reject: (err: Error) => {
          clearTimeout(timer);
          reject(err);
        },
      };
      const timer = setTimeout(() => {
        const idx = this.pairingReadyWaiters.indexOf(waiter);
        if (idx !== -1) {
          this.pairingReadyWaiters.splice(idx, 1);
        }
        reject(new Error(`Timed out waiting for WhatsApp pairing readiness (${this.pairingReadyTimeoutMs}ms)`));
      }, this.pairingReadyTimeoutMs);
      this.pairingReadyWaiters.push(waiter);
    });
  }

  async requestPairingCode(phoneNumber: string): Promise<string> {
    if (!this.socket || this.authState?.creds.registered) {
      throw new Error("Pairing unavailable");
    }
    const hasLiveWs = Boolean((this.socket as unknown as { ws?: unknown }).ws);
    if (hasLiveWs && !this.pairingReady) {
      await this.waitForPairingReady();
    }
    if (!this.socket || this.manuallyDisconnected || this.authState?.creds.registered) {
      throw new Error("Pairing unavailable");
    }
    return await this.socket.requestPairingCode(phoneNumber);
  }

  async resyncAppState(): Promise<void> {
    if (!this.socket) {
      throw new Error("Socket unavailable");
    }
    await this.socket.resyncAppState([...APP_STATE_SYNC_COLLECTIONS], false);
  }

  async disconnect(revoke = false): Promise<void> {
    this.manuallyDisconnected = true;
    this.pairingReady = false;
    this.rejectPairingReadyWaiters(new Error("Pairing cancelled: disconnected."));
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (revoke && this.socket) {
      try {
        await this.socket.logout();
      } catch {
        this.handlers.onError?.("wa_logout_unavailable");
      }
    }
    this.socket?.end(undefined);
    this.socket = null;
    this.state = "disconnected";
    if (revoke) {
      this.loadedAuth = null;
      this.authState = null;
      this.approval = null;
      this.cachedVersion = null;
    }
  }

  getOwnIdentityInfo(): OwnIdentityInfo | null {
    const own = this.socket?.user ?? this.authState?.creds.me;
    if (!own?.id) {
      return null;
    }
    return {
      id: jidNormalizedUser(own.id),
      ...(own.lid ? { lid: jidNormalizedUser(own.lid) } : {}),
      ...(own.name ? { name: own.name } : {}),
    };
  }

  async getGroupMetadata(groupJid: string): Promise<GroupMetadataSummary | null> {
    if (!this.socket) {
      return null;
    }
    try {
      const metadata = await this.socket.groupMetadata(groupJid);
      const participantJids = (metadata.participants ?? [])
        .map((p) => p.id)
        .filter((id): id is string => typeof id === "string" && id.length > 0)
        .map((id) => jidNormalizedUser(id));
      return {
        jid: jidNormalizedUser(metadata.id || groupJid),
        subject: metadata.subject || null,
        participantJids,
      };
    } catch {
      this.handlers.onError?.("wa_group_metadata_failed");
      return null;
    }
  }

  async getNewsletterMetadata(newsletterJid: string): Promise<NewsletterMetadataSummary | null> {
    if (!this.socket) {
      return null;
    }
    try {
      const metadata = await withTimeout(
        this.socket.newsletterMetadata("jid", newsletterJid),
        this.newsletterTimeoutMs,
      );
      return {
        jid: jidNormalizedUser(newsletterJid),
        name: extractNewsletterName(metadata),
      };
    } catch {
      this.handlers.onError?.("wa_newsletter_metadata_failed");
      return null;
    }
  }

  async getCachedLidPnMappings(jids: readonly string[]): Promise<LIDMapping[]> {
    if (!this.socket) {
      return [];
    }
    const lidMapping = this.socket.signalRepository?.lidMapping;
    if (!lidMapping) {
      return [];
    }

    const mappings: LIDMapping[] = [];
    for (const rawJid of jids) {
      const jid = jidNormalizedUser(rawJid);
      try {
        if (jid.endsWith("@s.whatsapp.net")) {
          const lid = await lidMapping.getLIDForPN(jid);
          if (lid) {
            mappings.push({ pn: jid, lid: jidNormalizedUser(lid) });
          }
        } else if (jid.endsWith("@lid")) {
          const pn = await lidMapping.getPNForLID(jid);
          if (pn) {
            mappings.push({ pn: jidNormalizedUser(pn), lid: jid });
          }
        }
      } catch {
        this.handlers.onError?.("wa_lid_mapping_lookup_failed");
      }
    }
    return mappings;
  }

  async downloadMedia(
    message: WAMessage,
    options: { maxBytes: number; timeoutMs?: number },
  ): Promise<Uint8Array> {
    const socket = this.socket;
    if (!socket) {
      throw createSanitizedMediaError(
        "wa_socket_unavailable",
        "WhatsApp socket is unavailable for media download.",
      );
    }
    const maxBytes = options.maxBytes;
    if (!Number.isFinite(maxBytes) || maxBytes <= 0) {
      throw createSanitizedMediaError(
        "wa_media_payload_too_large",
        "Attachment size exceeds configured maxBytes limit.",
      );
    }
    const timeoutMs = options.timeoutMs ?? 30_000;

    const abortController = new AbortController();
    const noopErrorHandler = (): void => {};
    let timedOut = false;
    let tooLarge = false;
    let activeStream: Readable | null = null;
    let timer: ReturnType<typeof setTimeout> | null = null;

    const timeoutPromise = new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => {
        timedOut = true;
        abortController.abort();
        const timeoutErr = createSanitizedMediaError(
          "wa_media_download_timeout",
          "WhatsApp media download timed out.",
        );
        if (activeStream && !activeStream.destroyed) {
          activeStream.on("error", noopErrorHandler);
          activeStream.destroy(timeoutErr);
        }
        reject(timeoutErr);
      }, timeoutMs);
    });
    // Prevent unhandled rejection if download settles cleanly right as timer triggers.
    timeoutPromise.catch(() => {});

    const downloadPromise = this.downloadMediaImpl(
      message,
      "stream",
      { options: { signal: abortController.signal } },
      {
        reuploadRequest: (msg) => socket.updateMediaMessage(msg),
        logger: createSilentBaileysLogger(),
      },
    );
    // If downloadMediaImpl settles after timeout/overflow, ensure the late stream is torn down safely.
    void downloadPromise.then(
      (lateStream) => {
        if (timedOut || tooLarge) {
          lateStream.on("error", noopErrorHandler);
          if (!lateStream.destroyed) {
            lateStream.destroy();
          }
        }
      },
      () => {},
    );

    const runDownload = async (): Promise<Uint8Array> => {
      const stream = await Promise.race([downloadPromise, timeoutPromise]);
      stream.on("error", noopErrorHandler);

      if (timedOut) {
        if (!stream.destroyed) {
          stream.destroy();
        }
        throw createSanitizedMediaError(
          "wa_media_download_timeout",
          "WhatsApp media download timed out.",
        );
      }

      activeStream = stream;
      const chunks: Buffer[] = [];
      let totalBytes = 0;

      for await (const rawChunk of stream) {
        if (timedOut) {
          if (!stream.destroyed) {
            stream.destroy();
          }
          throw createSanitizedMediaError(
            "wa_media_download_timeout",
            "WhatsApp media download timed out.",
          );
        }
        const chunk = Buffer.isBuffer(rawChunk)
          ? rawChunk
          : Buffer.from(rawChunk as Uint8Array);
        totalBytes += chunk.byteLength;
        if (totalBytes > maxBytes) {
          tooLarge = true;
          abortController.abort();
          if (!stream.destroyed) {
            stream.destroy();
          }
          throw createSanitizedMediaError(
            "wa_media_payload_too_large",
            "WhatsApp media stream exceeded maxBytes limit.",
          );
        }
        chunks.push(chunk);
      }

      if (timedOut) {
        throw createSanitizedMediaError(
          "wa_media_download_timeout",
          "WhatsApp media download timed out.",
        );
      }
      if (tooLarge) {
        throw createSanitizedMediaError(
          "wa_media_payload_too_large",
          "WhatsApp media stream exceeded maxBytes limit.",
        );
      }
      if (totalBytes === 0) {
        throw createSanitizedMediaError(
          "wa_media_empty_payload",
          "WhatsApp media stream was empty.",
        );
      }

      const combined = Buffer.concat(chunks, totalBytes);
      return new Uint8Array(combined.buffer, combined.byteOffset, combined.byteLength);
    };

    try {
      return await Promise.race([runDownload(), timeoutPromise]);
    } catch (err) {
      if (tooLarge) {
        throw createSanitizedMediaError(
          "wa_media_payload_too_large",
          "WhatsApp media stream exceeded maxBytes limit.",
        );
      }
      if (timedOut) {
        throw createSanitizedMediaError(
          "wa_media_download_timeout",
          "WhatsApp media download timed out.",
        );
      }
      throw mapMediaDownloadError(err);
    } finally {
      if (timer) {
        clearTimeout(timer);
      }
      if (activeStream) {
        const streamToClose: Readable = activeStream;
        if (!streamToClose.destroyed) {
          streamToClose.destroy();
        }
      }
    }
  }
}
