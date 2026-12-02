import { randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import type {
  BaileysEventMap,
  Chat,
  ChatUpdate,
  Contact,
  GroupMetadata,
  LIDMapping,
  MessageUpsertType,
  SignalDataTypeMap,
  WAMessage,
  WAMessageUpdate,
} from "@whiskeysockets/baileys";
import {
  isWorkerToMainMessage,
  type GroupMetadataSummary,
  type MainToWorkerMessage,
  type NewsletterMetadataSummary,
  type OwnIdentityInfo,
  type SerializedSignalKeyEntry,
  type WorkerToMainMessage,
  type WorkerTransport,
} from "./ipc-protocol.js";

const require = createRequire(import.meta.url);

interface ElectronUtilityProcessLike {
  postMessage(message: unknown): void;
  on(event: "message", listener: (message: unknown) => void): unknown;
  on(event: "exit", listener: (code: number) => void): unknown;
  off?(event: "message", listener: (message: unknown) => void): unknown;
  off?(event: "exit", listener: (code: number) => void): unknown;
  removeListener?(event: "message" | "exit", listener: (...args: unknown[]) => void): unknown;
  kill(): boolean;
}

interface ElectronWithUtilityProcess {
  utilityProcess?: {
    fork(
      modulePath: string,
      args?: string[],
      options?: {
        serviceName?: string;
        env?: Record<string, string | undefined>;
      },
    ): ElectronUtilityProcessLike;
  };
}

export interface CreateElectronWorkerTransportOptions {
  workerModulePath?: string;
  serviceName?: string;
  env?: Record<string, string | undefined>;
}

export function createElectronUtilityProcessTransport(
  options: CreateElectronWorkerTransportOptions = {},
): WorkerTransport {
  const electronMod = require("electron") as ElectronWithUtilityProcess;
  if (!electronMod?.utilityProcess) {
    throw new Error("Electron utilityProcess API is unavailable outside an Electron runtime.");
  }

  const workerModulePath =
    options.workerModulePath ?? fileURLToPath(new URL("./baileys-worker.js", import.meta.url));
  const child = electronMod.utilityProcess.fork(workerModulePath, [], {
    serviceName: options.serviceName ?? "mnevie-whatsapp-baileys",
    ...(options.env ? { env: options.env } : {}),
  });

  return {
    postMessage(message: unknown): void {
      child.postMessage(message);
    },
    onMessage(listener: (message: unknown) => void): () => void {
      child.on("message", listener);
      return () => {
        if (typeof child.off === "function") {
          child.off("message", listener);
        } else if (typeof child.removeListener === "function") {
          child.removeListener("message", listener as (...args: unknown[]) => void);
        }
      };
    },
    onExit(listener: (code: number) => void): () => void {
      child.on("exit", listener);
      return () => {
        if (typeof child.off === "function") {
          child.off("exit", listener);
        } else if (typeof child.removeListener === "function") {
          child.removeListener("exit", listener as (...args: unknown[]) => void);
        }
      };
    },
    kill(): boolean {
      return child.kill();
    },
  };
}

export interface BaileysWorkerBridgeHandlers {
  onKeysGet: (
    category: keyof SignalDataTypeMap,
    ids: readonly string[],
  ) => Promise<Record<string, string>> | Record<string, string>;
  onKeysSet: (entries: readonly SerializedSignalKeyEntry[]) => Promise<void> | void;
  onCredsUpdate: (credsJson: string) => Promise<void> | void;
  onQr?: (qr: string) => void;
  onPairingReady?: () => void;
  onPairingApproved?: () => void;
  onConnection?: (event: {
    state: "pairing" | "open" | "reconnecting" | "closed" | "logged_out";
    loggedOut?: boolean;
    restartRequired?: boolean;
    statusCode?: number;
    connectedAtIso?: string;
    own?: OwnIdentityInfo;
  }) => Promise<void> | void;
  onHistorySet?: (event: {
    chats: Chat[];
    contacts: Contact[];
    messages: WAMessage[];
    lidPnMappings?: LIDMapping[];
    syncType?: number | null;
    progress?: number | null;
    chunkOrder?: number | null;
    isLatest?: boolean;
  }) => Promise<void> | void;
  onHistoryStatus?: (event: {
    syncType: number;
    status: "complete" | "paused";
    explicit: boolean;
  }) => Promise<void> | void;
  onMessagesUpsert?: (event: {
    upsertType: MessageUpsertType;
    messages: WAMessage[];
  }) => Promise<void> | void;
  onMessagesUpdate?: (updates: WAMessageUpdate[]) => Promise<void> | void;
  onMessagesDelete?: (deletion: BaileysEventMap["messages.delete"]) => Promise<void> | void;
  onMessagesReaction?: (reactions: BaileysEventMap["messages.reaction"]) => Promise<void> | void;
  onChatsUpsert?: (chats: Chat[]) => Promise<void> | void;
  onChatsUpdate?: (chats: ChatUpdate[]) => Promise<void> | void;
  onContactsUpsert?: (contacts: Contact[]) => Promise<void> | void;
  onContactsUpdate?: (contacts: Array<Partial<Contact>>) => Promise<void> | void;
  onGroupsUpsert?: (groups: GroupMetadata[]) => Promise<void> | void;
  onGroupsUpdate?: (groups: Array<Partial<GroupMetadata>>) => Promise<void> | void;
  onGroupParticipantsUpdate?: (update: {
    id: string;
    action: string;
    participants: string[];
  }) => Promise<void> | void;
  onLidMappingUpdate?: (mapping: LIDMapping) => Promise<void> | void;
  onError?: (errorCode: string) => void;
  onExit?: (code: number) => void;
}

export interface BaileysWorkerBridgeOptions {
  transport: WorkerTransport;
  handlers: BaileysWorkerBridgeHandlers;
  rpcTimeoutMs?: number;
}

export class BaileysWorkerBridge {
  private readonly transport: WorkerTransport;
  private readonly handlers: BaileysWorkerBridgeHandlers;
  private readonly rpcTimeoutMs: number;
  private readonly pendingRpcs = new Map<
    string,
    {
      resolve: (value: unknown) => void;
      reject: (err: Error) => void;
      timer: ReturnType<typeof setTimeout>;
    }
  >();

  private readyPromise: Promise<{ pid?: number }>;
  private resolveReady!: (value: { pid?: number }) => void;
  private rejectReady!: (err: Error) => void;
  private isReady = false;
  private disposed = false;
  private readonly unsubMessage: () => void;
  private readonly unsubExit: () => void;

  constructor(options: BaileysWorkerBridgeOptions) {
    this.transport = options.transport;
    this.handlers = options.handlers;
    this.rpcTimeoutMs = options.rpcTimeoutMs ?? 30_000;

    this.readyPromise = new Promise((resolve, reject) => {
      this.resolveReady = resolve;
      this.rejectReady = reject;
    });
    // Prevent unhandled rejection if worker exits/disposes before waitUntilReady() is called.
    this.readyPromise.catch(() => {});

    this.unsubMessage = this.transport.onMessage((raw) => {
      this.handleWorkerMessage(raw);
    });
    this.unsubExit = this.transport.onExit((code) => {
      this.rejectAllPending(new Error(`Baileys worker exited with code ${code}`));
      this.handlers.onExit?.(code);
    });
  }

  private rejectAllPending(err: Error): void {
    if (!this.isReady) {
      this.isReady = true;
      this.rejectReady(err);
    }
    for (const [id, pending] of this.pendingRpcs) {
      clearTimeout(pending.timer);
      pending.reject(err);
      this.pendingRpcs.delete(id);
    }
  }

  private post(message: MainToWorkerMessage): void {
    if (this.disposed) {
      throw new Error("BaileysWorkerBridge is disposed.");
    }
    this.transport.postMessage(message);
  }

  private tryPost(message: MainToWorkerMessage): void {
    if (this.disposed) {
      return;
    }
    try {
      this.post(message);
    } catch {
      // Bridge was disposed or transport closed while an async handler was in flight.
    }
  }

  private callRpc<T>(
    buildMessage: (requestId: string) => MainToWorkerMessage,
    timeoutMsOverride?: number,
  ): Promise<T> {
    if (this.disposed) {
      return Promise.reject(new Error("BaileysWorkerBridge is disposed."));
    }
    const requestId = randomUUID();
    const timeoutMs = timeoutMsOverride ?? this.rpcTimeoutMs;
    return new Promise<T>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingRpcs.delete(requestId);
        reject(
          Object.assign(new Error(`Worker RPC timed out (${requestId})`), {
            code: "wa_worker_rpc_timeout",
          }),
        );
      }, timeoutMs);
      this.pendingRpcs.set(requestId, {
        resolve: resolve as (v: unknown) => void,
        reject,
        timer,
      });
      this.post(buildMessage(requestId));
    });
  }

  private handleWorkerMessage(raw: unknown): void {
    if (!isWorkerToMainMessage(raw)) {
      return;
    }

    switch (raw.type) {
      case "ready": {
        if (!this.isReady) {
          this.isReady = true;
          this.resolveReady({ pid: raw.pid });
        }
        return;
      }
      case "pong": {
        const pending = this.pendingRpcs.get(raw.requestId);
        if (!pending) return;
        clearTimeout(pending.timer);
        this.pendingRpcs.delete(raw.requestId);
        pending.resolve({ ok: true });
        return;
      }
      case "rpc_result": {
        const pending = this.pendingRpcs.get(raw.requestId);
        if (!pending) return;
        clearTimeout(pending.timer);
        this.pendingRpcs.delete(raw.requestId);
        pending.resolve(raw.data);
        return;
      }
      case "rpc_error": {
        const pending = this.pendingRpcs.get(raw.requestId);
        if (!pending) return;
        clearTimeout(pending.timer);
        this.pendingRpcs.delete(raw.requestId);
        pending.reject(
          Object.assign(new Error(`${raw.errorCode}: ${raw.message}`), {
            code: raw.errorCode,
          }),
        );
        return;
      }
      case "keys_get": {
        let pending: Promise<Record<string, string>>;
        try {
          pending = Promise.resolve(this.handlers.onKeysGet(raw.category, raw.ids));
        } catch (err) {
          pending = Promise.reject(err);
        }
        void pending
          .then((valuesJsonById) => {
            if (this.disposed) return;
            this.tryPost({
              type: "keys_get_result",
              requestId: raw.requestId,
              valuesJsonById,
            });
          })
          .catch(() => {
            if (this.disposed) return;
            this.tryPost({
              type: "keys_get_result",
              requestId: raw.requestId,
              valuesJsonById: {},
              errorCode: "keys_get_failed",
            });
          });
        return;
      }
      case "keys_set": {
        let pending: Promise<void>;
        try {
          pending = Promise.resolve(this.handlers.onKeysSet(raw.entries));
        } catch (err) {
          pending = Promise.reject(err);
        }
        void pending
          .then(() => {
            if (this.disposed) return;
            this.tryPost({
              type: "keys_set_ack",
              requestId: raw.requestId,
            });
          })
          .catch(() => {
            if (this.disposed) return;
            this.tryPost({
              type: "keys_set_ack",
              requestId: raw.requestId,
              errorCode: "keys_set_failed",
            });
          });
        return;
      }
      case "creds_update": {
        let pending: Promise<void>;
        try {
          pending = Promise.resolve(this.handlers.onCredsUpdate(raw.credsJson));
        } catch (err) {
          pending = Promise.reject(err);
        }
        void pending
          .then(() => {
            if (this.disposed) return;
            this.tryPost({
              type: "creds_save_ack",
              requestId: raw.requestId,
            });
          })
          .catch(() => {
            if (this.disposed) return;
            this.tryPost({
              type: "creds_save_ack",
              requestId: raw.requestId,
              errorCode: "creds_save_failed",
            });
          });
        return;
      }
      case "qr":
        this.handlers.onQr?.(raw.qr);
        return;
      case "pairing_ready":
        this.handlers.onPairingReady?.();
        return;
      case "pairing_approved":
        this.handlers.onPairingApproved?.();
        return;
      case "connection":
        void this.dispatchAsync(this.handlers.onConnection?.(raw));
        return;
      case "history_set":
        void this.dispatchAsync(this.handlers.onHistorySet?.(raw));
        return;
      case "history_status":
        void this.dispatchAsync(this.handlers.onHistoryStatus?.(raw));
        return;
      case "messages_upsert":
        void this.dispatchAsync(this.handlers.onMessagesUpsert?.(raw));
        return;
      case "messages_update":
        void this.dispatchAsync(this.handlers.onMessagesUpdate?.(raw.updates));
        return;
      case "messages_delete":
        void this.dispatchAsync(this.handlers.onMessagesDelete?.(raw.deletion));
        return;
      case "messages_reaction":
        void this.dispatchAsync(this.handlers.onMessagesReaction?.(raw.reactions));
        return;
      case "chats_upsert":
        void this.dispatchAsync(this.handlers.onChatsUpsert?.(raw.chats));
        return;
      case "chats_update":
        void this.dispatchAsync(this.handlers.onChatsUpdate?.(raw.chats));
        return;
      case "contacts_upsert":
        void this.dispatchAsync(this.handlers.onContactsUpsert?.(raw.contacts));
        return;
      case "contacts_update":
        void this.dispatchAsync(this.handlers.onContactsUpdate?.(raw.contacts));
        return;
      case "groups_upsert":
        void this.dispatchAsync(this.handlers.onGroupsUpsert?.(raw.groups));
        return;
      case "groups_update":
        void this.dispatchAsync(this.handlers.onGroupsUpdate?.(raw.groups));
        return;
      case "group_participants_update":
        void this.dispatchAsync(this.handlers.onGroupParticipantsUpdate?.(raw.update));
        return;
      case "lid_mapping_update":
        void this.dispatchAsync(this.handlers.onLidMappingUpdate?.(raw.mapping));
        return;
      case "error":
        this.handlers.onError?.(raw.errorCode);
        return;
    }
  }

  private async dispatchAsync(maybePromise: Promise<void> | void): Promise<void> {
    try {
      await maybePromise;
    } catch {
      this.handlers.onError?.("worker_event_handler_failed");
    }
  }

  async waitUntilReady(timeoutMs = this.rpcTimeoutMs): Promise<{ pid?: number }> {
    let timer: ReturnType<typeof setTimeout> | null = null;
    try {
      return await Promise.race([
        this.readyPromise,
        new Promise<never>((_, reject) => {
          timer = setTimeout(
            () => reject(new Error("Timed out waiting for Baileys worker ready")),
            timeoutMs,
          );
        }),
      ]);
    } finally {
      if (timer) clearTimeout(timer);
    }
  }

  async ping(): Promise<boolean> {
    await this.callRpc<{ ok: true }>((requestId) => ({ type: "ping", requestId }));
    return true;
  }

  async start(
    credsJson: string | null,
    options?: { pairingCodeMode?: boolean },
  ): Promise<void> {
    await this.callRpc<void>((requestId) => ({
      type: "start",
      requestId,
      credsJson,
      ...(options?.pairingCodeMode !== undefined
        ? { pairingCodeMode: options.pairingCodeMode }
        : {}),
    }));
  }

  async stop(revoke = false): Promise<void> {
    await this.callRpc<void>((requestId) => ({ type: "stop", requestId, revoke }));
  }

  async requestPairingCode(phoneNumber: string): Promise<string> {
    const res = await this.callRpc<{ code: string }>((requestId) => ({
      type: "request_pairing_code",
      requestId,
      phoneNumber,
    }));
    return res.code;
  }

  async resyncAppState(): Promise<void> {
    await this.callRpc<void>((requestId) => ({ type: "resync_app_state", requestId }));
  }

  async getGroupMetadata(groupJid: string): Promise<GroupMetadataSummary | null> {
    return await this.callRpc<GroupMetadataSummary | null>((requestId) => ({
      type: "get_group_metadata",
      requestId,
      groupJid,
    }));
  }

  async getNewsletterMetadata(newsletterJid: string): Promise<NewsletterMetadataSummary | null> {
    return await this.callRpc<NewsletterMetadataSummary | null>((requestId) => ({
      type: "get_newsletter_metadata",
      requestId,
      newsletterJid,
    }));
  }

  async getLidPnMappings(jids: readonly string[]): Promise<LIDMapping[]> {
    return await this.callRpc<LIDMapping[]>((requestId) => ({
      type: "get_lid_pn_mappings",
      requestId,
      jids: [...jids],
    }));
  }

  async downloadMedia(
    message: WAMessage,
    options: { maxBytes: number; timeoutMs?: number },
  ): Promise<Uint8Array> {
    const timeoutMs = options.timeoutMs ?? 30_000;
    const bridgeTimeoutMs = Math.max(this.rpcTimeoutMs, timeoutMs + 5_000);
    const res = await this.callRpc<{ bytes: Uint8Array }>(
      (requestId) => ({
        type: "download_media",
        requestId,
        message,
        maxBytes: options.maxBytes,
        timeoutMs,
      }),
      bridgeTimeoutMs,
    );
    return res.bytes instanceof Uint8Array ? res.bytes : new Uint8Array(res.bytes);
  }

  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.unsubMessage();
    this.unsubExit();
    this.rejectAllPending(new Error("BaileysWorkerBridge disposed"));
    this.transport.kill();
  }
}

export type WorkerToMainEvent = WorkerToMainMessage;
