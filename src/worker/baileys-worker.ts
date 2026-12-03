import { randomUUID } from "node:crypto";
import {
  type AuthenticationState,
  type SignalDataSet,
  type SignalDataTypeMap,
} from "@whiskeysockets/baileys";
import {
  deserializeCredsJson,
  deserializeSignalValue,
  serializeWithBufferJson,
} from "../store/signal-store.js";
import {
  BaileysPassiveSession,
  type DownloadMediaImpl,
  type ResolveWaVersionImpl,
  type SocketFactory,
} from "./baileys-session.js";
import {
  extractParticipantJids,
  isMainToWorkerMessage,
  type MainToWorkerMessage,
  type ParentPortLike,
  type SerializedSignalKeyEntry,
  type WorkerToMainMessage,
} from "./ipc-protocol.js";

export interface BaileysWorkerControllerDeps {
  socketFactory?: SocketFactory;
  downloadMediaImpl?: DownloadMediaImpl;
  resolveVersion?: ResolveWaVersionImpl;
  pairingReadyTimeoutMs?: number;
  now?: () => number;
  rpcTimeoutMs?: number;
  pairingCodeMode?: boolean;
  onSessionFactory?: (
    options: ConstructorParameters<typeof BaileysPassiveSession>[0],
  ) => BaileysPassiveSession;
}

export interface BaileysWorkerController {
  dispose(): void;
}

export function createBaileysWorkerController(
  port: ParentPortLike,
  deps: BaileysWorkerControllerDeps = {},
): BaileysWorkerController {
  const rpcTimeoutMs = deps.rpcTimeoutMs ?? 30_000;
  let session: BaileysPassiveSession | null = null;
  let disposed = false;

  const pendingKeysGet = new Map<
    string,
    {
      resolve: (valuesJsonById: Record<string, string>) => void;
      reject: (err: Error) => void;
      timer: ReturnType<typeof setTimeout>;
    }
  >();

  const pendingAcks = new Map<
    string,
    {
      resolve: () => void;
      reject: (err: Error) => void;
      timer: ReturnType<typeof setTimeout>;
    }
  >();

  function post(message: WorkerToMainMessage): void {
    if (!disposed) {
      port.postMessage(message);
    }
  }

  function rejectPending(reason: string): void {
    for (const [id, entry] of pendingKeysGet) {
      clearTimeout(entry.timer);
      entry.reject(new Error(reason));
      pendingKeysGet.delete(id);
    }
    for (const [id, entry] of pendingAcks) {
      clearTimeout(entry.timer);
      entry.reject(new Error(reason));
      pendingAcks.delete(id);
    }
  }

  function requestKeysGet(
    category: keyof SignalDataTypeMap,
    ids: readonly string[],
  ): Promise<Record<string, string>> {
    if (ids.length === 0) {
      return Promise.resolve({});
    }
    const requestId = randomUUID();
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        pendingKeysGet.delete(requestId);
        reject(new Error(`keys_get timed out (${category})`));
      }, rpcTimeoutMs);
      pendingKeysGet.set(requestId, { resolve, reject, timer });
      post({
        type: "keys_get",
        requestId,
        category,
        ids: [...ids],
      });
    });
  }

  function requestKeysSet(entries: readonly SerializedSignalKeyEntry[]): Promise<void> {
    if (entries.length === 0) {
      return Promise.resolve();
    }
    const requestId = randomUUID();
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        pendingAcks.delete(requestId);
        reject(new Error("keys_set timed out"));
      }, rpcTimeoutMs);
      pendingAcks.set(requestId, { resolve, reject, timer });
      post({
        type: "keys_set",
        requestId,
        entries: [...entries],
      });
    });
  }

  function requestCredsSave(credsJson: string): Promise<void> {
    const requestId = randomUUID();
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        pendingAcks.delete(requestId);
        reject(new Error("creds_update timed out"));
      }, rpcTimeoutMs);
      pendingAcks.set(requestId, { resolve, reject, timer });
      post({
        type: "creds_update",
        requestId,
        credsJson,
      });
    });
  }

  function createIpcAuthLoader(credsJson: string | null): () => Promise<{
    state: AuthenticationState;
    saveCreds: () => Promise<void>;
  }> {
    return async () => {
      const creds = deserializeCredsJson(credsJson);
      const state: AuthenticationState = {
        creds,
        keys: {
          get: async <T extends keyof SignalDataTypeMap>(
            type: T,
            ids: string[],
          ): Promise<{ [id: string]: SignalDataTypeMap[T] }> => {
            const rawById = await requestKeysGet(type, ids);
            const result: { [id: string]: SignalDataTypeMap[T] } = {};
            for (const id of ids) {
              const rawJson = rawById[id];
              if (!rawJson) continue;
              const decoded = deserializeSignalValue(type, rawJson);
              if (decoded) {
                result[id] = decoded;
              }
            }
            return result;
          },
          set: async (data: SignalDataSet): Promise<void> => {
            const entries: SerializedSignalKeyEntry[] = [];
            for (const category of Object.keys(data) as Array<keyof SignalDataTypeMap>) {
              const categoryData = data[category];
              if (!categoryData) continue;
              for (const [id, value] of Object.entries(categoryData)) {
                entries.push({
                  category,
                  id,
                  valueJson:
                    value === null || value === undefined ? null : serializeWithBufferJson(value),
                });
              }
            }
            await requestKeysSet(entries);
          },
        },
      };

      return {
        state,
        saveCreds: async () => {
          await requestCredsSave(serializeWithBufferJson(creds));
        },
      };
    };
  }

  async function handleCommand(msg: MainToWorkerMessage): Promise<void> {
    switch (msg.type) {
      case "ping": {
        post({ type: "pong", requestId: msg.requestId });
        return;
      }
      case "keys_get_result": {
        const pending = pendingKeysGet.get(msg.requestId);
        if (!pending) return;
        clearTimeout(pending.timer);
        pendingKeysGet.delete(msg.requestId);
        if (msg.errorCode) {
          pending.reject(new Error(msg.errorCode));
        } else {
          pending.resolve(msg.valuesJsonById);
        }
        return;
      }
      case "keys_set_ack":
      case "creds_save_ack": {
        const pending = pendingAcks.get(msg.requestId);
        if (!pending) return;
        clearTimeout(pending.timer);
        pendingAcks.delete(msg.requestId);
        if (msg.errorCode) {
          pending.reject(new Error(msg.errorCode));
        } else {
          pending.resolve();
        }
        return;
      }
      case "start": {
        if (session) {
          await session.disconnect(false);
          session = null;
        }
        const factory =
          deps.onSessionFactory ??
          ((opts) => new BaileysPassiveSession(opts));
        session = factory({
          loadAuth: createIpcAuthLoader(msg.credsJson),
          socketFactory: deps.socketFactory,
          downloadMediaImpl: deps.downloadMediaImpl,
          resolveVersion: deps.resolveVersion,
          pairingReadyTimeoutMs: deps.pairingReadyTimeoutMs,
          now: deps.now,
          pairingCodeMode: msg.pairingCodeMode ?? deps.pairingCodeMode,
          handlers: {
            onQr: (qr) => post({ type: "qr", qr }),
            onPairingReady: () => post({ type: "pairing_ready" }),
            onPairingApproved: () => post({ type: "pairing_approved" }),
            onOpen: ({ connectedAtIso, own }) =>
              post({
                type: "connection",
                state: "open",
                connectedAtIso,
                own,
              }),
            onClose: ({ loggedOut, restartRequired, statusCode }) =>
              post({
                type: "connection",
                state: loggedOut ? "logged_out" : restartRequired ? "reconnecting" : "closed",
                loggedOut,
                restartRequired,
                statusCode,
              }),
            onHistorySet: (event) =>
              post({
                type: "history_set",
                chats: event.chats,
                contacts: event.contacts,
                messages: event.messages,
                lidPnMappings: event.lidPnMappings,
                syncType: event.syncType ?? null,
                progress: event.progress ?? null,
                chunkOrder: event.chunkOrder ?? null,
                isLatest: event.isLatest,
              }),
            onHistoryStatus: (event) =>
              post({
                type: "history_status",
                syncType: event.syncType,
                status: event.status,
                explicit: event.explicit,
              }),
            onMessagesUpsert: (event) =>
              post({
                type: "messages_upsert",
                upsertType: event.type,
                messages: event.messages,
              }),
            onMessagesUpdate: (updates) =>
              post({
                type: "messages_update",
                updates,
              }),
            onMessagesDelete: (deletion) =>
              post({
                type: "messages_delete",
                deletion,
              }),
            onMessagesReaction: (reactions) =>
              post({
                type: "messages_reaction",
                reactions,
              }),
            onChatsUpsert: (chats) => post({ type: "chats_upsert", chats }),
            onChatsUpdate: (chats) => post({ type: "chats_update", chats }),
            onContactsUpsert: (contacts) => post({ type: "contacts_upsert", contacts }),
            onContactsUpdate: (contacts) => post({ type: "contacts_update", contacts }),
            onGroupsUpsert: (groups) => post({ type: "groups_upsert", groups }),
            onGroupsUpdate: (groups) => post({ type: "groups_update", groups }),
            onGroupParticipantsUpdate: (update) =>
              post({
                type: "group_participants_update",
                update: {
                  id: update.id,
                  action: update.action,
                  participants: extractParticipantJids(update.participants),
                },
              }),
            onLidMappingUpdate: (mapping) => post({ type: "lid_mapping_update", mapping }),
            onError: (errorCode) => post({ type: "error", errorCode }),
          },
        });
        await session.connect();
        post({ type: "rpc_result", requestId: msg.requestId, ok: true });
        return;
      }
      case "stop": {
        if (session) {
          await session.disconnect(msg.revoke);
          session = null;
        }
        post({ type: "rpc_result", requestId: msg.requestId, ok: true });
        return;
      }
      case "request_pairing_code": {
        if (!session) {
          post({
            type: "rpc_error",
            requestId: msg.requestId,
            errorCode: "session_not_started",
            message: "Baileys session is not started.",
          });
          return;
        }
        const code = await session.requestPairingCode(msg.phoneNumber);
        post({ type: "rpc_result", requestId: msg.requestId, ok: true, data: { code } });
        return;
      }
      case "resync_app_state": {
        if (!session) {
          post({
            type: "rpc_error",
            requestId: msg.requestId,
            errorCode: "session_not_started",
            message: "Baileys session is not started.",
          });
          return;
        }
        await session.resyncAppState();
        post({ type: "rpc_result", requestId: msg.requestId, ok: true });
        return;
      }
      case "get_group_metadata": {
        const data = session ? await session.getGroupMetadata(msg.groupJid) : null;
        post({ type: "rpc_result", requestId: msg.requestId, ok: true, data });
        return;
      }
      case "get_newsletter_metadata": {
        const data = session ? await session.getNewsletterMetadata(msg.newsletterJid) : null;
        post({ type: "rpc_result", requestId: msg.requestId, ok: true, data });
        return;
      }
      case "get_lid_pn_mappings": {
        const data = session ? await session.getCachedLidPnMappings(msg.jids) : [];
        post({ type: "rpc_result", requestId: msg.requestId, ok: true, data });
        return;
      }
      case "download_media": {
        if (!session) {
          post({
            type: "rpc_error",
            requestId: msg.requestId,
            errorCode: "session_not_started",
            message: "Baileys session is not started.",
          });
          return;
        }
        try {
          const bytes = await session.downloadMedia(msg.message, {
            maxBytes: msg.maxBytes,
            timeoutMs: msg.timeoutMs,
          });
          post({ type: "rpc_result", requestId: msg.requestId, ok: true, data: { bytes } });
        } catch (err) {
          const rawCode =
            err && typeof err === "object" && "code" in err
              ? (err as { code?: unknown }).code
              : undefined;
          const errorCode =
            typeof rawCode === "string" && rawCode.trim() ? rawCode.trim() : "wa_media_download_failed";
          post({
            type: "rpc_error",
            requestId: msg.requestId,
            errorCode,
            message: errorCode,
          });
        }
        return;
      }
    }
  }

  const onMessage = (ev: { data: unknown }): void => {
    const msg = ev.data;
    if (!isMainToWorkerMessage(msg)) {
      return;
    }
    void handleCommand(msg).catch((err) => {
      if ("requestId" in msg && typeof msg.requestId === "string") {
        post({
          type: "rpc_error",
          requestId: msg.requestId,
          errorCode: "worker_command_failed",
          message: err instanceof Error ? err.message : "Worker command failed",
        });
      } else {
        post({ type: "error", errorCode: "worker_command_failed" });
      }
    });
  };

  port.on("message", onMessage);
  post({ type: "ready", pid: process.pid });

  return {
    dispose(): void {
      disposed = true;
      port.off?.("message", onMessage);
      rejectPending("Worker disposed");
      void session?.disconnect(false).catch(() => {});
      session = null;
    },
  };
}

if (typeof process.parentPort !== "undefined" && process.parentPort !== null) {
  createBaileysWorkerController(process.parentPort as ParentPortLike);
}
