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
  WAMessageKey,
  WAMessageUpdate,
} from "@whiskeysockets/baileys";

export interface ParentPortLike {
  postMessage(message: unknown): void;
  on(event: "message", listener: (ev: { data: unknown }) => void): unknown;
  off?(event: "message", listener: (ev: { data: unknown }) => void): unknown;
}

export interface WorkerTransport {
  postMessage(message: unknown): void;
  onMessage(listener: (message: unknown) => void): () => void;
  onExit(listener: (code: number) => void): () => void;
  kill(): boolean;
}

export interface OwnIdentityInfo {
  id: string;
  lid?: string;
  name?: string;
}

export interface SerializedSignalKeyEntry {
  category: keyof SignalDataTypeMap;
  id: string;
  valueJson: string | null;
}

export interface GroupMetadataSummary {
  jid: string;
  subject: string | null;
  participantJids: string[];
}

export interface NewsletterMetadataSummary {
  jid: string;
  name: string | null;
}

export type MainToWorkerMessage =
  | {
      type: "ping";
      requestId: string;
    }
  | {
      type: "start";
      requestId: string;
      credsJson: string | null;
      pairingCodeMode?: boolean;
    }
  | {
      type: "stop";
      requestId: string;
      revoke: boolean;
    }
  | {
      type: "request_pairing_code";
      requestId: string;
      phoneNumber: string;
    }
  | {
      type: "resync_app_state";
      requestId: string;
    }
  | {
      type: "get_group_metadata";
      requestId: string;
      groupJid: string;
    }
  | {
      type: "get_newsletter_metadata";
      requestId: string;
      newsletterJid: string;
    }
  | {
      type: "get_lid_pn_mappings";
      requestId: string;
      jids: string[];
    }
  | {
      type: "download_media";
      requestId: string;
      message: WAMessage;
      maxBytes: number;
      timeoutMs?: number;
    }
  | {
      type: "keys_get_result";
      requestId: string;
      valuesJsonById: Record<string, string>;
      errorCode?: string;
    }
  | {
      type: "keys_set_ack";
      requestId: string;
      errorCode?: string;
    }
  | {
      type: "creds_save_ack";
      requestId: string;
      errorCode?: string;
    };

export type WorkerToMainMessage =
  | {
      type: "ready";
      pid?: number;
    }
  | {
      type: "pong";
      requestId: string;
    }
  | {
      type: "rpc_result";
      requestId: string;
      ok: true;
      data?: unknown;
    }
  | {
      type: "rpc_error";
      requestId: string;
      errorCode: string;
      message: string;
    }
  | {
      type: "qr";
      qr: string;
    }
  | {
      type: "pairing_ready";
    }
  | {
      type: "pairing_approved";
    }
  | {
      type: "connection";
      state: "pairing" | "open" | "reconnecting" | "closed" | "logged_out";
      loggedOut?: boolean;
      restartRequired?: boolean;
      statusCode?: number;
      connectedAtIso?: string;
      own?: OwnIdentityInfo;
    }
  | {
      type: "keys_get";
      requestId: string;
      category: keyof SignalDataTypeMap;
      ids: string[];
    }
  | {
      type: "keys_set";
      requestId: string;
      entries: SerializedSignalKeyEntry[];
    }
  | {
      type: "creds_update";
      requestId: string;
      credsJson: string;
    }
  | {
      type: "history_set";
      chats: Chat[];
      contacts: Contact[];
      messages: WAMessage[];
      lidPnMappings?: LIDMapping[];
      syncType?: number | null;
      progress?: number | null;
      chunkOrder?: number | null;
      isLatest?: boolean;
    }
  | {
      type: "history_status";
      syncType: number;
      status: "complete" | "paused";
      explicit: boolean;
    }
  | {
      type: "messages_upsert";
      upsertType: MessageUpsertType;
      messages: WAMessage[];
    }
  | {
      type: "messages_update";
      updates: WAMessageUpdate[];
    }
  | {
      type: "messages_delete";
      deletion: BaileysEventMap["messages.delete"];
    }
  | {
      type: "messages_reaction";
      reactions: BaileysEventMap["messages.reaction"];
    }
  | {
      type: "chats_upsert";
      chats: Chat[];
    }
  | {
      type: "chats_update";
      chats: ChatUpdate[];
    }
  | {
      type: "contacts_upsert";
      contacts: Contact[];
    }
  | {
      type: "contacts_update";
      contacts: Array<Partial<Contact>>;
    }
  | {
      type: "groups_upsert";
      groups: GroupMetadata[];
    }
  | {
      type: "groups_update";
      groups: Array<Partial<GroupMetadata>>;
    }
  | {
      type: "group_participants_update";
      update: {
        id: string;
        action: string;
        participants: string[];
      };
    }
  | {
      type: "lid_mapping_update";
      mapping: LIDMapping;
    }
  | {
      type: "error";
      errorCode: string;
    };

export function extractParticipantJids(
  participants: BaileysEventMap["group-participants.update"]["participants"],
): string[] {
  return participants
    .map((participant) => {
      if (typeof participant === "string") {
        return participant;
      }
      if (participant && typeof participant === "object" && "id" in participant) {
        return String((participant as { id: unknown }).id);
      }
      return "";
    })
    .filter((id) => id.length > 0);
}

export function isMainToWorkerMessage(value: unknown): value is MainToWorkerMessage {
  return (
    typeof value === "object" &&
    value !== null &&
    "type" in value &&
    typeof (value as { type?: unknown }).type === "string"
  );
}

export function isWorkerToMainMessage(value: unknown): value is WorkerToMainMessage {
  return (
    typeof value === "object" &&
    value !== null &&
    "type" in value &&
    typeof (value as { type?: unknown }).type === "string"
  );
}

export type WAMessageKeyLike = WAMessageKey;
