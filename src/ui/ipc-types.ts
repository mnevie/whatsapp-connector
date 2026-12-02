import type { SanitizedDiagnosticsSnapshot } from "@mnevie/connector-kit/diagnostics";
import type { UpdaterStatusEvent } from "@mnevie/connector-kit/platform";
import type { ConnectorShellStatus } from "@mnevie/connector-kit/shell";

export interface RiskDisclosureState {
  accepted: boolean;
  version: string;
  acceptedAtIso: string | null;
}

export interface SyncSettingsState {
  mode: "live" | "backfill";
  backfillDays: number;
  localCapturePaused: boolean;
}

export type ControlWindowTab = "overview" | "pairing" | "chats" | "diagnostics";

export interface ChatListItemView {
  externalId: string;
  type: "direct" | "group" | "broadcast";
  title: string | null;
  lastActivityIso: string;
  localExcluded: boolean;
  serverExcluded: boolean;
  effectiveExcluded: boolean;
  localAttachmentsEnabled: boolean;
  localAttachmentsDisabled: boolean;
  serverAttachmentsEnabled: boolean;
  effectiveAttachmentsEnabled: boolean;
}

export interface WhatsAppControlUiState {
  clientVersion: string;
  shellStatus: ConnectorShellStatus;
  statusDetail: string | null;
  accountLabel: string | null;
  authState:
    | "signed_out"
    | "authenticated"
    | "requires_reconnect"
    | "revoked"
    | "takeover_displaced";
  installationId: string | null;
  generation: number;
  queuedEvents: number;
  queueAgeSec: number;
  riskDisclosure: RiskDisclosureState;
  syncSettings: SyncSettingsState;
  localFilterMode: "opt_out" | "opt_in";
  serverFilterMode: "opt_out" | "opt_in" | null;
  pairingState: "idle" | "qr_ready" | "code_ready" | "paired" | "requires_reconnect";
  qrDataUrl: string | null;
  pairingCode: string | null;
  lastSeenAtIso: string | null;
  offlineSinceIso: string | null;
  offlineDurationSec: number;
  offlineNudgeActive: boolean;
  wiped: boolean;
  takeoverDisplaced: boolean;
  updateRequiredMinVersion: string | null;
  updaterStatus: UpdaterStatusEvent;
  lastPolicySyncAtIso: string | null;
  chats: ChatListItemView[];
  lastError: string | null;
  webChannelSettingsUrl: string;
}

export interface ExportDiagnosticsResult {
  snapshot: SanitizedDiagnosticsSnapshot;
  filePath: string;
}

export interface RequestPairingCodeResult {
  code: string;
  state: WhatsAppControlUiState;
}

export interface MnevieWhatsAppBridge {
  getState(): Promise<WhatsAppControlUiState>;
  onStateChanged(listener: (state: WhatsAppControlUiState) => void): () => void;
  onNavigateTab(listener: (tab: ControlWindowTab) => void): () => void;
  acceptRiskDisclosure(): Promise<WhatsAppControlUiState>;
  signInMnevie(): Promise<WhatsAppControlUiState>;
  startPairing(options?: { pairingCodeMode?: boolean }): Promise<WhatsAppControlUiState>;
  requestPairingCode(phoneNumber: string): Promise<RequestPairingCodeResult>;
  relinkWhatsApp(): Promise<WhatsAppControlUiState>;
  setSyncSettings(input: {
    mode: "live" | "backfill";
    backfillDays?: number;
  }): Promise<WhatsAppControlUiState>;
  setLocalFilterMode(filterMode: "opt_out" | "opt_in"): Promise<WhatsAppControlUiState>;
  toggleChatExcluded(externalId: string, excluded: boolean): Promise<WhatsAppControlUiState>;
  toggleChatAttachments(externalId: string, enabled: boolean): Promise<WhatsAppControlUiState>;
  pauseCapture(): Promise<WhatsAppControlUiState>;
  resumeCapture(): Promise<WhatsAppControlUiState>;
  disconnectAndUnlink(): Promise<WhatsAppControlUiState>;
  takeOverHere(): Promise<WhatsAppControlUiState>;
  refreshPolicy(): Promise<WhatsAppControlUiState>;
  checkForUpdates(): Promise<WhatsAppControlUiState>;
  downloadAndInstallUpdate(): Promise<WhatsAppControlUiState>;
  quitAndInstallUpdate(): Promise<void>;
  exportDiagnostics(): Promise<ExportDiagnosticsResult>;
  openWebChannelSettings(): Promise<void>;
}
