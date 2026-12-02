import { contextBridge, ipcRenderer } from "electron";
import type {
  ControlWindowTab,
  ExportDiagnosticsResult,
  MnevieWhatsAppBridge,
  RequestPairingCodeResult,
  WhatsAppControlUiState,
} from "./ipc-types.js";

const bridge: MnevieWhatsAppBridge = {
  getState: () => ipcRenderer.invoke("wa:get-state") as Promise<WhatsAppControlUiState>,
  onStateChanged: (listener) => {
    const wrapped = (_event: unknown, state: WhatsAppControlUiState) => {
      listener(state);
    };
    ipcRenderer.on("wa:state", wrapped);
    return () => {
      ipcRenderer.off("wa:state", wrapped);
    };
  },
  onNavigateTab: (listener) => {
    const wrapped = (_event: unknown, tab: ControlWindowTab) => {
      listener(tab);
    };
    ipcRenderer.on("wa:navigate-tab", wrapped);
    return () => {
      ipcRenderer.off("wa:navigate-tab", wrapped);
    };
  },
  acceptRiskDisclosure: () =>
    ipcRenderer.invoke("wa:accept-risk-disclosure") as Promise<WhatsAppControlUiState>,
  signInMnevie: () => ipcRenderer.invoke("wa:sign-in") as Promise<WhatsAppControlUiState>,
  startPairing: (options) =>
    ipcRenderer.invoke("wa:start-pairing", options) as Promise<WhatsAppControlUiState>,
  requestPairingCode: (phoneNumber) =>
    ipcRenderer.invoke(
      "wa:request-pairing-code",
      phoneNumber,
    ) as Promise<RequestPairingCodeResult>,
  relinkWhatsApp: () => ipcRenderer.invoke("wa:relink") as Promise<WhatsAppControlUiState>,
  setSyncSettings: (input) =>
    ipcRenderer.invoke("wa:set-sync-settings", input) as Promise<WhatsAppControlUiState>,
  setLocalFilterMode: (filterMode) =>
    ipcRenderer.invoke("wa:set-local-filter-mode", filterMode) as Promise<WhatsAppControlUiState>,
  toggleChatExcluded: (externalId, excluded) =>
    ipcRenderer.invoke(
      "wa:toggle-chat-excluded",
      externalId,
      excluded,
    ) as Promise<WhatsAppControlUiState>,
  toggleChatAttachments: (externalId, enabled) =>
    ipcRenderer.invoke(
      "wa:toggle-chat-attachments",
      externalId,
      enabled,
    ) as Promise<WhatsAppControlUiState>,
  pauseCapture: () => ipcRenderer.invoke("wa:pause-capture") as Promise<WhatsAppControlUiState>,
  resumeCapture: () => ipcRenderer.invoke("wa:resume-capture") as Promise<WhatsAppControlUiState>,
  disconnectAndUnlink: () =>
    ipcRenderer.invoke("wa:disconnect-unlink") as Promise<WhatsAppControlUiState>,
  takeOverHere: () => ipcRenderer.invoke("wa:takeover-here") as Promise<WhatsAppControlUiState>,
  refreshPolicy: () => ipcRenderer.invoke("wa:refresh-policy") as Promise<WhatsAppControlUiState>,
  checkForUpdates: () =>
    ipcRenderer.invoke("wa:check-updates") as Promise<WhatsAppControlUiState>,
  downloadAndInstallUpdate: () =>
    ipcRenderer.invoke("wa:download-update") as Promise<WhatsAppControlUiState>,
  quitAndInstallUpdate: () =>
    ipcRenderer.invoke("wa:quit-install-update") as Promise<void>,
  exportDiagnostics: () =>
    ipcRenderer.invoke("wa:export-diagnostics") as Promise<ExportDiagnosticsResult>,
  openWebChannelSettings: () =>
    ipcRenderer.invoke("wa:open-web-settings") as Promise<void>,
};

contextBridge.exposeInMainWorld("mnevieWhatsApp", bridge);
