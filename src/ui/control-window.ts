import fs from "node:fs";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { BrowserWindow, ipcMain } from "electron";
import type { WhatsAppConnectorServiceHandle } from "../runtime/whatsapp-connector-service.js";
import type { ControlWindowTab } from "./ipc-types.js";

export const CONTROL_WINDOW_WEB_PREFERENCES = {
  contextIsolation: true,
  nodeIntegration: false,
  sandbox: true,
  webviewTag: false,
  allowRunningInsecureContent: false,
} as const;

export const CONTROL_WINDOW_IPC_CHANNELS = [
  "wa:get-state",
  "wa:accept-risk-disclosure",
  "wa:sign-in",
  "wa:start-pairing",
  "wa:request-pairing-code",
  "wa:relink",
  "wa:set-sync-settings",
  "wa:set-local-filter-mode",
  "wa:toggle-chat-excluded",
  "wa:toggle-chat-attachments",
  "wa:pause-capture",
  "wa:resume-capture",
  "wa:disconnect-unlink",
  "wa:takeover-here",
  "wa:refresh-policy",
  "wa:check-updates",
  "wa:download-update",
  "wa:quit-install-update",
  "wa:export-diagnostics",
  "wa:open-web-settings",
] as const;

export function isAllowedControlWindowNavigation(
  targetUrl: string,
  appFileUrl: string,
): boolean {
  if (targetUrl === appFileUrl) {
    return true;
  }
  return targetUrl.startsWith(`${appFileUrl}#`);
}

export function resolveControlWindowAssetPaths(): {
  appHtmlPath: string;
  preloadPath: string;
} {
  const candidates = [
    {
      appHtmlPath: fileURLToPath(new URL("./app.html", import.meta.url)),
      preloadPath: fileURLToPath(new URL("./preload.cjs", import.meta.url)),
    },
    {
      appHtmlPath: fileURLToPath(new URL("../../dist/ui/app.html", import.meta.url)),
      preloadPath: fileURLToPath(new URL("../../dist/ui/preload.cjs", import.meta.url)),
    },
  ];
  const found = candidates.find(
    (item) => fs.existsSync(item.appHtmlPath) && fs.existsSync(item.preloadPath),
  );
  return found ?? candidates[0]!;
}

export interface BrowserWindowLike {
  isDestroyed(): boolean;
  isMinimized(): boolean;
  restore(): void;
  show(): void;
  focus(): void;
  hide(): void;
  close(): void;
  loadFile(filePath: string): Promise<void>;
  on(event: "close", listener: (event: { preventDefault(): void }) => void): void;
  on(event: "closed", listener: () => void): void;
  webContents: {
    setWindowOpenHandler(handler: () => { action: "deny" }): void;
    on(
      event: "will-navigate",
      listener: (event: { preventDefault(): void }, url: string) => void,
    ): void;
    send(channel: string, ...args: unknown[]): void;
  };
}

export interface ControlWindowControllerOptions {
  service: WhatsAppConnectorServiceHandle;
  isQuitting: () => boolean;
  appHtmlPath?: string;
  preloadPath?: string;
  createWindow?: (options: Electron.BrowserWindowConstructorOptions) => BrowserWindowLike;
}

export interface ControlWindowController {
  open(tab?: ControlWindowTab): Promise<void>;
  getWindow(): BrowserWindowLike | null;
  getWebPreferences(): Electron.WebPreferences;
  dispose(): void;
}

export function createControlWindowController(
  options: ControlWindowControllerOptions,
): ControlWindowController {
  const defaults = resolveControlWindowAssetPaths();
  const appHtmlPath = path.resolve(options.appHtmlPath ?? defaults.appHtmlPath);
  const preloadPath = path.resolve(options.preloadPath ?? defaults.preloadPath);
  const appFileUrl = pathToFileURL(appHtmlPath).toString();

  const webPreferences: Electron.WebPreferences = {
    ...CONTROL_WINDOW_WEB_PREFERENCES,
    preload: preloadPath,
  };

  let win: BrowserWindowLike | null = null;
  let disposed = false;

  const sendStateToWindow = (state = options.service.getUiState()): void => {
    if (win && !win.isDestroyed()) {
      win.webContents.send("wa:state", state);
    }
  };

  const unsubscribeState = options.service.onStateChanged((state) => {
    sendStateToWindow(state);
  });

  const registerIpcHandlers = (): void => {
    for (const channel of CONTROL_WINDOW_IPC_CHANNELS) {
      ipcMain.removeHandler(channel);
    }

    ipcMain.handle("wa:get-state", async () => options.service.getUiState());
    ipcMain.handle("wa:accept-risk-disclosure", async () =>
      await options.service.acceptRiskDisclosure(),
    );
    ipcMain.handle("wa:sign-in", async () => await options.service.signInMnevie());
    ipcMain.handle(
      "wa:start-pairing",
      async (_ev, rawOpts?: { pairingCodeMode?: boolean }) => {
        const pairingCodeMode = Boolean(rawOpts?.pairingCodeMode);
        await options.service.startBaileys({ pairingCodeMode });
        return options.service.getUiState();
      },
    );
    ipcMain.handle("wa:request-pairing-code", async (_ev, phoneNumber: unknown) => {
      if (typeof phoneNumber !== "string") {
        throw new Error("Phone number must be a string.");
      }
      const code = await options.service.requestPairingCode(phoneNumber);
      return { code, state: options.service.getUiState() };
    });
    ipcMain.handle("wa:relink", async () => {
      await options.service.relinkWhatsApp();
      return options.service.getUiState();
    });
    ipcMain.handle(
      "wa:set-sync-settings",
      async (_ev, rawInput: { mode?: unknown; backfillDays?: unknown }) => {
        const mode = rawInput?.mode === "backfill" ? "backfill" : "live";
        const backfillDays =
          typeof rawInput?.backfillDays === "number" ? rawInput.backfillDays : undefined;
        return await options.service.setSyncSettings({ mode, backfillDays });
      },
    );
    ipcMain.handle("wa:set-local-filter-mode", async (_ev, mode: unknown) => {
      if (mode !== "opt_out" && mode !== "opt_in") {
        throw new Error("Invalid filter mode.");
      }
      return await options.service.setLocalFilterMode(mode);
    });
    ipcMain.handle(
      "wa:toggle-chat-excluded",
      async (_ev, externalId: unknown, excluded: unknown) => {
        if (typeof externalId !== "string" || typeof excluded !== "boolean") {
          throw new Error("Invalid chat exclusion arguments.");
        }
        return await options.service.toggleChatExcluded(externalId, excluded);
      },
    );
    ipcMain.handle(
      "wa:toggle-chat-attachments",
      async (_ev, externalId: unknown, enabled: unknown) => {
        if (typeof externalId !== "string" || typeof enabled !== "boolean") {
          throw new Error("Invalid chat attachment arguments.");
        }
        return await options.service.toggleChatAttachments(externalId, enabled);
      },
    );
    ipcMain.handle("wa:pause-capture", async () => await options.service.pauseCapture());
    ipcMain.handle("wa:resume-capture", async () => await options.service.resumeCapture());
    ipcMain.handle(
      "wa:disconnect-unlink",
      async () => await options.service.disconnectAndUnlink(),
    );
    ipcMain.handle("wa:takeover-here", async () => await options.service.takeOverHere());
    ipcMain.handle("wa:refresh-policy", async () => await options.service.refreshPolicy());
    ipcMain.handle("wa:check-updates", async () => await options.service.checkForUpdates());
    ipcMain.handle(
      "wa:download-update",
      async () => await options.service.downloadAndInstallUpdate(),
    );
    ipcMain.handle("wa:quit-install-update", async () => {
      options.service.quitAndInstallUpdate();
    });
    ipcMain.handle(
      "wa:export-diagnostics",
      async () => await options.service.exportDiagnostics(),
    );
    ipcMain.handle("wa:open-web-settings", async () => {
      await options.service.openWebChannelSettings();
    });
  };

  registerIpcHandlers();

  const createBrowserWindow =
    options.createWindow ??
    ((bwOptions) => new BrowserWindow(bwOptions) as unknown as BrowserWindowLike);

  const open = async (tab?: ControlWindowTab): Promise<void> => {
    if (disposed) return;

    if (!win || win.isDestroyed()) {
      win = createBrowserWindow({
        title: "Mnevie WhatsApp Connector",
        width: 820,
        height: 700,
        minWidth: 680,
        minHeight: 560,
        show: false,
        webPreferences,
      });

      win.webContents.setWindowOpenHandler(() => ({ action: "deny" }));
      win.webContents.on("will-navigate", (event, targetUrl) => {
        if (!isAllowedControlWindowNavigation(targetUrl, appFileUrl)) {
          event.preventDefault();
        }
      });
      win.on("close", (event) => {
        if (!options.isQuitting()) {
          event.preventDefault();
          win?.hide();
        }
      });
      win.on("closed", () => {
        win = null;
      });

      await win.loadFile(appHtmlPath);
    }

    if (win.isMinimized()) {
      win.restore();
    }
    win.show();
    win.focus();
    sendStateToWindow();
    if (tab) {
      win.webContents.send("wa:navigate-tab", tab);
    }
  };

  return {
    open,
    getWindow: () => win,
    getWebPreferences: () => ({ ...webPreferences }),
    dispose: () => {
      if (disposed) return;
      disposed = true;
      unsubscribeState();
      for (const channel of CONTROL_WINDOW_IPC_CHANNELS) {
        ipcMain.removeHandler(channel);
      }
      if (win && !win.isDestroyed()) {
        win.close();
      }
      win = null;
    },
  };
}
