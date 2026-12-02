import fs from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, expect, it, vi } from "vitest";
import {
  CONTROL_WINDOW_IPC_CHANNELS,
  CONTROL_WINDOW_WEB_PREFERENCES,
  createControlWindowController,
  isAllowedControlWindowNavigation,
  resolveControlWindowAssetPaths,
  type BrowserWindowLike,
} from "../src/ui/control-window.js";
import type { WhatsAppConnectorServiceHandle } from "../src/runtime/whatsapp-connector-service.js";
import type { WhatsAppControlUiState } from "../src/ui/ipc-types.js";

const mockHandlers = new Map<string, (...args: unknown[]) => unknown>();

vi.mock("electron", () => ({
  BrowserWindow: class MockBrowserWindow {},
  ipcMain: {
    handle: (channel: string, handler: (...args: unknown[]) => unknown) => {
      mockHandlers.set(channel, handler);
    },
    removeHandler: (channel: string) => {
      mockHandlers.delete(channel);
    },
  },
}));

function makeStubUiState(): WhatsAppControlUiState {
  return {
    clientVersion: "0.1.0",
    shellStatus: "disconnected",
    statusDetail: null,
    accountLabel: null,
    authState: "signed_out",
    installationId: null,
    generation: 1,
    queuedEvents: 0,
    queueAgeSec: 0,
    riskDisclosure: { accepted: false, version: "2026-12-01", acceptedAtIso: null },
    syncSettings: { mode: "live", backfillDays: 7, localCapturePaused: false },
    localFilterMode: "opt_out",
    serverFilterMode: null,
    pairingState: "idle",
    qrDataUrl: null,
    pairingCode: null,
    lastSeenAtIso: null,
    offlineSinceIso: null,
    offlineDurationSec: 0,
    offlineNudgeActive: false,
    wiped: false,
    takeoverDisplaced: false,
    updateRequiredMinVersion: null,
    updaterStatus: { state: "idle" },
    lastPolicySyncAtIso: null,
    chats: [],
    lastError: null,
    webChannelSettingsUrl: "https://mnevie.com/settings/whatsapp-channels",
  };
}

describe("ControlWindowController & UI security invariants", () => {
  it("enforces strict CSP in app.html and CommonJS format in dist/ui/preload.cjs", () => {
    const { appHtmlPath, preloadPath } = resolveControlWindowAssetPaths();
    expect(fs.existsSync(appHtmlPath)).toBe(true);
    expect(fs.existsSync(preloadPath)).toBe(true);

    const html = fs.readFileSync(appHtmlPath, "utf8");
    expect(html).toContain(
      "default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'none';",
    );
    expect(html).not.toMatch(/<script[^>]+src=["']https?:\/\//i);
    expect(html).not.toMatch(/<img[^>]+src=["']https?:\/\//i);

    const preloadJs = fs.readFileSync(preloadPath, "utf8");
    expect(preloadJs).toContain("contextBridge.exposeInMainWorld");
    expect(preloadJs).toContain('"mnevieWhatsApp"');
    expect(preloadJs).not.toMatch(/\bexport\s+/);
  });

  it("configures sandboxed BrowserWindow webPreferences, denies popups/external navigation, and hides on close when not quitting", async () => {
    const state = makeStubUiState();
    const listeners = new Map<string, Array<(...args: unknown[]) => void>>();
    const sentMessages: Array<{ channel: string; args: unknown[] }> = [];
    let openHandler: (() => { action: "deny" }) | null = null;
    let navHandler: ((event: { preventDefault(): void }, url: string) => void) | null = null;
    const hideSpy = vi.fn();
    const showSpy = vi.fn();
    const closeSpy = vi.fn();

    const fakeWin: BrowserWindowLike = {
      isDestroyed: () => false,
      isMinimized: () => false,
      restore: () => {},
      show: showSpy,
      focus: () => {},
      hide: hideSpy,
      close: closeSpy,
      loadFile: vi.fn().mockResolvedValue(undefined),
      on: (event, listener) => {
        const list = listeners.get(event) ?? [];
        list.push(listener as (...args: unknown[]) => void);
        listeners.set(event, list);
      },
      webContents: {
        setWindowOpenHandler: (handler) => {
          openHandler = handler;
        },
        on: (_event, listener) => {
          navHandler = listener;
        },
        send: (channel, ...args) => {
          sentMessages.push({ channel, args });
        },
      },
    };

    const acceptRiskSpy = vi.fn().mockResolvedValue({
      ...state,
      riskDisclosure: { accepted: true, version: "2026-12-01", acceptedAtIso: "2026-12-01T14:00:00.000Z" },
    });

    const mockService = {
      getUiState: () => state,
      onStateChanged: () => () => {},
      acceptRiskDisclosure: acceptRiskSpy,
    } as unknown as WhatsAppConnectorServiceHandle;

    let quitting = false;
    const appHtmlPath = path.resolve("dist/ui/app.html");
    const preloadPath = path.resolve("dist/ui/preload.cjs");
    const appFileUrl = pathToFileURL(appHtmlPath).toString();

    const capturedOptions: Electron.BrowserWindowConstructorOptions[] = [];
    const controller = createControlWindowController({
      service: mockService,
      isQuitting: () => quitting,
      appHtmlPath,
      preloadPath,
      createWindow: (opts) => {
        capturedOptions.push(opts);
        return fakeWin;
      },
    });

    expect(controller.getWebPreferences()).toEqual({
      ...CONTROL_WINDOW_WEB_PREFERENCES,
      preload: preloadPath,
    });

    await controller.open("chats");
    expect(capturedOptions[0]?.webPreferences).toMatchObject({
      contextIsolation: true,
      nodeIntegration: false,
      sandbox: true,
      webviewTag: false,
      allowRunningInsecureContent: false,
      preload: preloadPath,
    });
    expect(showSpy).toHaveBeenCalledOnce();
    expect(sentMessages.some((m) => m.channel === "wa:state")).toBe(true);
    expect(sentMessages.some((m) => m.channel === "wa:navigate-tab" && m.args[0] === "chats")).toBe(
      true,
    );

    // Window open denied & external nav blocked.
    expect(openHandler!()).toEqual({ action: "deny" });
    const navPrevented = vi.fn();
    navHandler!({ preventDefault: navPrevented }, "https://evil.example/phish");
    expect(navPrevented).toHaveBeenCalledOnce();

    const allowedPrevented = vi.fn();
    navHandler!({ preventDefault: allowedPrevented }, appFileUrl);
    expect(allowedPrevented).not.toHaveBeenCalled();
    expect(isAllowedControlWindowNavigation(`${appFileUrl}#chats`, appFileUrl)).toBe(true);
    expect(isAllowedControlWindowNavigation("file:///etc/passwd", appFileUrl)).toBe(false);

    // Close hides instead of destroying when not quitting.
    const closePrevented = vi.fn();
    listeners.get("close")?.forEach((fn) => fn({ preventDefault: closePrevented }));
    expect(closePrevented).toHaveBeenCalledOnce();
    expect(hideSpy).toHaveBeenCalledOnce();

    // All IPC channels registered and invoke service cleanly.
    for (const ch of CONTROL_WINDOW_IPC_CHANNELS) {
      expect(mockHandlers.has(ch)).toBe(true);
    }
    await mockHandlers.get("wa:accept-risk-disclosure")!();
    expect(acceptRiskSpy).toHaveBeenCalledOnce();

    // Dispose cleans up handlers and closes window when quitting.
    quitting = true;
    controller.dispose();
    expect(closeSpy).toHaveBeenCalledOnce();
    expect(mockHandlers.size).toBe(0);
  });
});
