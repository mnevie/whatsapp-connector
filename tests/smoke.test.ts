import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { ESLint } from "eslint";
import { describe, expect, it } from "vitest";
import {
  GOLDEN_WHATSAPP_GROUP_MESSAGE,
  INGESTION_SCHEMA_VERSION,
  INGESTION_SCOPES,
} from "@mnevie/ingestion-protocol";
import { InMemoryIngestionMockServer } from "@mnevie/ingestion-client/testing";
import {
  APP_NAME,
  createWhatsAppIngestionClient,
  validateWhatsAppBatch,
} from "../src/index.js";

describe("mnevie-whatsapp-connector M4.2/M5.1 smoke & ESLint bans", () => {
  it("submits WhatsApp golden batch via vendored @mnevie/ingestion-client", async () => {
    expect(APP_NAME).toBe("mnevie-whatsapp-connector");
    expect(INGESTION_SCHEMA_VERSION).toBe("2.0");

    const parsedBatch = validateWhatsAppBatch(GOLDEN_WHATSAPP_GROUP_MESSAGE);
    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_wa_smoke_001",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    const testBearer = ["test", "wa", "token", "001"].join("_");
    server.seedToken({
      token: testBearer,
      installationId: "inst_wa_smoke_001",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const client = createWhatsAppIngestionClient({
      baseUrl: "https://ingest.mnevie.test/v1",
      clientVersion: "0.1.0",
      getAccessToken: () => testBearer,
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
    });

    const res = await client.ingestEvents(parsedBatch.events);
    expect(res.receipts.length).toBe(parsedBatch.events.length);
    expect(res.receipts.every((r) => r.status === "accepted")).toBe(true);
  });

  it("enforces all M4.2 OS-API bans across all directories with zero src/platform exemption", async () => {
    const tempDir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-eslint-"));
    try {
      const eslint = new ESLint({
        overrideConfigFile: path.resolve("eslint.config.mjs"),
        cwd: tempDir,
      });

      const forbiddenSnippets = [
        {
          name: "process.platform even in src/platform/",
          filePath: path.join(tempDir, "src", "platform", "disallowed.ts"),
          code: `export const p = ${["process", "platform"].join(".")};\n`,
        },
        {
          name: "default os import",
          filePath: path.join(tempDir, "src", "bad-os.ts"),
          code: `import osMod from "node:os";\nexport const p = osMod.tmpdir();\n`,
        },
        {
          name: "computed process['platform']",
          filePath: path.join(tempDir, "src", "bad-computed.ts"),
          code: `const k = "plat" + "form";\nexport const p = process[k];\n`,
        },
        {
          name: "Reflect.get(process, 'platform')",
          filePath: path.join(tempDir, "src", "bad-reflect.ts"),
          code: `export const p = Reflect.get(process, "platform");\n`,
        },
        {
          name: "direct electron safeStorage import",
          filePath: path.join(tempDir, "src", "bad-safestorage.ts"),
          code: `import { safeStorage } from "electron";\nexport const s = safeStorage;\n`,
        },
        {
          name: "direct electron Tray import",
          filePath: path.join(tempDir, "src", "bad-tray.ts"),
          code: `import { Tray } from "electron";\nexport const t = Tray;\n`,
        },
        {
          name: "direct electron Notification import",
          filePath: path.join(tempDir, "src", "bad-notif.ts"),
          code: `import { Notification } from "electron";\nexport const n = Notification;\n`,
        },
        {
          name: "direct app.getPath call",
          filePath: path.join(tempDir, "src", "bad-getpath.ts"),
          code: `import { app } from "electron";\nexport const d = app.getPath("userData");\n`,
        },
        {
          name: "direct app.setLoginItemSettings call",
          filePath: path.join(tempDir, "src", "bad-login.ts"),
          code: `import { app } from "electron";\napp.setLoginItemSettings({ openAtLogin: true });\n`,
        },
        {
          name: "dynamic import('node:process') in src/platform/",
          filePath: path.join(tempDir, "src", "platform", "bad-dyn-proc.ts"),
          code: `export async function getP() {\n  const m = await import("node:process");\n  return m;\n}\n`,
        },
        {
          name: "dynamic import('node:os')",
          filePath: path.join(tempDir, "src", "bad-dyn-os.ts"),
          code: `export async function getO() {\n  const m = await import("node:os");\n  return m;\n}\n`,
        },
        {
          name: "dynamic import('electron')",
          filePath: path.join(tempDir, "src", "bad-dyn-electron.ts"),
          code: `export async function getE() {\n  const m = await import("electron");\n  return m;\n}\n`,
        },
      ];

      for (const snippet of forbiddenSnippets) {
        const results = await eslint.lintText(snippet.code, { filePath: snippet.filePath });
        const errors = results.reduce((sum, r) => sum + r.errorCount, 0);
        expect(errors, `Expected ESLint error for ${snippet.name}`).toBeGreaterThan(0);
      }
    } finally {
      fs.rmSync(tempDir, { recursive: true, force: true });
    }
  });
});
