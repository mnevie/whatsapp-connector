import { app } from "electron";
import { INGESTION_SCHEMA_VERSION } from "@mnevie/ingestion-protocol";
import { APP_NAME } from "./index.js";

if (process.env.MNEVIE_ELECTRON_SMOKE === "1") {
  const timeout = setTimeout(() => {
    console.error("Electron smoke timed out waiting for app.whenReady()");
    app.exit(1);
  }, 15_000);

  void app.whenReady().then(() => {
    clearTimeout(timeout);
    console.log(
      JSON.stringify({
        ok: true,
        app: APP_NAME,
        electron: process.versions.electron,
        protocolVersion: INGESTION_SCHEMA_VERSION,
      }),
    );
    app.exit(0);
  });
}
