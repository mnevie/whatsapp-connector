import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { fileURLToPath } from "node:url";

const require = createRequire(import.meta.url);
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const electronPath = require("electron");
const entryPath = path.join(root, "dist", "main.js");
const productName = "MnevieWhatsAppConnectorSmoke";

function runSmokeBinary(executablePath, args) {
  const result = spawnSync(executablePath, args, {
    cwd: root,
    encoding: "utf8",
    shell: false,
    timeout: 30_000,
    env: {
      ...process.env,
      MNEVIE_ELECTRON_SMOKE: "1",
    },
  });
  if (result.error) {
    throw result.error;
  }
  assert.equal(
    result.status,
    0,
    `Expected exit 0 from ${executablePath} ${args.join(" ")}, got ${result.status}\nstdout:\n${result.stdout}\nstderr:\n${result.stderr}`,
  );
  return result.stdout.trim();
}

const versionRes = spawnSync(electronPath, ["--version"], {
  cwd: root,
  encoding: "utf8",
  shell: false,
  timeout: 15_000,
});
assert.equal(versionRes.status, 0, `electron --version failed: ${versionRes.stderr}`);
assert.ok(versionRes.stdout.trim().length > 0, "Expected non-empty electron --version output");
console.log(`Electron binary version: ${versionRes.stdout.trim()}`);

assert.ok(fs.existsSync(entryPath), `Missing built smoke entrypoint: ${entryPath}`);
const devStdout = runSmokeBinary(electronPath, [entryPath, "--disable-gpu"]);
const devLine = devStdout
  .split(/\r?\n/)
  .map((l) => l.trim())
  .find((l) => l.startsWith("{"));
assert.ok(devLine, `Expected JSON smoke payload from ${entryPath}, got:\n${devStdout}`);
const devJson = JSON.parse(devLine);
assert.equal(devJson.ok, true);
assert.equal(devJson.protocolVersion, "2.0");
assert.equal(devJson.signalStoreOk, true);
assert.equal(devJson.utilityProcessOk, true);
assert.equal(devJson.uiSandboxOk, true);
assert.equal(devJson.updaterOk, true);
console.log(`Electron dist smoke passed: ${devLine}`);

const releaseSmokeDir = path.join(root, "release-smoke");
if (fs.existsSync(releaseSmokeDir)) {
  const candidates = [
    path.join(releaseSmokeDir, "mac-arm64", `${productName}.app`, "Contents", "MacOS", productName),
    path.join(releaseSmokeDir, "mac", `${productName}.app`, "Contents", "MacOS", productName),
    path.join(releaseSmokeDir, "mac-x64", `${productName}.app`, "Contents", "MacOS", productName),
    path.join(releaseSmokeDir, "mac-universal", `${productName}.app`, "Contents", "MacOS", productName),
    path.join(releaseSmokeDir, "win-unpacked", `${productName}.exe`),
  ];
  const packagedBinary = candidates.find((candidate) => fs.existsSync(candidate));
  assert.ok(
    packagedBinary,
    `release-smoke/ exists but no packaged binary found in: ${candidates.join(", ")}`,
  );
  const pkgStdout = runSmokeBinary(packagedBinary, ["--disable-gpu"]);
  const pkgLine = pkgStdout
    .split(/\r?\n/)
    .map((l) => l.trim())
    .find((l) => l.startsWith("{"));
  assert.ok(pkgLine, `Expected JSON smoke payload from packaged binary, got:\n${pkgStdout}`);
  const pkgJson = JSON.parse(pkgLine);
  assert.equal(pkgJson.ok, true);
  assert.equal(pkgJson.protocolVersion, "2.0");
  assert.equal(pkgJson.signalStoreOk, true);
  assert.equal(pkgJson.utilityProcessOk, true);
  assert.equal(pkgJson.uiSandboxOk, true);
  assert.equal(pkgJson.updaterOk, true);
  console.log(`Packaged Electron smoke passed (${path.relative(root, packagedBinary)}): ${pkgLine}`);
}
