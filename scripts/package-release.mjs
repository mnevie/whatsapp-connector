import { spawnSync } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { getPlatformKind } from "@mnevie/connector-kit/platform";

export function buildPackageReleasePlan(platformKind, env) {
  const hasAppleSigning = Boolean(env.CSC_LINK && env.CSC_KEY_PASSWORD);
  const hasAppleApiKeyNotarization = Boolean(
    env.APPLE_API_KEY && env.APPLE_API_KEY_ID && env.APPLE_API_ISSUER,
  );
  const hasAppleIdNotarization = Boolean(
    env.APPLE_ID && env.APPLE_APP_SPECIFIC_PASSWORD && env.APPLE_TEAM_ID,
  );
  const hasAppleNotarization = hasAppleApiKeyNotarization || hasAppleIdNotarization;
  const hasWindowsSigning = Boolean(env.WIN_CSC_LINK && env.WIN_CSC_KEY_PASSWORD);
  const shouldPublish = env.MNEVIE_RELEASE_PUBLISH === "1";

  const args = [
    "exec",
    "electron-builder",
    "--config",
    "electron-builder.release.yml",
    "--publish",
    shouldPublish ? "always" : "never",
  ];

  const envOverrides = {};

  if (platformKind === "macos") {
    args.push("--mac", "dmg", "zip");
    if (!hasAppleSigning) {
      args.push("-c.mac.identity=null");
      envOverrides.CSC_IDENTITY_AUTO_DISCOVERY = "false";
    }
    if (!hasAppleNotarization) {
      args.push("-c.mac.notarize=false");
    }
    return {
      args,
      envOverrides,
      signed: hasAppleSigning,
      notarized: hasAppleSigning && hasAppleNotarization,
    };
  }

  if (platformKind === "windows") {
    if (hasWindowsSigning) {
      args.push("--win", "nsis", "dir");
    } else {
      args.push("--win", "dir", "-c.win.signAndEditExecutable=false");
      envOverrides.CSC_IDENTITY_AUTO_DISCOVERY = "false";
    }
    return {
      args,
      envOverrides,
      signed: hasWindowsSigning,
      notarized: false,
    };
  }

  args.push("--linux", "dir");
  return {
    args,
    envOverrides,
    signed: false,
    notarized: false,
  };
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
  const platformKind = getPlatformKind();
  const plan = buildPackageReleasePlan(platformKind, process.env);

  const result = spawnSync("pnpm", plan.args, {
    cwd: root,
    stdio: "inherit",
    shell: platformKind === "windows",
    env: {
      ...process.env,
      ...plan.envOverrides,
    },
  });

  process.exit(result.status ?? 1);
}
