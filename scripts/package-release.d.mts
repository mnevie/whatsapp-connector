import type { PlatformKind } from "@mnevie/connector-kit/platform";

export interface PackageReleasePlan {
  args: string[];
  envOverrides: Record<string, string>;
  signed: boolean;
  notarized: boolean;
}

export function buildPackageReleasePlan(
  platformKind: PlatformKind,
  env: Record<string, string | undefined>,
): PackageReleasePlan;
