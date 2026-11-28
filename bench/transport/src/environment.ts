import { execFileSync, execSync } from "node:child_process";
import { readFileSync, readdirSync } from "node:fs";
import { createRequire } from "node:module";
import { arch, cpus, loadavg, availableParallelism, platform, release, totalmem } from "node:os";

export interface Environment {
  commit: string;
  /** Whether the working tree had uncommitted changes (`git status --porcelain`) when the run started. */
  dirty: boolean;
  node: string;
  v8: string;
  ws: string;
  cpu: string;
  cores: number;
  arch: string;
  platform: string;
  osRelease: string;
  totalMemoryBytes: number;
  recordedAt: string;
  loadAverage: number[];
  availableCores: number;
  speedMHz?: number;
  governor?: string;
  power?: string;
  warnings: string[];
  ci: boolean;
}

function git(args: string): string {
  return execSync(`git ${args}`, { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] });
}

export function environment(): Environment {
  let commit = "unknown";
  let dirty = false;
  try {
    commit = git("rev-parse --short HEAD").trim();
    dirty = git("status --porcelain").trim().length > 0;
  } catch {}
  const cores = cpus();
  const loads = loadavg();
  const availableCores = availableParallelism();
  let power: string | undefined;
  let governor: string | undefined;
  try {
    governor = readFileSync("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor", "utf8").trim();
  } catch {}
  try {
    if (platform() === "darwin") {
      power = execFileSync("pmset", ["-g", "batt"], { encoding: "utf8" }).split("\n")[0];
    } else if (platform() === "linux") {
      for (const device of readdirSync("/sys/class/power_supply")) {
        const path = "/sys/class/power_supply/" + device;
        if (readFileSync(path + "/type", "utf8").trim() === "Battery") {
          power = readFileSync(path + "/status", "utf8").trim();
          break;
        }
      }
    } else if (platform() === "win32") {
      const status = execFileSync(
        "powershell.exe",
        ["-NoProfile", "-Command", "(Get-CimInstance Win32_Battery).BatteryStatus"],
        { encoding: "utf8", timeout: 3000 },
      ).trim();
      if (status) power = status === "1" ? "discharging" : "BatteryStatus " + status;
    }
  } catch {}
  const warnings: string[] = [];
  if (loads[0] > availableCores * 0.75) warnings.push("High starting load");
  if (/battery power|discharging/i.test(power ?? "")) warnings.push("Running on battery");
  const require = createRequire(import.meta.url);
  const wsPackage: unknown = require("ws/package.json");
  const ws =
    typeof wsPackage === "object" &&
    wsPackage !== null &&
    "version" in wsPackage &&
    typeof wsPackage.version === "string"
      ? wsPackage.version
      : "unknown";
  return {
    commit,
    dirty,
    node: process.versions.node,
    v8: process.versions.v8,
    ws,
    loadAverage: loads,
    availableCores,
    speedMHz: cores[0]?.speed,
    governor,
    power,
    warnings,
    ci: !!process.env.CI,
    cpu: cores[0]?.model ?? "unknown",
    cores: cpus().length,
    arch: arch(),
    platform: platform(),
    osRelease: release(),
    totalMemoryBytes: totalmem(),
    recordedAt: new Date().toISOString(),
  };
}
