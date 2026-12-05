#!/usr/bin/env node
import { spawnSync } from "node:child_process";
import { chmodSync, constants, copyFileSync, cpSync, existsSync, mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const output = path.resolve(process.argv[2] ?? path.join(root, "artifacts"));
const manifest = JSON.parse(readFileSync(path.join(root, "package.json"), "utf8"));
const releaseVersion = process.argv[3] ?? manifest.version;
if (!/^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-[0-9A-Za-z.-]+)?$/.test(releaseVersion)) {
  throw new Error(`Invalid release version: ${releaseVersion}`);
}
const builtVersion = JSON.parse(readFileSync(path.join(root, "dist", "version.json"), "utf8")).version;
if (builtVersion !== releaseVersion) throw new Error(`Built version ${builtVersion} does not match ${releaseVersion}`);
manifest.version = releaseVersion;
const filename = `${manifest.name.replace(/^@/, "").replaceAll("/", "-")}-${manifest.version}.tgz`;
const artifact = path.join(output, filename);

if (existsSync(artifact)) throw new Error(`Release artifact already exists: ${artifact}`);
mkdirSync(output, { recursive: true });
const stage = mkdtempSync(path.join(root, ".release-stage-"));
try {
  for (const entry of ["package.json", "pnpm-lock.yaml", "pnpm-workspace.yaml", "dist", "migrations", "configs", "README.md", "LICENSE"]) {
    cpSync(path.join(root, entry), path.join(stage, entry), { recursive: true });
  }
  const nativeDir = process.env.TWINNY_NATIVE_ARTIFACTS;
  if (!nativeDir) throw new Error("TWINNY_NATIVE_ARTIFACTS must contain native bridge builds");
  for (const target of ["x86_64-unknown-linux-gnu", "x86_64-pc-windows-msvc", "x86_64-apple-darwin", "aarch64-apple-darwin"]) {
    const executable = `twinny-app-server-bridge${target.includes("windows") ? ".exe" : ""}`;
    const destination = path.join(stage, "dist", "native", target, executable);
    mkdirSync(path.dirname(destination), { recursive: true });
    copyFileSync(path.join(nativeDir, `native-${target}`, executable), destination, constants.COPYFILE_EXCL);
    if (!target.includes("windows")) chmodSync(destination, 0o755);
  }
  run("pnpm", ["install", "--prod", "--frozen-lockfile", "--config.node-linker=hoisted", "--package-import-method=copy", "--ignore-scripts"], stage);
  manifest.bundleDependencies = true;
  writeFileSync(path.join(stage, "package.json"), `${JSON.stringify(manifest, null, 2)}\n`);
  run("npm", ["pack", "--ignore-scripts", "--silent", "--pack-destination", stage], stage);
  copyFileSync(path.join(stage, filename), artifact, constants.COPYFILE_EXCL);
} finally {
  rmSync(stage, { recursive: true, force: true });
}

function run(command, args, cwd) {
  let executable = command;
  if (process.platform === "win32") {
    const cli = command === "pnpm" ? process.env.npm_execpath : path.join(path.dirname(process.execPath), "node_modules", "npm", "bin", "npm-cli.js");
    if (command === "pnpm" && cli && path.isAbsolute(cli) && /^pnpm\.exe$/i.test(path.basename(cli))) {
      executable = cli;
    } else {
      if (!cli || !/\.(?:c?js|mjs)$/i.test(cli)) throw new Error(`Cannot resolve ${command} entry point`);
      executable = process.execPath;
      args = [cli, ...args];
    }
  }
  const result = spawnSync(executable, args, { cwd, stdio: "inherit", windowsHide: process.platform === "win32" });
  if (result.error) throw result.error;
  if (result.status !== 0) throw new Error(`${command} failed with status ${result.status}`);
}
