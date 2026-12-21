import { execSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";

const currentDir = path.dirname(fileURLToPath(import.meta.url));

function resolveBuildVersion(): string {
  const envVersion = process.env.VITE_APP_VERSION?.trim();
  if (envVersion) {
    return envVersion.startsWith("v") ? envVersion : `v${envVersion}`;
  }

  try {
    const gitTag = execSync("git describe --tags --abbrev=0", {
      cwd: path.resolve(currentDir, ".."),
      stdio: ["ignore", "pipe", "ignore"],
    })
      .toString()
      .trim();
    if (gitTag) {
      return gitTag;
    }
  } catch {
    // No git tags available yet; fall back to Cargo.toml workspace version.
  }

  try {
    const cargoToml = fs.readFileSync(
      path.resolve(currentDir, "../Cargo.toml"),
      "utf8",
    );
    const section = cargoToml.match(
      /\[workspace\.package\][\s\S]*?^version\s*=\s*"([^"]+)"/m,
    );
    if (section?.[1]) {
      return `v${section[1]}`;
    }
  } catch {
    // Ignore when built outside the monorepo root.
  }

  return "";
}

const buildVersion = resolveBuildVersion();

export default defineConfig({
  plugins: [react(), tailwindcss()],
  define: {
    __RUSTCDC_BUILD_VERSION__: JSON.stringify(buildVersion),
  },
  server: {
    host: "0.0.0.0",
    port: 4321,
  },
  build: {
    outDir: "dist",
    emptyOutDir: true,
    sourcemap: false,
  },
});
