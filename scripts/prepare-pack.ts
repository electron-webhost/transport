import { copyFileSync, mkdirSync, rmSync } from "node:fs";

// Build each tarball from an empty dist directory.
rmSync("dist", { recursive: true, force: true });
mkdirSync("dist");
copyFileSync(new URL("../docs/spec.md", import.meta.url), "dist/spec.md");
