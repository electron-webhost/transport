import { copyFileSync, mkdirSync, rmSync } from "node:fs";

// Called in the package directory before tsc so deleted or renamed modules cannot ship.
rmSync("dist", { recursive: true, force: true });
mkdirSync("dist");
copyFileSync(new URL("../docs/spec.md", import.meta.url), "dist/spec.md");
