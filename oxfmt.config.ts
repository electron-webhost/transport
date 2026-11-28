import { defineConfig } from "oxfmt";

export default defineConfig({
  ignorePatterns: ["**/dist/**", "bench/transport/results/**", "pnpm-lock.yaml"],
  sortImports: true,
  sortPackageJson: { sortScripts: true },
});
