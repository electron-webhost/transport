import { defineConfig } from "oxlint";

export default defineConfig({
  plugins: ["eslint", "typescript", "unicorn", "oxc", "import", "promise", "vitest"],
  categories: { correctness: "error", suspicious: "warn" },
  options: { typeAware: true },
  env: { browser: true, node: true },
  ignorePatterns: ["**/dist/**", "bench/transport/results/**"],
  rules: {
    "unicorn/filename-case": ["error", { case: "kebabCase" }],
    "import/no-cycle": "error",
    "import/no-unassigned-import": "warn",
  },
});
