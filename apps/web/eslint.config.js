import js from "@eslint/js";
import tseslint from "@typescript-eslint/eslint-plugin";
import tsparser from "@typescript-eslint/parser";
import reactHooks from "eslint-plugin-react-hooks";
import reactRefresh from "eslint-plugin-react-refresh";
import globals from "globals";
import { frontendGuardConfig } from '../../packages/athena-frontend/eslint-rules.js';

export default [
  frontendGuardConfig(tsparser, new URL('../..', import.meta.url).pathname),
  { ignores: ["dist", "node_modules", "src/api/generated"] },
  {
    files: ["**/*.{ts,tsx}"],
    languageOptions: {
      ecmaVersion: 2020,
      globals: {
        ...globals.browser,
        React: "readonly",
        JSX: "readonly",
      },
      parser: tsparser,
      parserOptions: {
        ecmaFeatures: {
          jsx: true,
        },
      },
    },
    plugins: {
      "@typescript-eslint": tseslint,
      "react-hooks": reactHooks,
      "react-refresh": reactRefresh,
    },
    rules: {
      ...js.configs.recommended.rules,
      ...tseslint.configs.recommended.rules,
      // Preserve the established Hooks lint contract. Plugin 7's
      // `recommended` preset also enables React Compiler rules, which is a
      // separate product-wide migration rather than part of this toolchain
      // security update.
      "react-hooks/rules-of-hooks": "error",
      "react-hooks/exhaustive-deps": "warn",
      // ESLint 10 newly adds this rule to `eslint:recommended`; adopting it is
      // an independent code-quality migration.
      "no-useless-assignment": "off",
      "react-refresh/only-export-components": [
        "warn",
        { allowConstantExport: true },
      ],
      // Disable no-undef as TypeScript handles this
      "no-undef": "off",
    },
  },
  {
    files: ["vite.config.ts", "vite.hosted.config.ts", "vitest.config.ts", "vitest.hosted.config.ts"],
    languageOptions: {
      globals: {
        ...globals.node,
      },
    },
  },
  {
    files: ["src/**/*.{ts,tsx}"],
    ignores: [
      "src/hosted/**",
      "src/generated/ProductAppEntry.tsx",
      "src/**/__tests__/**",
      "src/**/*.test.ts",
      "src/**/*.test.tsx",
    ],
    rules: {
      "no-restricted-imports": [
        "error",
        {
          patterns: [
            {
              group: ["@/hosted/*", "@/ee/*"],
              message: "Core/shared web code must not import hosted or enterprise overlays.",
            },
          ],
        },
      ],
    },
  },
];
