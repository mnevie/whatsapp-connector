// @ts-check
import js from "@eslint/js";
import tseslint from "typescript-eslint";

const PLATFORM_BAN_MESSAGE =
  "Direct process.platform / os.platform() access is forbidden in connector apps. Delegate OS logic to @mnevie/connector-kit/platform (ADR-005 D06).";

export default tseslint.config(
  {
    ignores: [
      "**/dist/**",
      "**/release-smoke/**",
      "**/node_modules/**",
      "**/coverage/**",
      "**/.data/**",
    ],
  },
  js.configs.recommended,
  ...tseslint.configs.recommended,
  {
    files: ["**/*.js", "**/*.mjs", "**/*.cjs"],
    languageOptions: {
      globals: {
        Buffer: "readonly",
        Headers: "readonly",
        Request: "readonly",
        Response: "readonly",
        URL: "readonly",
        clearTimeout: "readonly",
        console: "readonly",
        fetch: "readonly",
        process: "readonly",
        setTimeout: "readonly",
      },
    },
  },
  {
    rules: {
      "@typescript-eslint/no-unused-vars": ["warn", { argsIgnorePattern: "^_" }],
      "@typescript-eslint/no-explicit-any": "warn",
      "no-restricted-properties": [
        "error",
        {
          object: "process",
          property: "platform",
          message: PLATFORM_BAN_MESSAGE,
        },
        {
          object: "os",
          property: "platform",
          message: PLATFORM_BAN_MESSAGE,
        },
      ],
      "no-restricted-syntax": [
        "error",
        {
          selector: "MemberExpression[object.name='process'][property.value='platform']",
          message: PLATFORM_BAN_MESSAGE,
        },
        {
          selector:
            "MemberExpression[object.type='MemberExpression'][object.property.name='process'][property.name='platform']",
          message: PLATFORM_BAN_MESSAGE,
        },
        {
          selector:
            "VariableDeclarator[init.name='process'] ObjectPattern > Property[key.name='platform']",
          message: PLATFORM_BAN_MESSAGE,
        },
        {
          selector:
            "VariableDeclarator[init.name='os'] ObjectPattern > Property[key.name='platform']",
          message: PLATFORM_BAN_MESSAGE,
        },
      ],
    },
  },
);
