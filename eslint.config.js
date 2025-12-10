import js from "@eslint/js";
import globals from "globals";

export default [
    js.configs.recommended,
    {
        languageOptions: {
            ecmaVersion: 2022,
            sourceType: "module",
            globals: {
                ...globals.node,
                ...globals.jest, // In case we add Jest later, though currently using manual tests
            },
        },
        rules: {
            // Possible Errors
            "no-unused-vars": ["error", { "argsIgnorePattern": "^_" }],
            "no-await-in-loop": "warn",
            "no-promise-executor-return": "off",
            "no-unsafe-finally": "error",

            // Best Practices
            "eqeqeq": ["error", "always", { "null": "ignore" }],
            "curly": ["error", "multi-line"],
            "no-eval": "error",
            "no-implied-eval": "error",
            "require-await": "off",
            "no-return-await": "off", // Deprecated, usually handled by other rules or runtime optimizations

            // Style / Modern JS
            "no-var": "error",
            "prefer-const": "error",
            "no-console": "off", // It's a database server/CLI, console is useful
        },
    },
    {
        files: ["tests/**/*.js"],
        rules: {
            "no-await-in-loop": "off",
        }
    }
];
