// @ts-check
import eslint from '@eslint/js';
import prettier from 'eslint-config-prettier';
import reactHooks from 'eslint-plugin-react-hooks';
import simpleImportSort from 'eslint-plugin-simple-import-sort';
import tseslint from 'typescript-eslint';

export default tseslint.config(
  {
    ignores: ['**/dist/**', '**/node_modules/**', '**/gen/**', '**/.turbo/**', '**/coverage/**'],
  },

  // Type-checked linting for package/app source.
  {
    files: ['packages/**/*.ts', 'packages/**/*.tsx', 'apps/**/*.ts', 'apps/**/*.tsx'],
    extends: [eslint.configs.recommended, ...tseslint.configs.recommendedTypeChecked],
    languageOptions: {
      parserOptions: {
        projectService: true,
        tsconfigRootDir: import.meta.dirname,
      },
    },
    plugins: { 'simple-import-sort': simpleImportSort },
    rules: {
      'simple-import-sort/imports': 'error',
      'simple-import-sort/exports': 'error',
    },
  },

  // The SDK also runs where there is no page. What it needs of one goes through platform.ts.
  {
    files: [
      'packages/client/src/**/*.ts',
      'packages/react/src/**/*.{ts,tsx}',
      'packages/react-native/src/**/*.ts',
    ],
    ignores: ['packages/client/src/platform.ts', '**/*.test.{ts,tsx}'],
    rules: {
      'no-restricted-globals': [
        'error',
        ...['window', 'document', 'navigator', 'crypto', 'performance'].map((name) => ({
          name,
          message: 'Not on every platform: go through platform.ts.',
        })),
      ],
    },
  },

  // The React rules, for the code that uses React.
  {
    files: ['packages/react/**/*.{ts,tsx}', 'apps/**/*.{ts,tsx}'],
    ...reactHooks.configs.flat.recommended,
  },

  // Playwright fixtures: `use` is not a hook, and an empty pattern is how a fixture says "no deps".
  {
    files: ['apps/*/e2e/**/*.ts'],
    rules: { 'react-hooks/rules-of-hooks': 'off', 'no-empty-pattern': 'off' },
  },

  // Root config files (eslint.config.js, vitest.config.ts, …): no type info needed.
  {
    files: ['*.ts', '*.js', '*.mjs', '*.cjs'],
    extends: [eslint.configs.recommended, ...tseslint.configs.recommended],
  },

  prettier,
);
