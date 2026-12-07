import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    // The Glue catalog defaults to the real AWS port. Tests are hermetic: they
    // inject a fake catalog (see test/catalog.test.ts) or rely on this flag.
    setupFiles: ['./test/setup.ts'],
  },
});
