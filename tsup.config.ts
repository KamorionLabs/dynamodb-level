import { defineConfig } from 'tsup'

export default defineConfig({
  entry: ['src/index.ts', 'src/v1.ts'],
  format: ['esm', 'cjs'],
  sourcemap: true,
  clean: true,
  target: 'node20'
})
