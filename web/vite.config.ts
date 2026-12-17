import { defineConfig, type Plugin } from 'vitest/config';
import { svelte } from '@sveltejs/vite-plugin-svelte';

// Strict CSP on the built bundle (the JWT lives in localStorage: spec 03 §2).
// connect-src is open to http(s) because the API origin is configured at
// runtime (config.json); restrict it at the reverse proxy if you know it.
// Not applied by the dev server, whose HMR needs inline scripts.
function csp(): Plugin {
  return {
    name: 'cafi-csp',
    apply: 'build',
    transformIndexHtml() {
      return [
        {
          tag: 'meta',
          attrs: {
            'http-equiv': 'Content-Security-Policy',
            content: "default-src 'self'; connect-src 'self' https: http:; img-src 'self' data: blob:",
          },
          injectTo: 'head-prepend',
        },
      ];
    },
  };
}

// The bundle is static files; relative asset paths let it be served from any
// directory (rsync it behind the reverse proxy, no runtime).
export default defineConfig({
  base: './',
  plugins: [svelte(), csp()],
  test: { include: ['src/**/*.test.ts'], environment: 'node' },
});
