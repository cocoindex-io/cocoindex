// Run with `node --test` (Node 22.18 or newer reads TypeScript itself).
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { PANEL_URL_VAR, searchMode } from './search-mode.ts';

const PANEL = 'https://search.example/panel.js';
const DOCSEARCH = {
  COCOINDEX_DOCS_ALGOLIA_APP_ID: 'APPID',
  COCOINDEX_DOCS_ALGOLIA_API_KEY: 'search-only-key',
};

test('the panel script address chooses the site search panel', () => {
  assert.deepEqual(searchMode({ [PANEL_URL_VAR]: PANEL }), { kind: 'panel', script: PANEL });
});

test('the panel wins over DocSearch when both are set', () => {
  assert.deepEqual(searchMode({ ...DOCSEARCH, [PANEL_URL_VAR]: PANEL }), {
    kind: 'panel',
    script: PANEL,
  });
});

test('without the address, the two Algolia settings choose DocSearch', () => {
  assert.deepEqual(searchMode(DOCSEARCH), {
    kind: 'docsearch',
    appId: 'APPID',
    apiKey: 'search-only-key',
  });
});

test('a blank address is no address', () => {
  // An unset repository variable reaches the build as an empty string.
  for (const blank of ['', '   ']) {
    assert.equal(searchMode({ ...DOCSEARCH, [PANEL_URL_VAR]: blank }).kind, 'docsearch');
  }
});

test('with neither search the docs have none', () => {
  assert.deepEqual(searchMode({}), { kind: 'none' });
  assert.deepEqual(searchMode({ COCOINDEX_DOCS_ALGOLIA_APP_ID: 'APPID' }), { kind: 'none' });
  assert.deepEqual(searchMode({ COCOINDEX_DOCS_ALGOLIA_API_KEY: 'key' }), { kind: 'none' });
  assert.deepEqual(
    searchMode({ COCOINDEX_DOCS_ALGOLIA_APP_ID: '', COCOINDEX_DOCS_ALGOLIA_API_KEY: '' }),
    { kind: 'none' },
  );
});

test('the space around the address does not count', () => {
  assert.deepEqual(searchMode({ [PANEL_URL_VAR]: `  ${PANEL}\n` }), {
    kind: 'panel',
    script: PANEL,
  });
});

test('a script on this machine is an address too', () => {
  const local = 'http://localhost:3000/panel.js';
  assert.deepEqual(searchMode({ [PANEL_URL_VAR]: local }), { kind: 'panel', script: local });
});

test('a value that is not an http(s) address fails, naming the variable', () => {
  for (const value of [
    'search.example/panel.js',
    '/panel.js',
    'ftp://search.example/panel.js',
    'javascript:alert(1)',
    'https://',
    'yes',
  ]) {
    assert.throws(
      () => searchMode({ ...DOCSEARCH, [PANEL_URL_VAR]: value }),
      (error: unknown) =>
        error instanceof Error &&
        error.message.includes(PANEL_URL_VAR) &&
        error.message.includes(value),
      `${value} should be refused`,
    );
  }
});
