// Run with `node --test` (Node 22.18 or newer reads TypeScript itself).
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { panelLoader } from './search-panel.ts';
import type { LoadState, Panel, PanelModule } from './search-panel.ts';

const SCRIPT = 'https://search.example/panel.js';
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** A stand-in for the browser's `import()`: every call is recorded, and the test decides
 * when and how each one ends. */
function imports() {
  const calls: Array<{
    address: string;
    arrive: (module?: PanelModule) => void;
    fail: () => void;
  }> = [];
  let mounts = 0;
  const panel: Panel = { open() {}, close() {} };
  const module: PanelModule = {
    mount() {
      mounts += 1;
      return panel;
    },
  };
  const load = (address: string) =>
    new Promise<PanelModule>((resolve, reject) => {
      calls.push({
        address,
        arrive: (other = module) => resolve(other),
        fail: () => reject(new TypeError('Failed to fetch dynamically imported module')),
      });
    });
  return { calls, load, panel, mounts: () => mounts };
}

function loader(waitMs = 1000) {
  const browser = imports();
  const states: LoadState[] = [];
  const loading = panelLoader({
    script: SCRIPT,
    load: browser.load,
    waitMs,
    onState: (state) => states.push(state),
  });
  return { ...browser, states, loading };
}

test('the script is loaded once and its panel mounted once', async () => {
  const { calls, loading, panel, mounts, states } = loader();

  const first = loading.get();
  const second = loading.get();
  assert.equal(calls.length, 1);
  assert.equal(calls[0].address, SCRIPT);
  calls[0].arrive();

  assert.equal(await first, panel);
  assert.equal(await second, panel);
  assert.equal(await loading.get(), panel);
  assert.equal(calls.length, 1);
  assert.equal(mounts(), 1);
  assert.deepEqual(states, ['ready']);
});

test('a script that cannot be loaded gives no panel, and says so', async () => {
  const { calls, loading, mounts, states } = loader();

  const got = loading.get();
  calls[0].fail();

  assert.equal(await got, null);
  assert.equal(mounts(), 0);
  assert.deepEqual(states, ['failed']);
});

test('asking again after a failure loads again, from an address the browser has not tried', async () => {
  const { calls, loading, panel, states } = loader();

  const first = loading.get();
  calls[0].fail();
  await first;
  const second = loading.get();
  calls[1].fail();
  await second;
  const third = loading.get();
  calls[2].arrive();

  assert.equal(await third, panel);
  // A browser may remember that an address failed, and not ask for it again.
  const addresses = calls.map((call) => call.address);
  assert.equal(new Set(addresses).size, 3);
  for (const address of addresses) {
    const url = new URL(address);
    assert.equal(url.origin + url.pathname, SCRIPT);
  }
  assert.deepEqual(states, ['failed', 'failed', 'ready']);
});

test('a query the address already has is kept when asking again', async () => {
  const browser = imports();
  const loading = panelLoader({
    script: `${SCRIPT}?build=7`,
    load: browser.load,
    onState: () => {},
  });

  const first = loading.get();
  browser.calls[0].fail();
  await first;
  void loading.get();

  const again = new URL(browser.calls[1].address);
  assert.equal(again.searchParams.get('build'), '7');
  assert.notEqual(browser.calls[1].address, browser.calls[0].address);
});

test('a script with no answer in time counts as failed', async () => {
  const { calls, loading, states } = loader(20);

  const got = loading.get();

  assert.equal(await got, null);
  assert.equal(calls.length, 1);
  assert.deepEqual(states, ['failed']);
});

test('a script that arrives after its time is still mounted', async () => {
  const { calls, loading, panel, mounts, states } = loader(20);

  assert.equal(await loading.get(), null);
  calls[0].arrive();
  await sleep(0);

  assert.deepEqual(states, ['failed', 'ready']);
  assert.equal(await loading.get(), panel);
  assert.equal(calls.length, 1);
  assert.equal(mounts(), 1);
});

test('a page never mounts two panels', async () => {
  const { calls, loading, panel, mounts, states } = loader(20);

  // The first load is slow, a second one is asked for and arrives, then the first does.
  assert.equal(await loading.get(), null);
  const second = loading.get();
  calls[1].arrive();
  assert.equal(await second, panel);
  calls[0].arrive();
  await sleep(0);

  // Two copies of the script are two modules, and each would add a panel of its own.
  assert.equal(mounts(), 1);
  assert.deepEqual(states, ['failed', 'ready']);
});

test('a late failure does not undo a panel that is mounted', async () => {
  const { calls, loading, panel, states } = loader(20);

  assert.equal(await loading.get(), null);
  const second = loading.get();
  calls[1].arrive();
  await second;
  calls[0].fail();
  await sleep(0);

  assert.equal(await loading.get(), panel);
  assert.deepEqual(states, ['failed', 'ready']);
});

test('the page is told what went wrong', async () => {
  const browser = imports();
  const causes: unknown[] = [];
  const loading = panelLoader({
    script: SCRIPT,
    load: browser.load,
    waitMs: 20,
    onState: (state, cause) => {
      if (state === 'failed') causes.push(cause);
    },
  });

  // The import fails, the script is not the panel, and the script does not arrive.
  const refused = loading.get();
  browser.calls[0].fail();
  await refused;
  const notThePanel = loading.get();
  browser.calls[1].arrive({
    mount() {
      throw new RangeError('not this page');
    },
  });
  await notThePanel;
  await loading.get();

  assert.equal(causes.length, 3);
  assert.ok(causes[0] instanceof TypeError);
  assert.ok(causes[1] instanceof RangeError);
  assert.match(String(causes[2]), /did not load in 20 ms/);
});

test('a script that is not the panel counts as failed', async () => {
  const { calls, loading, states } = loader();

  const noMount = loading.get();
  calls[0].arrive({} as PanelModule);
  assert.equal(await noMount, null);

  const throwing = loading.get();
  calls[1].arrive({
    mount() {
      throw new TypeError('not a whole address');
    },
  });
  assert.equal(await throwing, null);

  assert.deepEqual(states, ['failed', 'failed']);
});
