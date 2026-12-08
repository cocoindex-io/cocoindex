// Loads the site search panel: one script, served from another origin, which adds a
// search dialog to the page.
//
// This part holds no DOM, so it runs under `node --test`. The page gives it the
// browser's `import()` and is told how each load ended (`SearchPanel.astro`).

/** The panel the script adds to the page. `/` and Cmd+K open it by themselves. */
export interface Panel {
  /** Opens the panel. When it closes, focus goes back to `from`. */
  open(from?: HTMLElement): void;
  close(): void;
}

/** What the panel's script exports. */
export interface PanelModule {
  /** Adds the panel to the page, closed. */
  mount(): Panel;
}

/** How a load ended: the panel is on the page, or the script could not be had. */
export type LoadState = 'ready' | 'failed';

export interface LoaderOptions {
  /** The address of the panel's script. */
  script: string;
  /** The browser's `import()`. */
  load: (address: string) => Promise<PanelModule>;
  /** Told once when the panel is mounted, and after each load that gave none, with
   * what went wrong. */
  onState: (state: LoadState, cause?: unknown) => void;
  /** How long one load may take before it counts as failed. */
  waitMs?: number;
}

/** A script that hangs must not leave the search button dead without a word. */
export const WAIT_MS = 10_000;

/** A loader of the panel at `script`. `get()` gives the panel, loading the script when
 * there is none yet, and `null` when the script could not be had in time.
 *
 * - **One load at a time,** and none once the panel is mounted.
 * - **Asking again after a failure loads again,** from the address with a query added:
 *   a browser may remember that an address failed, and not ask for it again.
 * - **A script that arrives after its time is still mounted,** so the shortcuts work
 *   from then on.
 * - **A page gets one panel.** Two addresses are two modules, and each would add a
 *   panel of its own: only the first to arrive is mounted.
 */
export function panelLoader({ script, load, onState, waitMs = WAIT_MS }: LoaderOptions): {
  get(): Promise<Panel | null>;
} {
  let panel: Panel | null = null;
  let loading: Promise<Panel | null> | null = null;
  let attempts = 0;

  const addressOf = (attempt: number): string => {
    if (attempt === 1) return script;
    const url = new URL(script);
    url.searchParams.set('attempt', String(attempt));
    return url.href;
  };

  const attempt = (): Promise<Panel | null> =>
    new Promise((resolve) => {
      let over = false;
      /** Ends this load once: with the panel, or with none and a word to the page
       * about `cause`. */
      const end = (cause?: unknown): void => {
        if (over) return;
        over = true;
        clearTimeout(timer);
        if (panel === null) onState('failed', cause);
        resolve(panel);
      };
      const timer = setTimeout(
        () => end(new Error(`the search panel's script did not load in ${waitMs} ms`)),
        waitMs,
      );
      attempts += 1;
      load(addressOf(attempts)).then((module) => {
        if (panel === null) {
          try {
            panel = module.mount();
          } catch (error) {
            // Not the panel's script, or one that refuses this page.
            return end(error);
          }
          onState('ready');
        }
        return end();
      }, end);
    });

  return {
    get() {
      if (panel !== null) return Promise.resolve(panel);
      loading ??= attempt().finally(() => {
        loading = null;
      });
      return loading;
    },
  };
}
