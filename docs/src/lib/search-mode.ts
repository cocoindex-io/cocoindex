// Which search a build of the docs has. The build's environment decides, so a release
// changes search by a repository variable and not by a change to the code.
//
// | Set | The search button opens |
// |---|---|
// | `COCOINDEX_DOCS_SEARCH_PANEL_URL` | the site search panel, loaded from that address |
// | the two `COCOINDEX_DOCS_ALGOLIA_*` settings, and no panel address | DocSearch |
// | neither | nothing: the button is disabled and says search is unavailable |

/** The setting that holds the whole address of the site search panel's script. */
export const PANEL_URL_VAR = 'COCOINDEX_DOCS_SEARCH_PANEL_URL';

export type SearchMode =
  | { kind: 'panel'; script: string }
  | { kind: 'docsearch'; appId: string; apiKey: string }
  | { kind: 'none' };

/** The search for a build with the environment `env`.
 *
 * Throws for a panel address that is not an `http(s)` address: a mistyped setting fails
 * the build, where it would otherwise ship a search button that opens nothing. */
export function searchMode(env: Readonly<Record<string, string | undefined>>): SearchMode {
  // An unset repository variable reaches the build as an empty string.
  const script = (env[PANEL_URL_VAR] ?? '').trim();
  if (script !== '') {
    if (!isHttpAddress(script)) {
      throw new Error(
        `${PANEL_URL_VAR} must be the http(s) address of the search panel's script: ` +
          `"${script}" is not one`,
      );
    }
    return { kind: 'panel', script };
  }
  const appId = env.COCOINDEX_DOCS_ALGOLIA_APP_ID ?? '';
  const apiKey = env.COCOINDEX_DOCS_ALGOLIA_API_KEY ?? '';
  return appId !== '' && apiKey !== '' ? { kind: 'docsearch', appId, apiKey } : { kind: 'none' };
}

function isHttpAddress(value: string): boolean {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    return false;
  }
  return (url.protocol === 'http:' || url.protocol === 'https:') && url.hostname !== '';
}
