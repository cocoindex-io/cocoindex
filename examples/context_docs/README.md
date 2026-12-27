# Keep public documentation in sync as Markdown

This standalone example copies two public CocoIndex documentation pages into
`pages/` using [Context.dev](https://docs.context.dev/api-reference/web-scraping/scrape).
It fetches each page on every run, even when its content has not changed.
CocoIndex memoizes the file-writing step and removes outputs whose entries
disappear from `PAGES`. No LLM or database server is required.

## Run

Use Python 3.11 or later. From this directory, install the dependencies and
copy the configuration template into a new local file.

```sh
uv venv
source .venv/bin/activate
uv pip install -e .
cp .env.example .env
```

Set `CONTEXT_API_KEY` in the private `.env` file using your own
[API key](https://www.context.dev/dashboard/api-keys). Never commit the file.
Each update sends the two listed URLs to Context.dev and may use credits.
Keep the mapping limited to trusted public URLs without credentials or private
query parameters. Use simple filename stems as keys. Keep the output folder
dedicated to this example.

```sh
python -m unittest -v test_context_docs
cocoindex update main
```

The tests use a mock transport. The update makes real requests. Inspect
`pages/guide.md` and `pages/cli.md` as untrusted plain text. Each starts
with its source URL. Repeat the update, then remove the `cli` entry from
`PAGES` and run again. Only `guide.md` should remain.

Missing credentials, HTTP errors and malformed responses stop the refresh.
The app reads the full set before declaring any files. Removing the key does
not erase previous output or the local CocoIndex state. To retire the example,
stop running it and remove the dedicated output directory and database after
backing up anything you need.
