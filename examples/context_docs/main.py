import asyncio
import json
import os
from pathlib import Path

import cocoindex as coco
import httpx
from cocoindex.connectors import localfs

PAGES = {
    "guide": "https://cocoindex.io/docs/contributing/guide/",
    "cli": "https://cocoindex.io/docs/cli/",
}
MAX_BYTES = 2_000_000


async def read_page(client: httpx.AsyncClient, url: str) -> str:
    key = os.environ.get("CONTEXT_API_KEY", "").strip()
    if not key.isascii() or not key.isprintable() or not key or " " in key:
        raise ValueError("Set CONTEXT_API_KEY to a valid API key")
    try:
        async with (
            asyncio.timeout(30),
            client.stream(
                "POST",
                "https://api.context.dev/v1/web/scrape",
                headers={
                    "Authorization": f"Bearer {key}",
                    "Accept-Encoding": "identity",
                },
                json={"url": url, "formats": {"markdown": True}},
                follow_redirects=False,
            ) as response,
        ):
            if response.status_code != 200:
                raise RuntimeError(f"Context.dev returned HTTP {response.status_code}")
            if response.headers.get("Content-Encoding", "identity") != "identity":
                raise ValueError("Unexpected content encoding")
            raw = bytearray()
            async for chunk in response.aiter_bytes():
                if len(raw) + len(chunk) > MAX_BYTES:
                    raise ValueError("Page exceeds size limit")
                raw.extend(chunk)
    except (httpx.TimeoutException, TimeoutError):
        raise TimeoutError("Context.dev request timed out") from None
    except httpx.HTTPError:
        raise RuntimeError("Context.dev request failed") from None

    try:
        payload = json.loads(raw)
    except (ValueError, RecursionError):
        raise ValueError("Invalid Context.dev response") from None
    if not isinstance(payload, dict) or payload.get("success", True) is not True:
        raise ValueError("Unsuccessful Context.dev response")
    data = payload.get("data", payload)
    markdown = data.get("markdown") if isinstance(data, dict) else None
    if isinstance(markdown, dict):
        markdown = (
            markdown.get("data") if markdown.get("success", True) is True else None
        )
    if not isinstance(markdown, str) or not markdown.strip() or key in markdown:
        raise ValueError("Missing or unsafe Markdown")
    return markdown


@coco.fn(memo=True)
async def write_page(name: str, url: str, markdown: str) -> None:
    localfs.declare_file(
        Path("pages") / f"{name}.md",
        f"Source: {url}\n\n{markdown}",
        create_parent_dirs=True,
    )


@coco.fn
async def app_main() -> None:
    async with httpx.AsyncClient(timeout=15, trust_env=False) as client:
        pages = {name: await read_page(client, url) for name, url in PAGES.items()}
    for name, markdown in pages.items():
        await coco.mount(
            coco.component_subpath(name), write_page, name, PAGES[name], markdown
        )


app = coco.App(coco.AppConfig(name="ContextDocs"), app_main)
