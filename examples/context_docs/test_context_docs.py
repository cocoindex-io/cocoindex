import asyncio
import json
import os
import unittest
from unittest.mock import patch

import httpx

from main import MAX_BYTES, PAGES, read_page


class ReadPageTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.url = PAGES["guide"]
        self.requests: list[httpx.Request] = []
        self.key = "local-test-value"
        self.enterContext(patch.dict(os.environ, CONTEXT_API_KEY=self.key))

    async def request(self, result: httpx.Response | BaseException) -> str:
        def handle(request: httpx.Request) -> httpx.Response:
            self.requests.append(request)
            if isinstance(result, BaseException):
                raise result
            return result

        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
            return await read_page(client, self.url)

    async def test_markdown(self) -> None:
        for body in (
            {"markdown": {"data": "Résumé"}},
            {"data": {"markdown": "Résumé"}},
        ):
            self.assertEqual(
                await self.request(httpx.Response(200, json=body)), "Résumé"
            )
        request = self.requests[-1]
        self.assertEqual(request.method, "POST")
        self.assertEqual(str(request.url), "https://api.context.dev/v1/web/scrape")
        self.assertEqual(request.headers["authorization"], f"Bearer {self.key}")
        self.assertEqual(
            json.loads(request.content),
            {"url": self.url, "formats": {"markdown": True}},
        )

    async def test_missing_key(self) -> None:
        for key in ("", "  ", "invalid\nkey", "é"):
            os.environ["CONTEXT_API_KEY"] = key
            with self.assertRaises(ValueError):
                await self.request(httpx.Response(200))
        self.assertFalse(self.requests)

    async def test_no_redirect_retry_or_error_body(self) -> None:
        for status in (302, 401, 402, 403, 429, 500):
            with self.assertRaises(RuntimeError) as error:
                await self.request(
                    httpx.Response(
                        status,
                        text=self.key,
                        headers={"Location": "https://example.org"},
                    )
                )
            self.assertNotIn(self.key, str(error.exception))
        self.assertEqual(len(self.requests), 6)

    async def test_invalid_content(self) -> None:
        for value in ("", "  ", self.key, None, {"success": False, "data": "partial"}):
            with self.assertRaises(ValueError):
                await self.request(httpx.Response(200, json={"markdown": value}))
        for raw in (b"{", b"x" * (MAX_BYTES + 1)):
            with self.assertRaises(ValueError):
                await self.request(httpx.Response(200, content=raw))

    async def test_transport(self) -> None:
        for error in (httpx.ReadTimeout, httpx.ConnectTimeout):
            with self.assertRaises(TimeoutError):
                await self.request(error("timeout"))
        with self.assertRaises(RuntimeError):
            await self.request(httpx.ConnectError("offline"))
        with self.assertRaises(asyncio.CancelledError):
            await self.request(asyncio.CancelledError())
