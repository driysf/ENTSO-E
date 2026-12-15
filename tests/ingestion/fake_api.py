"""A fake API that plays back responses and records what it was asked."""

import httpx
from eurogrid_ingestion.http import HttpFetcher


class FakeApi:
    def __init__(self, *responses: httpx.Response | Exception) -> None:
        self.responses = list(responses)
        self.requests: list[httpx.Request] = []
        self.sleeps: list[float] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response

    def fetcher(
        self, *, requests_per_minute: int = 60, retry_too_many_requests: bool = True
    ) -> HttpFetcher:
        return HttpFetcher(
            transport=httpx.MockTransport(self),
            sleep=self.sleeps.append,
            requests_per_minute=requests_per_minute,
            retry_too_many_requests=retry_too_many_requests,
        )
