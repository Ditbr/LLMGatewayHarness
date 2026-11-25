from __future__ import annotations

from hmac import compare_digest

from starlette.datastructures import Headers
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send


def is_chat_request(scope: Scope) -> bool:
    if scope["type"] != "http" or scope["method"] != "POST":
        return False
    path, root = scope["path"], scope.get("root_path", "")
    if root and path.startswith(root + "/"):
        path = path[len(root) :]
    return path == "/v1/chat/completions"


def request_credential(headers: Headers) -> str:
    if api_key := headers.get("x-api-key", "").strip():
        return api_key
    scheme, _, token = headers.get("authorization", "").partition(" ")
    return token.strip() if scheme.lower() == "bearer" else ""


class GatewayIngressMiddleware:
    """Check credentials and bound the request before FastAPI parses JSON."""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if not is_chat_request(scope):
            await self.app(scope, receive, send)
            return

        settings = scope["app"].state.settings
        limit = settings.max_request_body_bytes
        headers = Headers(scope=scope)
        too_large = JSONResponse({"detail": "Request body too large"}, status_code=413)
        if (length := headers.get("content-length")) is not None:
            try:
                declared_size = int(length)
            except ValueError:
                declared_size = -1
            if declared_size < 0:
                await JSONResponse({"detail": "Invalid Content-Length"}, status_code=400)(
                    scope, receive, send
                )
                return
            if declared_size > limit:
                await too_large(scope, receive, send)
                return

        if settings.gateway_api_keys:
            supplied = request_credential(headers).encode()
            matches = [compare_digest(supplied, key.encode()) for key in settings.gateway_api_keys]
            if not supplied or not any(matches):
                await JSONResponse(
                    {"detail": "Invalid or missing API key"},
                    status_code=401,
                    headers={"WWW-Authenticate": "Bearer"},
                )(scope, receive, send)
                return

        first = await receive()
        if first["type"] == "http.disconnect":
            return
        body = first.pop("body", b"")
        if len(body) > limit:
            await too_large(scope, receive, send)
            return

        if first.get("more_body"):
            buffered = bytearray(body)
            while True:
                message = await receive()
                if message["type"] == "http.disconnect":
                    return
                chunk = message.pop("body", b"")
                if len(chunk) > limit - len(buffered):
                    await too_large(scope, receive, send)
                    return
                buffered.extend(chunk)
                if not message.get("more_body"):
                    break
            body = bytes(buffered)
            del buffered, chunk

        replay: Message | None = {"type": "http.request", "body": body, "more_body": False}
        del body

        async def receive_body() -> Message:
            nonlocal replay
            if replay is None:
                return await receive()
            message, replay = replay, None
            return message

        await self.app(scope, receive_body, send)
