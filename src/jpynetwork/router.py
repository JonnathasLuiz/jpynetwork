"""
Adaptador de transporte HTTP/WebSocket para FastAPI.
Isola o framework web do restante da infraestrutura SD-Sync.
"""
from __future__ import annotations

from typing import Any, Optional

from jpynetwork.engine import TickEngine

try:
    from fastapi import APIRouter, WebSocket, WebSocketDisconnect
except ImportError:
    APIRouter = Any  # type: ignore
    WebSocket = Any  # type: ignore
    WebSocketDisconnect = Exception  # type: ignore


def create_websocket_router(tick_engine: TickEngine) -> Any:
    """Cria o APIRouter FastAPI para o endpoint /ws/sync/{client_id}."""
    router = APIRouter()  # pyright: ignore[reportCallIssue]

    @router.websocket("/ws/sync/{client_id}")
    async def ws_sync_endpoint(websocket: WebSocket, client_id: str) -> None:  # pyright: ignore[reportInvalidTypeForm]
        await tick_engine.hub.connect(client_id, websocket)
        try:
            while True:
                raw_message = await websocket.receive_text()
                await tick_engine.handle_raw_message(client_id, raw_message)
        except WebSocketDisconnect:
            await tick_engine.hub.disconnect(client_id)

    return router


def configure_fastapi_sd_sync(
    app: Any,
    tick_engine: TickEngine,
    frontend_dir: Optional[str] = "frontend",
) -> None:
    """
    Configura CORS compatível com WebSockets e registra /ws/sync/{client_id}
    ANTES de montar arquivos estáticos.
    """
    from fastapi.middleware.cors import CORSMiddleware
    from fastapi.staticfiles import StaticFiles

    app.user_middleware = [
        m for m in getattr(app, "user_middleware", [])
        if getattr(m, "cls", None) is not CORSMiddleware
    ]
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["http://localhost:8000", "http://127.0.0.1:8000"],
        allow_origin_regex=".*",
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.middleware_stack = None

    app.include_router(create_websocket_router(tick_engine))
    if frontend_dir:
        app.mount("/", StaticFiles(directory=frontend_dir, html=True), name="public_html")