"""
Gerenciador puro de conexões WebSocket e roteamento espacial por AOI (SDSyncHub).
Não conhece regras de jogo, mapas, transações ou entidades de domínio.
"""
from __future__ import annotations

import asyncio
import inspect
import json
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from jpynetwork.protocol import (
    ClientViewport,
    ServerMessageType,
    StateDelta,
)


@dataclass
class ConnectedClient:
    """Sessão ativa e sua janela espacial de interesse (viewport)."""
    client_id: str
    websocket: Any
    viewport: Optional[ClientViewport] = None
    last_seen: float = field(default_factory=time.time)


class SDSyncHub:
    """Gerencia ciclo de vida das conexões WebSocket e entrega filtrada de deltas."""

    def __init__(self) -> None:
        self._clients: Dict[str, ConnectedClient] = {}
        self._lock = asyncio.Lock()

    @property
    def client_count(self) -> int:
        return len(self._clients)

    async def connect(self, client_id: str, websocket: Any) -> ConnectedClient:
        if hasattr(websocket, "accept") and callable(websocket.accept):
            res = websocket.accept()
            if inspect.isawaitable(res):
                await res
        client = ConnectedClient(client_id=client_id, websocket=websocket)
        async with self._lock:
            self._clients[client_id] = client
        return client

    async def disconnect(self, client_id: str) -> None:
        async with self._lock:
            self._clients.pop(client_id, None)

    async def update_viewport(self, client_id: str, viewport: ClientViewport) -> None:
        async with self._lock:
            client = self._clients.get(client_id)
            if client is not None:
                client.viewport = viewport
                client.last_seen = time.time()

    async def send_to_client(self, client_id: str, message: Dict[str, Any]) -> bool:
        async with self._lock:
            client = self._clients.get(client_id)
        if client is None:
            return False

        raw = json.dumps(message, ensure_ascii=False)
        try:
            send_fn = getattr(client.websocket, "send_text", None) or getattr(
                client.websocket, "send"
            )
            res = send_fn(raw)
            if inspect.isawaitable(res):
                await res
            return True
        except Exception:
            await self.disconnect(client_id)
            return False

    async def broadcast_deltas(self, tick: int, deltas: List[StateDelta]) -> None:
        if not deltas:
            return

        async with self._lock:
            clients_snapshot = list(self._clients.values())

        for client in clients_snapshot:
            relevant: List[Dict[str, Any]] = []
            for delta in deltas:
                if delta.global_broadcast or delta.x is None or delta.y is None:
                    relevant.append(delta.to_dict())
                elif client.viewport is not None and client.viewport.contains(delta.x, delta.y):
                    relevant.append(delta.to_dict())

            if relevant:
                await self.send_to_client(
                    client.client_id,
                    {
                        "type": ServerMessageType.DELTA.value,
                        "tick": tick,
                        "deltas": relevant,
                    },
                )