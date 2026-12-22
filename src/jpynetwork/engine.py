"""
Motor de simulação de rede em frequência fixa (TickEngine).
Totalmente desacoplado de regras de negócio: delega fatiamento de chunks,
execução de intenções e passos de simulação para portas/hooks injetados.
"""
from __future__ import annotations

import asyncio
import inspect
import json
import time
from typing import Any, Callable, Dict, List, Optional

from jpynetwork.config import NetworkConfig
from jpynetwork.hub import SDSyncHub
from jpynetwork.ports import (
    ChunkProvider,
    IntentDispatcherPort,
    TickHook,
)
from jpynetwork.protocol import (
    ChunkValidationError,
    ClientIntent,
    ClientMessageType,
    ClientViewport,
    IntentAction,
    ServerMessageType,
    StateDelta,
)


class IntentDispatcherRegistry:
    """
    Registro de handlers de intenção desacoplado do domínio.
    Os módulos de domínio/aplicação registram suas próprias ações aqui.
    """

    def __init__(self, tx_manager: Optional[Any] = None) -> None:
        self.tx_manager = tx_manager
        self._handlers: Dict[IntentAction, Callable[[ClientIntent, Dict[str, Any]], Dict[str, Any]]] = {}

    def register(
        self,
        action: IntentAction,
        handler: Callable[[ClientIntent, Dict[str, Any]], Dict[str, Any]],
    ) -> None:
        self._handlers[action] = handler

    def dispatch_intent(self, intent: ClientIntent, context: Dict[str, Any]) -> Dict[str, Any]:
        handler = self._handlers.get(intent.action)
        if handler is None:
            raise ValueError(f"Nenhum handler registrado para a ação: {intent.action.value}")

        if self.tx_manager is not None:
            with self.tx_manager:
                return handler(intent, context)
        return handler(intent, context)


class TickEngine:
    """
    Loop autoritativo em frequência fixa (asyncio):
    1. Consome a fila de intenções discretas e delega ao IntentDispatcherPort.
    2. Executa os hooks registrados pelos módulos de domínio/aplicação.
    3. Transmite os deltas acumulados via SDSyncHub.
    """

    def __init__(
        self,
        hub: SDSyncHub,
        intent_dispatcher: IntentDispatcherPort,
        chunk_provider: Optional[ChunkProvider] = None,
        config: Optional[NetworkConfig] = None,
        world_context: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.hub = hub
        self.intent_dispatcher = intent_dispatcher
        self.chunk_provider = chunk_provider
        self.config = config or NetworkConfig.from_env()
        self.world_context: Dict[str, Any] = world_context if world_context is not None else {}
        self.world_context.setdefault("pending_deltas", [])

        self._intent_queue: asyncio.Queue[ClientIntent] = asyncio.Queue()
        self._tick_hooks: List[TickHook] = []
        self._running: bool = False
        self._task: Optional[asyncio.Task[None]] = None
        self.current_tick: int = 0
        self.last_tick_duration_ms: float = 0.0

    @property
    def tick_interval_sec(self) -> float:
        return self.config.tick_interval_sec

    def register_tick_hook(self, hook: TickHook) -> None:
        """Permite que módulos externos acoplam sua lógica por tick sem alterar a infra."""
        self._tick_hooks.append(hook)

    def push_delta(self, delta: StateDelta) -> None:
        """Enfileira um delta gerado por eventos de domínio para o próximo broadcast."""
        self.world_context["pending_deltas"].append(delta)

    async def handle_raw_message(self, client_id: str, raw_payload: str) -> None:
        """Decodifica o envelope JSON do protocolo SD-Sync."""
        try:
            data = json.loads(raw_payload)
        except json.JSONDecodeError:
            await self.hub.send_to_client(
                client_id,
                {
                    "type": ServerMessageType.REJECT.value,
                    "intent_id": None,
                    "tick": self.current_tick,
                    "reason": "INVALID_JSON",
                },
            )
            return

        msg_type_raw = data.get("type", "")
        try:
            msg_type = ClientMessageType(msg_type_raw)
        except ValueError:
            await self.hub.send_to_client(
                client_id,
                {
                    "type": ServerMessageType.REJECT.value,
                    "intent_id": data.get("intent_id"),
                    "tick": self.current_tick,
                    "reason": f"UNKNOWN_MESSAGE_TYPE:{msg_type_raw}",
                },
            )
            return

        if msg_type == ClientMessageType.PING:
            await self.hub.send_to_client(
                client_id,
                {
                    "type": ServerMessageType.PONG.value,
                    "tick": self.current_tick,
                    "client_time": data.get("client_time"),
                    "server_time": time.time(),
                },
            )
            return

        if msg_type == ClientMessageType.REQUEST_CHUNK:
            await self._handle_chunk_request(client_id, data)
            return

        if msg_type == ClientMessageType.INTENT:
            await self._enqueue_intent(client_id, data)

    async def _handle_chunk_request(self, client_id: str, data: Dict[str, Any]) -> None:
        try:
            x_start = int(data.get("x_start", 0))
            y_start = int(data.get("y_start", 0))
            width = int(data.get("width", self.config.max_chunk_width))
            height = int(data.get("height", self.config.max_chunk_height))

            if width <= 0 or height <= 0:
                raise ChunkValidationError("Largura e altura do chunk devem ser maiores que zero.")
            if width > self.config.max_chunk_width or height > self.config.max_chunk_height:
                raise ChunkValidationError(
                    f"Dimensões ({width}x{height}) excedem o teto do servidor "
                    f"({self.config.max_chunk_width}x{self.config.max_chunk_height})."
                )
            if x_start < 0 or y_start < 0:
                raise ChunkValidationError("Coordenadas iniciais do chunk não podem ser negativas.")

            viewport = ClientViewport(x_start=x_start, y_start=y_start, width=width, height=height)
            chunk_payload = (
                self.chunk_provider.get_chunk(viewport, self.world_context)
                if self.chunk_provider is not None
                else {"chunk_info": {"x_start": x_start, "y_start": y_start, "width": width, "height": height}}
            )

            await self.hub.update_viewport(client_id, viewport)
            await self.hub.send_to_client(
                client_id,
                {
                    "type": ServerMessageType.CHUNK_DATA.value,
                    "tick": self.current_tick,
                    "tick_rate_hz": self.config.tick_rate_hz,
                    "limits": {
                        "max_width": self.config.max_chunk_width,
                        "max_height": self.config.max_chunk_height,
                    },
                    "payload": chunk_payload,
                },
            )
        except (ChunkValidationError, ValueError, TypeError) as exc:
            await self.hub.send_to_client(
                client_id,
                {
                    "type": ServerMessageType.REJECT.value,
                    "intent_id": data.get("request_id"),
                    "tick": self.current_tick,
                    "reason": str(exc),
                },
            )

    async def _enqueue_intent(self, client_id: str, data: Dict[str, Any]) -> None:
        intent_id = str(data.get("intent_id", ""))
        action_raw = str(data.get("action", ""))
        try:
            action = IntentAction(action_raw)
        except ValueError:
            await self.hub.send_to_client(
                client_id,
                {
                    "type": ServerMessageType.REJECT.value,
                    "intent_id": intent_id,
                    "tick": self.current_tick,
                    "reason": f"INVALID_INTENT_ACTION:{action_raw}",
                },
            )
            return

        intent = ClientIntent(
            intent_id=intent_id,
            client_id=client_id,
            actor_id=str(data.get("actor_id", client_id)),
            action=action,
            payload=dict(data.get("payload") or {}),
        )
        await self._intent_queue.put(intent)

    async def step_once(self) -> List[StateDelta]:
        """Executa um único ciclo de sincronização e simulação."""
        t0 = time.perf_counter()
        self.current_tick += 1

        processed = 0
        while not self._intent_queue.empty() and processed < self.config.max_intents_per_tick:
            intent = self._intent_queue.get_nowait()
            processed += 1
            try:
                result = self.intent_dispatcher.dispatch_intent(intent, self.world_context)
                await self.hub.send_to_client(
                    intent.client_id,
                    {
                        "type": ServerMessageType.ACK.value,
                        "intent_id": intent.intent_id,
                        "action": intent.action.value,
                        "tick": self.current_tick,
                        "result": result,
                    },
                )
            except Exception as exc:
                await self.hub.send_to_client(
                    intent.client_id,
                    {
                        "type": ServerMessageType.REJECT.value,
                        "intent_id": intent.intent_id,
                        "action": intent.action.value,
                        "tick": self.current_tick,
                        "reason": str(exc),
                    },
                )

        deltas: List[StateDelta] = self.world_context["pending_deltas"]
        dt = self.tick_interval_sec
        for hook in self._tick_hooks:
            res = hook(self.current_tick, dt, deltas)
            if inspect.isawaitable(res):
                await res

        emitted_deltas = list(deltas)
        deltas.clear()
        await self.hub.broadcast_deltas(self.current_tick, emitted_deltas)

        self.last_tick_duration_ms = (time.perf_counter() - t0) * 1000.0
        return emitted_deltas

    async def _run_loop(self) -> None:
        while self._running:
            loop_start = time.perf_counter()
            await self.step_once()
            elapsed = time.perf_counter() - loop_start
            sleep_time = max(0.0, self.config.tick_interval_sec - elapsed)
            await asyncio.sleep(sleep_time)

    def start(self) -> asyncio.Task[None]:
        if self._running and self._task is not None:
            return self._task
        self._running = True
        self._task = asyncio.create_task(self._run_loop())
        return self._task

    async def stop(self) -> None:
        self._running = False
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None