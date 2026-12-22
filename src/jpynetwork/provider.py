"""
Service Provider da Camada de Infraestrutura de Rede (src/infra/network/provider.py).

Registra apenas componentes puros de infraestrutura (NetworkConfig, SDSyncHub,
IntentDispatcherRegistry, TickEngine) e conecta portas opcionais (ChunkProvider,
TransactionBatchManager, EventDispatcher) que tenham sido registradas por
módulos de domínio/aplicação no AppContainer.
"""
from __future__ import annotations

from typing import Any

from jpybase import (
    AppContainer,
    Entity,
    EventDispatcher,
    EventListener,
    ServiceNotFoundError,
    ServiceProvider,
    TransactionBatchManager,
    TransactionError,
    ValueObject,
)

from jpynetwork.config import NetworkConfig
from jpynetwork.engine import IntentDispatcherRegistry, TickEngine
from jpynetwork.hub import SDSyncHub
from jpynetwork.protocol import (
    ClientIntent,
    ClientMessageType,
    ClientViewport,
    IntentAction,
    ServerMessageType,
    StateDelta,
)
from jpynetwork.router import (
    configure_fastapi_sd_sync,
    create_websocket_router,
)


def _resolve_optional(container: AppContainer, *keys: str) -> Any:
    for key in keys:
        if container.is_registered(key):
            return container.resolve(key)
    return None


class NetworkServiceProvider(ServiceProvider):
    """
    Registra exclusivamente os serviços de infraestrutura de rede no AppContainer,
    sem instanciar entidades ou mundos de domínio.
    """

    def __init__(self, env_path: str = ".env") -> None:
        self.env_path = env_path

    def register(self, container: AppContainer) -> None:
        config = NetworkConfig.from_env(self.env_path)
        hub = SDSyncHub()

        tx_manager = _resolve_optional(
            container, "TransactionBatchManager", "transaction_batch_manager"
        )
        intent_registry = _resolve_optional(
            container, "IntentDispatcher", "IntentDispatcherRegistry"
        )
        if intent_registry is None:
            intent_registry = IntentDispatcherRegistry(tx_manager=tx_manager)

        chunk_provider = _resolve_optional(container, "ChunkProvider", "MapChunkExtractor")
        world_context = _resolve_optional(container, "WorldContext") or {"pending_deltas": []}

        engine = TickEngine(
            hub=hub,
            intent_dispatcher=intent_registry,
            chunk_provider=chunk_provider,
            config=config,
            world_context=world_context,
        )

        container.register_singleton("NetworkConfig", config)
        container.register_singleton("SDSyncHub", hub)
        container.register_singleton("IntentDispatcherRegistry", intent_registry)
        container.register_singleton("TickEngine", engine)
        container.register_singleton("WebSocketRouter", create_websocket_router(engine))

    def boot(self, container: AppContainer) -> None:
        """Acopla portas de domínio registradas posteriormente por outros providers."""
        engine: TickEngine = container.resolve("TickEngine")

        if engine.chunk_provider is None:
            engine.chunk_provider = _resolve_optional(container, "ChunkProvider", "MapChunkExtractor")

        dispatcher = _resolve_optional(container, "EventDispatcher", "event_dispatcher")
        if dispatcher is not None and hasattr(dispatcher, "subscribe"):
            for topic in ("UNIT_ATTACKED", "BUILDING_CONSTRUCTED", "PROPOSAL_EXECUTED"):
                dispatcher.subscribe(
                    topic,
                    lambda payload, t=topic: engine.push_delta(
                        StateDelta(
                            category=t,
                            entity_id=str(payload.get("entity_id", payload.get("id", "domain"))),
                            changes=dict(payload),
                            global_broadcast=True,
                        )
                    ),
                )

