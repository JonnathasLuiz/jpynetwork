"""
Portas e hooks da infraestrutura de rede SD-Sync (`src/infra/network/ports.py`).

Define os contratos desacoplados que conectam o `TickEngine` e o `SDSyncHub`
ao domínio e à simulação sem que a camada de rede dependa de regras de negócio:
* `ChunkProvider`: fornece fatias esparsas do mapa para um `ClientViewport` (AOI).
* `IntentDispatcherPort`: valida e executa intenções discretas (`ClientIntent`).
* `TickHook`: executa passos da simulação a cada tick e acumula `StateDelta`s.
"""
from __future__ import annotations

import inspect
from abc import ABC, abstractmethod
from typing import Any, Callable, Dict, List, Optional, Protocol, runtime_checkable

from jpynetwork.protocol import ClientIntent, ClientViewport, IntentAction, StateDelta


@runtime_checkable
class ChunkProvider(Protocol):
    """
    Porta para extração de fatias espaciais (chunks) dentro de uma janela `ClientViewport`.

    Implementações devem retornar um dicionário serializável em JSON contendo apenas
    os dados relevantes da região solicitada (ex.: tiles não-planos, entidades visíveis,
    propriedades e construções dentro do viewport).
    """

    def get_chunk(
        self,
        viewport: ClientViewport,
        context: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Extrai o payload esparso correspondente a `viewport` dado `context`."""
        ...


@runtime_checkable
class IntentDispatcherPort(Protocol):
    """
    Porta para despacho autoritativo de intenções discretas (`ClientIntent`).

    Implementações devem validar permissões, regras do regime, colisão/terreno ou
    transações e retornar um dicionário de resultado; devem lançar exceções de
    domínio/validação (`ValueError`, `PermissionError`, `KeyError`, etc.) quando a
    intenção for inválida para que o `TickEngine` emita `REJECT`.
    """

    def dispatch_intent(
        self,
        intent: ClientIntent,
        context: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Executa a intenção no `context` e retorna o resumo do resultado."""
        ...


@runtime_checkable
class TickHook(Protocol):
    """
    Hook executado pelo `TickEngine` em cada passo de simulação (`step_once`).

    Pode ser uma função/método síncrono ou assíncrono (`async def`) ou um objeto
    callable que implementa `__call__(tick, dt, deltas)`. Novos `StateDelta`s devem
    ser anexados diretamente à lista `deltas`.
    """

    def __call__(
        self,
        tick: int,
        dt: float,
        deltas: List[StateDelta],
    ) -> Any:
        """Avança a simulação por `dt` segundos no `tick` atual e registra deltas."""
        ...


IntentHandlerFn = Callable[[ClientIntent, Dict[str, Any]], Dict[str, Any]]


class BaseChunkProvider(ABC):
    """Classe base opcional com validação de limites para provedores de chunk."""

    def get_chunk(
        self,
        viewport: ClientViewport,
        context: Dict[str, Any],
    ) -> Dict[str, Any]:
        return self.slice_viewport(viewport, context)

    @abstractmethod
    def slice_viewport(
        self,
        viewport: ClientViewport,
        context: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Implementa o fatiamento esparso para o `viewport` informado."""
        raise NotImplementedError


class RegistryIntentDispatcher(IntentDispatcherPort):
    """
    Implementação padrão de `IntentDispatcherPort` baseada em tabela de registro
    por `IntentAction`, com suporte opcional a um gerenciador de transações
    (`tx_manager` usado como context manager `with tx_manager:`).
    """

    def __init__(self, tx_manager: Optional[Any] = None) -> None:
        self.tx_manager = tx_manager
        self._handlers: Dict[IntentAction, IntentHandlerFn] = {}

    def register(self, action: IntentAction, handler: IntentHandlerFn) -> None:
        """Registra ou substitui o handler de uma `IntentAction`."""
        self._handlers[action] = handler

    def unregister(self, action: IntentAction) -> None:
        """Remove o handler de uma `IntentAction`, se existir."""
        self._handlers.pop(action, None)

    def has_handler(self, action: IntentAction) -> bool:
        """Verifica se há handler registrado para `action`."""
        return action in self._handlers

    def dispatch_intent(
        self,
        intent: ClientIntent,
        context: Dict[str, Any],
    ) -> Dict[str, Any]:
        handler = self._handlers.get(intent.action)
        if handler is None:
            raise ValueError(f"Nenhum handler registrado para a ação: {intent.action.value}")

        if self.tx_manager is not None:
            with self.tx_manager:
                return handler(intent, context)
        return handler(intent, context)


class CompositeTickHook(TickHook):
    """
    Agrega múltiplos `TickHook`s (síncronos ou assíncronos) em uma única execução
    ordenada por tick.
    """

    def __init__(self, hooks: Optional[List[TickHook]] = None) -> None:
        self._hooks: List[TickHook] = list(hooks or [])

    def add_hook(self, hook: TickHook) -> None:
        """Adiciona um hook ao pipeline de ticks."""
        self._hooks.append(hook)

    def remove_hook(self, hook: TickHook) -> None:
        """Remove uma instância de hook registrada."""
        self._hooks = [h for h in self._hooks if h is not hook]

    async def __call__(
        self,
        tick: int,
        dt: float,
        deltas: List[StateDelta],
    ) -> None:
        for hook in list(self._hooks):
            result = hook(tick, dt, deltas)
            if inspect.isawaitable(result):
                await result


__all__ = [
    "ChunkProvider",
    "IntentDispatcherPort",
    "TickHook",
    "IntentHandlerFn",
    "BaseChunkProvider",
    "RegistryIntentDispatcher",
    "CompositeTickHook",
]