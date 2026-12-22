"""
Ponto de entrada da aplicação web FastAPI do vota-package.

Inicializa o AppContainer com a espinha dorsal SD-Sync (TickEngine + WebSocket)
e serve o cliente isométrico (frontend/index.html) na mesma origem.
"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI

from jpybase import AppContainer

from jpynetwork.provider import (
    NetworkServiceProvider,
    TickEngine,
)
from jpynetwork.router import (
    configure_fastapi_sd_sync,
)

from jpynetwork.isometric_runtime import (
    IsometricWorldState,
    IsometricChunkProvider,
    IsometricSimulationHook,
    build_isometric_dispatcher,
)

container = AppContainer()

networkProvider = NetworkServiceProvider(env_path=".env")

container.register_provider(provider=networkProvider)
container.boot_providers()

tick_engine: TickEngine = container.resolve("TickEngine")

world = IsometricWorldState()
tick_engine.chunk_provider = IsometricChunkProvider(world)
tick_engine.intent_dispatcher = build_isometric_dispatcher(world)
tick_engine.register_tick_hook(IsometricSimulationHook(world))


@asynccontextmanager
async def lifespan(app: FastAPI):
    tick_engine.start()
    yield
    await tick_engine.stop()


# 3. Instancia o FastAPI com o lifespan ativo
app = FastAPI(title="vota-package", lifespan=lifespan)

# 4. Registra CORS, endpoint WebSocket (/ws/sync/{client_id}) e arquivos estáticos (public_html/)
static_dir = "public_html" if os.path.isdir("public_html") else None
configure_fastapi_sd_sync(app, tick_engine, frontend_dir=static_dir)