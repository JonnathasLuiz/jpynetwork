from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from jpybase.container import AppContainer
from jpynetwork.config import NetworkConfig
from jpynetwork.engine import IntentDispatcherRegistry, TickEngine
from jpynetwork.hub import SDSyncHub
from jpynetwork.protocol import (
    ClientIntent,
    IntentAction
)
from jpynetwork.provider import NetworkServiceProvider
from jpynetwork.router import configure_fastapi_sd_sync, create_websocket_router


def test_intent_router_move_validates_terrain_and_modal_constraints() -> None:
    """Garante que barcos só andem na água e trabalhadores/caminhões não entrem na água."""
    grid = [[SimpleNamespace(terrain_type="plain", is_walkable=True) for _ in range(24)] for _ in range(24)]
    grid[19][17].terrain_type = "water"
    grid[19][17].is_walkable = False
    grid[18][17].terrain_type = "water"
    grid[18][17].is_walkable = False

    worker = SimpleNamespace(id="u_eng", x=10, y=11, grid_x=10, grid_y=11, status="IDLE", state="idle")
    ship = SimpleNamespace(id="v_nav", x=18, y=17, grid_x=18, grid_y=17, status="IDLE", medium="WATER")

    game_map = SimpleNamespace(width=24, height=24, grid=grid)
    ctx: Dict[str, Any] = {
        "entities_by_id": {"u_eng": worker, "v_nav": ship},
        "moving_entities": {},
        "pending_deltas": [],
    }

    registry = IntentDispatcherRegistry()

    def handle_move(intent: ClientIntent, context: Dict[str, Any]) -> Dict[str, Any]:
        unit_id = intent.payload["unit_id"]
        target_x = int(intent.payload["target_x"])
        target_y = int(intent.payload["target_y"])
        if not (0 <= target_x < game_map.width and 0 <= target_y < game_map.height):
            raise ValueError("Destino fora dos limites do mapa.")

        unit = context["entities_by_id"][unit_id]
        tile = game_map.grid[target_x][target_y]
        terrain = getattr(tile, "terrain_type", "plain")
        medium = getattr(unit, "medium", None)

        if medium == "WATER" and terrain != "water":
            raise ValueError(f"Veículo marítimo '{unit_id}' só pode navegar em água.")
        if medium is None and terrain == "water":
            raise ValueError(f"Unidade '{unit_id}' não pode caminhar sobre água.")

        context["moving_entities"][unit_id] = {"target_x": target_x, "target_y": target_y}
        return {"unit_id": unit_id, "x": target_x, "y": target_y}

    registry.register(IntentAction.MOVE, handle_move)

    # 1. Trabalhador tentando pisar na água em (19, 17) deve falhar com ValueError
    invalid_worker_move = ClientIntent(
        intent_id="i_1",
        client_id="c1",
        actor_id="TransAlfa",
        action=IntentAction.MOVE,
        payload={"unit_id": "u_eng", "target_x": 19, "target_y": 17},
    )
    with pytest.raises(ValueError, match="não pode caminhar sobre água"):
        registry.dispatch_intent(invalid_worker_move, ctx)

    # 2. Navio tentando navegar em terra firme (10, 11) deve falhar com ValueError
    invalid_ship_move = ClientIntent(
        intent_id="i_2",
        client_id="c1",
        actor_id="TransAlfa",
        action=IntentAction.MOVE,
        payload={"unit_id": "v_nav", "target_x": 10, "target_y": 11},
    )
    with pytest.raises(ValueError, match="só pode navegar em água"):
        registry.dispatch_intent(invalid_ship_move, ctx)

    # 3. Movimento terrestre válido em 2 passos para Eng. Marina
    valid_move = ClientIntent(
        intent_id="i_3",
        client_id="c1",
        actor_id="TransAlfa",
        action=IntentAction.MOVE,
        payload={
            "unit_id": "u_eng",
            "target_x": 10,
            "target_y": 13,
            "path": [[10, 12], [10, 13]],
        },
    )
    result = registry.dispatch_intent(valid_move, ctx)
    assert result["unit_id"] == "u_eng"
    assert "u_eng" in ctx["moving_entities"]


def test_intent_dispatcher_rejects_unregistered_action_and_executes_registered_handler() -> None:
    """Confirma erro explícito quando não há handler registrado e sucesso após registro."""
    registry = IntentDispatcherRegistry()
    ctx: Dict[str, Any] = {"pending_deltas": []}

    unhandled_intent = ClientIntent(
        intent_id="i_no_handler",
        client_id="c1",
        actor_id="TransAlfa",
        action=IntentAction.BUILD,
        payload={"building_type": "Armazem", "anchor_x": 4, "anchor_y": 4},
    )

    with pytest.raises(ValueError, match="handler"):
        registry.dispatch_intent(unhandled_intent, ctx)

    registry.register(
        IntentAction.BUILD,
        lambda intent, context: {
            "building_type": intent.payload["building_type"],
            "anchor_x": intent.payload["anchor_x"],
            "anchor_y": intent.payload["anchor_y"],
        },
    )

    handled_result = registry.dispatch_intent(unhandled_intent, ctx)
    assert handled_result["building_type"] == "Armazem"


def test_websocket_chunk_limits_and_unhandled_intent_rejection(tmp_path: Path) -> None:
    """Valida limites de chunk do .env e rejeição via WebSocket de ações sem handler."""
    env_file = tmp_path / ".env"
    env_file.write_text("MAX_CHUNK_WIDTH=32\nMAX_CHUNK_HEIGHT=32\nTICK_RATE_HZ=10.0\n", encoding="utf-8")

    container = AppContainer()
    container.register_provider(NetworkServiceProvider(env_path='.env'))
    container.boot_providers()

    engine: TickEngine = container.resolve("TickEngine")
    app = FastAPI()
    app.include_router(create_websocket_router(engine))

    with TestClient(app) as client:
        with client.websocket_connect("/ws/sync/test_client") as ws:
            # 1. PING -> PONG
            ws.send_text(json.dumps({"type": "PING", "client_time": 999}))
            pong = json.loads(ws.receive_text())
            assert pong["type"] == "PONG"
            assert pong["client_time"] == 999

            # 2. REQUEST_CHUNK válido -> CHUNK_DATA
            ws.send_text(
                json.dumps({"type": "REQUEST_CHUNK", "x_start": 0, "y_start": 0, "width": 16, "height": 16})
            )
            chunk_msg = json.loads(ws.receive_text())
            assert chunk_msg["type"] == "CHUNK_DATA"
            assert chunk_msg["payload"]["chunk_info"]["width"] == 16

            # 3. REQUEST_CHUNK acima do limite do .env -> REJECT
            ws.send_text(
                json.dumps(
                    {
                        "type": "REQUEST_CHUNK",
                        "request_id": "req_big",
                        "x_start": 0,
                        "y_start": 0,
                        "width": 64,
                        "height": 64,
                    }
                )
            )
            reject_msg = json.loads(ws.receive_text())
            assert reject_msg["type"] == "REJECT"
            assert reject_msg["intent_id"] == "req_big"

            # 4. INTENT sem handler registrado no registry -> REJECT
            ws.send_text(
                json.dumps(
                    {
                        "type": "INTENT",
                        "intent_id": "int_sem_handler",
                        "actor_id": "TransAlfa",
                        "action": "BUILD",
                        "payload": {"building_type": "Armazem", "anchor_x": 5, "anchor_y": 5},
                    }
                )
            )

            asyncio.run(engine.step_once())
            unhandled_reject = json.loads(ws.receive_text())
            assert unhandled_reject["type"] == "REJECT"
            assert unhandled_reject["intent_id"] == "int_sem_handler"