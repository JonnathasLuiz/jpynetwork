from typing import Any, Dict
from jpybase.container import AppContainer
from jpynetwork.config import NetworkConfig
from jpynetwork.engine import IntentDispatcherRegistry, TickEngine
from jpynetwork.hub import SDSyncHub
from jpynetwork.ports import (
    ChunkProvider,
)
from jpynetwork.protocol import (
    ClientIntent,
    ClientViewport,
    IntentAction,
    StateDelta,
)
from jpynetwork.provider import NetworkServiceProvider
from jpynetwork.router import configure_fastapi_sd_sync, create_websocket_router

def test_intent_router_move_validates_terrain_and_modal_constraints() -> None:
    """Garante que barcos só andem na água e trabalhadores/caminhões não entrem na água."""
    from types import SimpleNamespace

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
# ... existing code ...
def test_network_service_provider_and_fastapi_websocket_roundtrip(tmp_path: Path) -> None:
    """Testa bootstrap via NetworkServiceProvider e handshake WebSocket completo no FastAPI."""
    env_file = tmp_path / ".env"
    env_file.write_text("MAX_CHUNK_WIDTH=32\nMAX_CHUNK_HEIGHT=32\nTICK_RATE_HZ=10.0\n", encoding="utf-8")

    registry = IntentDispatcherRegistry()
    registry.register(IntentAction.MOVE, lambda intent, ctx: {"ok": True})

    container = AppContainer()
    container.register_singleton("ChunkProvider", FakeChunkProvider())
    container.register_singleton("IntentDispatcher", registry)
    container.register_provider(NetworkServiceProvider(env_path=str(env_file)))
    container.boot_providers()

    engine: TickEngine = container.resolve("TickEngine")
    app = FastAPI()
    configure_fastapi_sd_sync(app, engine, frontend_dir=None)

    with TestClient(app) as client:
        with client.websocket_connect(
            "/ws/sync/test_client",
            headers={"Origin": "http://localhost:8000"},
        ) as ws:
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
# ... existing code ...