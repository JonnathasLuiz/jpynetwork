"""
Camada de Infraestrutura WebSocket e Tick Engine (SDSync) para o vota-package.

Implementa a arquitetura Server-True com Predição Otimista:
* Recebe pedidos de fatias do mapa (chunks) respeitando limites do .env.
* Processa intenções discretas dos clientes (MOVE, BUILD, BUY_LAND, CLAIM_TERRITORY, EQUIP, ATTACK).
* Executa o loop de simulação (TickEngine) em frequência fixa via asyncio.
* Emite apenas deltas e eventos discretos (ACK, REJECT, DELTA) via WebSocket.
"""
from __future__ import annotations

import asyncio
import inspect
import json
import os
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Tuple


# ==============================================================================
# 1. CONFIGURAÇÃO DE AMBIENTE (.ENV)
# ==============================================================================

def _load_dotenv_if_present(env_path: str = ".env") -> None:
    """Carrega variáveis de um arquivo .env local caso não estejam no ambiente."""
    if not os.path.exists(env_path):
        return
    try:
        with open(env_path, "r", encoding="utf-8") as env_file:
            for raw_line in env_file:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                key = key.strip()
                value = value.strip().strip('"').strip("'")
                if key and key not in os.environ:
                    os.environ[key] = value
    except OSError:
        pass


@dataclass(frozen=True)
class NetworkConfig:
    """Parâmetros de infraestrutura de rede e fatiamento de mapa vindos do .env."""
    max_chunk_width: int = 64
    max_chunk_height: int = 64
    tick_rate_hz: float = 10.0
    max_intents_per_tick: int = 256
    heartbeat_interval_sec: float = 15.0

    @classmethod
    def from_env(cls, env_path: str = ".env") -> NetworkConfig:
        _load_dotenv_if_present(env_path)
        return cls(
            max_chunk_width=max(1, int(os.getenv("MAX_CHUNK_WIDTH", "64"))),
            max_chunk_height=max(1, int(os.getenv("MAX_CHUNK_HEIGHT", "64"))),
            tick_rate_hz=max(0.5, float(os.getenv("TICK_RATE_HZ", "10.0"))),
            max_intents_per_tick=max(1, int(os.getenv("MAX_INTENTS_PER_TICK", "256"))),
            heartbeat_interval_sec=max(1.0, float(os.getenv("WS_HEARTBEAT_INTERVAL", "15.0"))),
        )

    @property
    def tick_interval_sec(self) -> float:
        return 1.0 / self.tick_rate_hz


# ==============================================================================
# 2. PROTOCOLO DE MENSAGENS SD-SYNC (SERVER-TRUE + PREDIÇÃO OTIMISTA)
# ==============================================================================

class ClientMessageType(str, Enum):
    REQUEST_CHUNK = "REQUEST_CHUNK"
    INTENT = "INTENT"
    PING = "PING"


class IntentAction(str, Enum):
    MOVE = "MOVE"
    BUILD = "BUILD"
    BUY_LAND = "BUY_LAND"
    CLAIM_TERRITORY = "CLAIM_TERRITORY"
    EQUIP = "EQUIP"
    ATTACK = "ATTACK"
    DISPATCH_SHIPMENT = "DISPATCH_SHIPMENT"


class ServerMessageType(str, Enum):
    ACK = "ACK"
    REJECT = "REJECT"
    DELTA = "DELTA"
    CHUNK_DATA = "CHUNK_DATA"
    PONG = "PONG"


@dataclass(frozen=True)
class ClientViewport:
    """Janela espacial (chunk) atualmente observada pelo cliente."""
    x_start: int
    y_start: int
    width: int
    height: int

    def contains(self, x: int, y: int) -> bool:
        return (
            self.x_start <= x < (self.x_start + self.width)
            and self.y_start <= y < (self.y_start + self.height)
        )

    def intersects_box(self, min_x: int, min_y: int, max_x: int, max_y: int) -> bool:
        end_x = self.x_start + self.width - 1
        end_y = self.y_start + self.height - 1
        return not (
            max_x < self.x_start
            or min_x > end_x
            or max_y < self.y_start
            or min_y > end_y
        )


@dataclass
class ClientIntent:
    """Intenção discreta enviada pelo cliente para validação autoritativa."""
    intent_id: str
    client_id: str
    actor_id: str
    action: IntentAction
    payload: Dict[str, Any] = field(default_factory=dict)
    received_at: float = field(default_factory=time.time)


@dataclass
class StateDelta:
    """Delta discreto produzido pela simulação ou por eventos do domínio."""
    category: str
    entity_id: str
    changes: Dict[str, Any]
    x: Optional[int] = None
    y: Optional[int] = None
    global_broadcast: bool = False

    def to_dict(self) -> Dict[str, Any]:
        data: Dict[str, Any] = {
            "category": self.category,
            "entity_id": self.entity_id,
            "changes": self.changes,
        }
        if self.x is not None and self.y is not None:
            data["x"] = self.x
            data["y"] = self.y
        return data


# ==============================================================================
# 3. EXTRATOR ESCASSO DE CHUNKS (SPATIAL CHUNK SLICER)
# ==============================================================================

class ChunkValidationError(ValueError):
    """Erro disparado quando um pedido de chunk viola os limites do .env ou do mapa."""


class MapChunkExtractor:
    """
    Fatia o GameMap em payloads JSON escassos respeitando os limites do .env.
    Evita trafegar células vazias de grids massivos (ex: 4000x4000).
    """

    def __init__(self, game_map: Any, config: NetworkConfig) -> None:
        self.game_map = game_map
        self.config = config

    def validate_and_slice(
        self,
        x_start: int,
        y_start: int,
        width: int,
        height: int,
        world_entities: Optional[Dict[str, Any]] = None,
    ) -> Tuple[ClientViewport, Dict[str, Any]]:
        if width <= 0 or height <= 0:
            raise ChunkValidationError("Largura e altura do chunk devem ser maiores que zero.")

        if width > self.config.max_chunk_width or height > self.config.max_chunk_height:
            raise ChunkValidationError(
                f"Dimensões solicitadas ({width}x{height}) excedem o limite do servidor "
                f"({self.config.max_chunk_width}x{self.config.max_chunk_height})."
            )

        map_w = getattr(self.game_map, "width", 4000)
        map_h = getattr(self.game_map, "height", 4000)

        if x_start < 0 or y_start < 0 or x_start >= map_w or y_start >= map_h:
            raise ChunkValidationError(
                f"Coordenada inicial ({x_start}, {y_start}) fora dos limites do mapa ({map_w}x{map_h})."
            )

        clamped_w = min(width, map_w - x_start)
        clamped_h = min(height, map_h - y_start)
        viewport = ClientViewport(x_start=x_start, y_start=y_start, width=clamped_w, height=clamped_h)

        # Se o GameMap possuir exportador nativo de chunk, delega a ele
        if hasattr(self.game_map, "export_chunk") and callable(self.game_map.export_chunk):
            raw_payload = self.game_map.export_chunk(x_start, y_start, clamped_w, clamped_h)
            if not isinstance(raw_payload, dict):
                raise ChunkValidationError('game_map.export_chunk() deve retornar um dicionário.')
            return viewport, raw_payload

        payload = self._build_sparse_payload(viewport, world_entities or {})
        return viewport, payload

    def _build_sparse_payload(
        self,
        viewport: ClientViewport,
        world_entities: Dict[str, Any],
    ) -> Dict[str, Any]:
        tiles_data: List[Dict[str, Any]] = []
        territories_seen: Dict[str, Dict[str, Any]] = {}
        properties_seen: Dict[str, Dict[str, Any]] = {}
        buildings_seen: Dict[str, Dict[str, Any]] = {}

        grid = getattr(self.game_map, "grid", None)
        if grid is not None:
            for x in range(viewport.x_start, viewport.x_start + viewport.width):
                col = grid[x]
                for y in range(viewport.y_start, viewport.y_start + viewport.height):
                    tile = col[y]
                    if tile is None:
                        continue

                    terrain = getattr(tile, "terrain_type", None)
                    if terrain and terrain != "plain":
                        tiles_data.append({"x": x, "y": y, "terrain": terrain})

                    territory = getattr(tile, "territory", None)
                    if territory is not None and territory.id not in territories_seen:
                        territories_seen[territory.id] = {
                            "id": territory.id,
                            "name": getattr(territory, "name", territory.id),
                            "owner_id": getattr(territory, "owner_id", None),
                            "bounding_box": getattr(territory, "bounding_box", None),
                        }

                    prop = getattr(tile, "property_node", None)
                    if prop is not None and prop.id not in properties_seen:
                        coords = getattr(prop, "coordinates", [])
                        filtered_coords = [
                            [cx, cy] for (cx, cy) in coords if viewport.contains(cx, cy)
                        ]
                        properties_seen[prop.id] = {
                            "id": prop.id,
                            "name": getattr(prop, "name", prop.id),
                            "owner_id": getattr(prop, "owner_id", None),
                            "coordinates": filtered_coords,
                        }

                    building = getattr(tile, "building_node", None)
                    if building is not None and building.id not in buildings_seen:
                        bx = getattr(building, "anchor_x", x)
                        by = getattr(building, "anchor_y", y)
                        buildings_seen[building.id] = {
                            "id": building.id,
                            "name": getattr(building, "name", building.id),
                            "type": getattr(building, "building_type", "Generic"),
                            "owner_id": getattr(building, "owner_id", None),
                            "anchor_x": bx,
                            "anchor_y": by,
                        }

        workers_data: List[Dict[str, Any]] = []
        for worker in world_entities.get("workers", []):
            wx = getattr(worker, "grid_x", getattr(worker, "x", None))
            wy = getattr(worker, "grid_y", getattr(worker, "y", None))
            if wx is not None and wy is not None and viewport.contains(wx, wy):
                state_val = getattr(worker, "state", "idle")
                if isinstance(state_val, Enum):
                    state_val = state_val.value
                workers_data.append({
                    "id": getattr(worker, "id", ""),
                    "name": getattr(worker, "name", ""),
                    "state": state_val,
                    "x": wx,
                    "y": wy,
                    "gridX": wx,
                    "gridY": wy,
                })

        vehicles_data: List[Dict[str, Any]] = []
        for vehicle in world_entities.get("vehicles", []):
            vx = getattr(vehicle, "x", None)
            vy = getattr(vehicle, "y", None)
            if vx is not None and vy is not None and viewport.contains(vx, vy):
                medium = getattr(vehicle, "medium", None)
                if isinstance(medium, Enum):
                    medium = medium.value
                vehicles_data.append({
                    "id": getattr(vehicle, "id", ""),
                    "medium": medium,
                    "x": vx,
                    "y": vy,
                    "status": getattr(vehicle, "status", "IDLE"),
                })

        return {
            "chunk_info": {
                "x_start": viewport.x_start,
                "y_start": viewport.y_start,
                "width": viewport.width,
                "height": viewport.height,
            },
            "tiles": tiles_data,
            "territories": list(territories_seen.values()),
            "properties": list(properties_seen.values()),
            "buildings": list(buildings_seen.values()),
            "workers": workers_data,
            "vehicles": vehicles_data,
        }


# ==============================================================================
# 4. ROTEADOR DE INTENÇÕES DISCRETAS (STRATEGY / DISPATCH TABLE)
# ==============================================================================

IntentHandler = Callable[[ClientIntent, Dict[str, Any]], Dict[str, Any]]


class IntentRouter:
    """
    Despacha intenções discretas (MOVE, BUILD, BUY_LAND, CLAIM_TERRITORY, EQUIP, ATTACK)
    para manipuladores especializados sem cadeias de if/elif.
    """

    def __init__(self, tx_manager: Optional[Any] = None) -> None:
        self.tx_manager = tx_manager
        self._handlers: Dict[IntentAction, IntentHandler] = {}

    def register_handler(self, action: IntentAction, handler: IntentHandler) -> None:
        self._handlers[action] = handler

    def execute(self, intent: ClientIntent, context: Dict[str, Any]) -> Dict[str, Any]:
        handler = self._handlers.get(intent.action)
        if handler is None:
            raise ValueError(f"Ação não suportada pelo servidor: {intent.action.value}")

        if self.tx_manager is not None:
            with self.tx_manager:
                return handler(intent, context)
        return handler(intent, context)


def build_default_intent_router(
    game_map: Any,
    tx_manager: Optional[Any] = None,
    event_dispatcher: Optional[Any] = None,
    transaction_observer: Optional[Any] = None,
) -> IntentRouter:
    """Cria o roteador padrão integrado ao GameMap, TransactionObserver e EventDispatcher."""
    router = IntentRouter(tx_manager=tx_manager)

    def _emit_domain_event(topic: str, payload: Dict[str, Any]) -> None:
        if event_dispatcher is None:
            return
        if hasattr(event_dispatcher, "dispatch"):
            event_dispatcher.dispatch(topic, payload)
        elif hasattr(event_dispatcher, "publish"):
            event_dispatcher.publish(topic, payload)

    def _validate_policy(node: Any, actor_id: str, scope_key: str, tags: Optional[Set[str]] = None) -> None:
        if node is None or not hasattr(node, "get_active_regime"):
            return
        regime = node.get_active_regime()
        if regime is None:
            return
        if hasattr(regime, "can_execute") and not regime.can_execute(actor_id, scope_key):
            raise PermissionError(f"Ator '{actor_id}' não possui delegação para '{scope_key}'.")
        if tags and hasattr(regime, "can_perform") and not regime.can_perform(tags):
            raise PermissionError(f"Ação bloqueada por proibição do regime ativo: {sorted(tags)}.")

    def handle_move(intent: ClientIntent, ctx: Dict[str, Any]) -> Dict[str, Any]:
        unit_id = intent.payload["unit_id"]
        target_x = int(intent.payload["target_x"])
        target_y = int(intent.payload["target_y"])
        raw_path = intent.payload.get("path")

        map_w = getattr(game_map, "width", 4000)
        map_h = getattr(game_map, "height", 4000)
        if not (0 <= target_x < map_w and 0 <= target_y < map_h):
            raise ValueError(f"Destino ({target_x}, {target_y}) fora dos limites do mapa.")

        entities_index: Dict[str, Any] = ctx.get("entities_by_id", {})
        unit = entities_index.get(unit_id)
        if unit is None:
            raise KeyError(f"Unidade/Veículo '{unit_id}' não encontrado.")

        if getattr(unit, "status", "IDLE") not in ("IDLE", "MOVING", "moving", "idle"):
            raise ValueError(f"Entidade '{unit_id}' está ocupada ({getattr(unit, 'status', '')}).")

        medium = getattr(unit, "medium", None)
        medium_val = medium.value if isinstance(medium, Enum) else medium

        # Valida cada passo da rota (path) ou o destino direto
        steps_to_validate: List[Tuple[int, int]] = []
        if isinstance(raw_path, list) and len(raw_path) > 0:
            for step in raw_path:
                sx, sy = int(step[0]), int(step[1])
                if not (0 <= sx < map_w and 0 <= sy < map_h):
                    raise ValueError(f"Passo ({sx}, {sy}) fora dos limites do mapa.")
                steps_to_validate.append((sx, sy))
            if steps_to_validate[-1] != (target_x, target_y):
                steps_to_validate.append((target_x, target_y))
        else:
            steps_to_validate.append((target_x, target_y))

        grid = getattr(game_map, "grid", None)
        if grid is not None:
            for sx, sy in steps_to_validate:
                tile = grid[sx][sy]
                terrain = getattr(tile, "terrain_type", "plain") if tile is not None else "plain"
                if medium_val == "WATER" and terrain != "water":
                    raise ValueError(f"Veículo marítimo '{unit_id}' só pode navegar em água.")
                if medium_val in ("ROAD", "RAIL") and terrain == "water":
                    raise ValueError(f"Veículo terrestre '{unit_id}' não pode trafegar na água.")
                if medium_val is None:
                    if terrain == "water":
                        raise ValueError(f"Unidade '{unit_id}' não pode caminhar sobre água.")
                    if tile is not None and not getattr(tile, "is_walkable", True):
                        raise ValueError(f"Tile ({sx}, {sy}) bloqueado para movimentação.")

        # Registra movimento contínuo por ticks para o TickEngine avançar passo a passo
        moving_entities: Dict[str, Dict[str, Any]] = ctx.setdefault("moving_entities", {})
        moving_entities[unit_id] = {
            "unit": unit,
            "path": list(steps_to_validate),
            "actor_id": intent.actor_id,
        }
        if hasattr(unit, "state"):
            unit.state = "moving"
        if hasattr(unit, "status"):
            unit.status = "MOVING"

        _emit_domain_event(
            "UNIT_MOVE_STARTED",
            {"unit_id": unit_id, "x": target_x, "y": target_y, "steps": len(steps_to_validate)},
        )
        return {
            "unit_id": unit_id,
            "x": target_x,
            "y": target_y,
            "path": [[sx, sy] for sx, sy in steps_to_validate],
        }

    def handle_build(intent: ClientIntent, ctx: Dict[str, Any]) -> Dict[str, Any]:
        building_id = str(intent.payload.get("building_id", f"bld_{int(time.time() * 1000)}"))
        building_type = str(intent.payload.get("building_type", "Armazem"))
        anchor_x = int(intent.payload["anchor_x"])
        anchor_y = int(intent.payload["anchor_y"])

        map_w = getattr(game_map, "width", 4000)
        map_h = getattr(game_map, "height", 4000)
        if not (0 <= anchor_x < map_w and 0 <= anchor_y < map_h):
            raise ValueError(f"Coordenada ({anchor_x}, {anchor_y}) fora dos limites do mapa.")

        _validate_policy(ctx.get("territory_node"), intent.actor_id, "Economia.Construcoes", {"build"})

        grid = getattr(game_map, "grid", None)
        if grid is not None:
            tile = grid[anchor_x][anchor_y]
            if tile is not None:
                if getattr(tile, "terrain_type", "plain") == "water":
                    raise ValueError("Não é possível construir sobre água.")
                if getattr(tile, "building_node", None) is not None:
                    raise ValueError(f"Tile ({anchor_x}, {anchor_y}) já possui construção.")

        summary = {
            "id": building_id,
            "type": building_type,
            "owner_id": intent.actor_id,
            "anchor_x": anchor_x,
            "anchor_y": anchor_y,
        }
        if hasattr(game_map, "buildings") and isinstance(game_map.buildings, dict):
            bld_obj = _StandaloneBuilding(
                id=building_id,
                name=building_type,
                building_type=building_type,
                owner_id=intent.actor_id,
                anchor_x=anchor_x,
                anchor_y=anchor_y,
            )
            game_map.buildings[building_id] = bld_obj
            if grid is not None and grid[anchor_x][anchor_y] is not None:
                grid[anchor_x][anchor_y].building_node = bld_obj

        ctx["pending_deltas"].append(
            StateDelta(
                category="BUILDING_CREATED",
                entity_id=building_id,
                changes=summary,
                x=anchor_x,
                y=anchor_y,
            )
        )
        _emit_domain_event("BUILDING_CONSTRUCTED", summary)
        return summary

    def handle_buy_land(intent: ClientIntent, ctx: Dict[str, Any]) -> Dict[str, Any]:
        property_id = str(intent.payload.get("property_id", f"prop_{int(time.time() * 1000)}"))
        coordinates = [[int(c[0]), int(c[1])] for c in intent.payload.get("coordinates", [])]
        if not coordinates:
            raise ValueError("Lista de coordenadas do lote não pode ser vazia.")

        grid = getattr(game_map, "grid", None)
        if grid is not None:
            for cx, cy in coordinates:
                tile = grid[cx][cy]
                if tile is not None and getattr(tile, "property_node", None) is not None:
                    raise ValueError(f"Célula ({cx}, {cy}) já pertence a outra propriedade.")

        prop_summary = {
            "id": property_id,
            "owner_id": intent.actor_id,
            "coordinates": coordinates,
        }
        if hasattr(game_map, "properties") and isinstance(game_map.properties, dict):
            prop_obj = _StandaloneProperty(
                id=property_id,
                name=property_id,
                owner_id=intent.actor_id,
                coordinates=coordinates,
            )
            game_map.properties[property_id] = prop_obj
            if grid is not None:
                for cx, cy in coordinates:
                    if grid[cx][cy] is not None:
                        grid[cx][cy].property_node = prop_obj

        anchor_x, anchor_y = coordinates[0]
        ctx["pending_deltas"].append(
            StateDelta(
                category="PROPERTY_CLAIMED",
                entity_id=property_id,
                changes=prop_summary,
                x=anchor_x,
                y=anchor_y,
            )
        )
        return prop_summary

    def handle_claim_territory(intent: ClientIntent, ctx: Dict[str, Any]) -> Dict[str, Any]:
        territory_id = intent.payload["territory_id"]
        territories_index: Dict[str, Any] = ctx.get("territories_by_id", {})
        territory = territories_index.get(territory_id)
        if territory is None:
            raise KeyError(f"Território '{territory_id}' não encontrado.")

        _validate_policy(territory, intent.actor_id, "Soberania.Anexacao", {"claim_territory"})
        territory.owner_id = intent.actor_id

        bbox = getattr(territory, "bounding_box", None)
        cx = int(bbox[0]) if bbox else 0
        cy = int(bbox[1]) if bbox else 0
        summary = {"territory_id": territory_id, "owner_id": intent.actor_id}
        ctx["pending_deltas"].append(
            StateDelta(
                category="TERRITORY_CLAIMED",
                entity_id=territory_id,
                changes=summary,
                x=cx,
                y=cy,
                global_broadcast=True,
            )
        )
        return summary

    def handle_equip(intent: ClientIntent, ctx: Dict[str, Any]) -> Dict[str, Any]:
        target_id = str(intent.payload.get("target_id", intent.payload.get("unit_id", "")))
        equipment_id = str(intent.payload.get("equipment_id", intent.payload.get("item_id", "")))
        entities_index: Dict[str, Any] = ctx.get("entities_by_id", {})
        target = entities_index.get(target_id)
        if target is None:
            raise KeyError(f"Entidade '{target_id}' não encontrada para equipar.")
        if hasattr(target, "tags") and isinstance(target.tags, list) and equipment_id not in target.tags:
            target.tags.append(equipment_id)
        summary = {"target_id": target_id, "equipment_id": equipment_id}
        ctx["pending_deltas"].append(
            StateDelta(
                category="ENTITY_EQUIPPED",
                entity_id=target_id,
                changes=summary,
                x=int(getattr(target, "grid_x", getattr(target, "x", 0))),
                y=int(getattr(target, "grid_y", getattr(target, "y", 0))),
            )
        )
        return summary

    def handle_attack(intent: ClientIntent, ctx: Dict[str, Any]) -> Dict[str, Any]:
        attacker_id = str(intent.payload["attacker_id"])
        defender_id = str(intent.payload["defender_id"])
        entities_index: Dict[str, Any] = ctx.get("entities_by_id", {})
        defender = entities_index.get(defender_id)
        if defender is None:
            raise KeyError(f"Alvo '{defender_id}' não encontrado.")
        damage = float(intent.payload.get("damage", 20.0))
        if hasattr(defender, "hp"):
            defender.hp = max(0.0, float(defender.hp) - damage)
        summary = {
            "attacker_id": attacker_id,
            "defender_id": defender_id,
            "damage": damage,
            "remaining_hp": getattr(defender, "hp", 0.0),
        }
        _emit_domain_event("UNIT_ATTACKED", summary)
        ctx["pending_deltas"].append(
            StateDelta(
                category="COMBAT_RESOLVED",
                entity_id=defender_id,
                changes=summary,
                x=int(getattr(defender, "grid_x", getattr(defender, "x", 0))),
                y=int(getattr(defender, "grid_y", getattr(defender, "y", 0))),
            )
        )
        return summary

    def handle_dispatch_shipment(intent: ClientIntent, ctx: Dict[str, Any]) -> Dict[str, Any]:
        shipment_id = str(intent.payload.get("shipment_id", f"shp_{int(time.time() * 1000)}"))
        summary = {
            "shipment_id": shipment_id,
            "route_id": intent.payload.get("route_id"),
            "cargo_id": intent.payload.get("cargo_id"),
            "status": "DISPATCHED",
        }
        ctx["pending_deltas"].append(
            StateDelta(
                category="SHIPMENT_DISPATCHED",
                entity_id=shipment_id,
                changes=summary,
                global_broadcast=True,
            )
        )
        return summary

    router.register_handler(IntentAction.MOVE, handle_move)
    router.register_handler(IntentAction.BUILD, handle_build)
    router.register_handler(IntentAction.BUY_LAND, handle_buy_land)
    router.register_handler(IntentAction.CLAIM_TERRITORY, handle_claim_territory)
    router.register_handler(IntentAction.EQUIP, handle_equip)
    router.register_handler(IntentAction.ATTACK, handle_attack)
    router.register_handler(IntentAction.DISPATCH_SHIPMENT, handle_dispatch_shipment)
    return router


# ==============================================================================
# 4.5 MUNDO BASE AUTÔNOMO (SPINE WORLD) QUANDO SEM PROVIDERS EXTERNOS
# ==============================================================================

@dataclass
class _StandaloneTile:
    terrain_type: str = "plain"
    is_walkable: bool = True
    territory: Optional[Any] = None
    property_node: Optional[Any] = None
    building_node: Optional[Any] = None


@dataclass
class _StandaloneTerritory:
    id: str
    name: str
    owner_id: Optional[str] = None
    bounding_box: Tuple[int, int, int, int] = (1, 1, 22, 22)


@dataclass
class _StandaloneProperty:
    id: str
    name: str
    owner_id: Optional[str] = "TransAlfa"
    coordinates: List[List[int]] = field(default_factory=list)


@dataclass
class _StandaloneBuilding:
    id: str
    name: str
    building_type: str
    owner_id: str
    anchor_x: int
    anchor_y: int


@dataclass
class _StandaloneWorker:
    id: str
    name: str
    role: str
    grid_x: int
    grid_y: int
    state: str = "idle"
    hp: float = 100.0


@dataclass
class _StandaloneVehicle:
    id: str
    code: str
    name: str
    medium: str
    x: float
    y: float
    status: str = "IDLE"
    max_weight: float = 20.0
    max_volume: float = 30.0
    max_slots: int = 2
    tags: List[str] = field(default_factory=lambda: ["solido"])


class StandaloneWorldMap:
    """Grid autoritativo leve usado quando a espinha dorsal SD-Sync sobe isolada."""

    def __init__(self, width: int = 24, height: int = 24) -> None:
        self.width = width
        self.height = height
        self.grid: List[List[_StandaloneTile]] = [
            [_StandaloneTile() for _ in range(height)] for _ in range(width)
        ]
        self.territories: Dict[str, _StandaloneTerritory] = {}
        self.properties: Dict[str, _StandaloneProperty] = {}
        self.buildings: Dict[str, _StandaloneBuilding] = {}
        self.workers: List[_StandaloneWorker] = []
        self.vehicles: List[_StandaloneVehicle] = []
        self._seed_default_world()

    def _seed_default_world(self) -> None:
        hubs = [(3, 8), (10, 12), (18, 17), (20, 5)]
        terr = _StandaloneTerritory(
            id="terr_cidade_a",
            name="Cidade A (Jurisdição Metropolitana)",
            owner_id="CidadeA",
            bounding_box=(1, 1, 22, 22),
        )
        self.territories[terr.id] = terr

        for x in range(self.width):
            for y in range(self.height):
                tile = self.grid[x][y]
                if 1 <= x <= 22 and 1 <= y <= 22:
                    tile.territory = terr
                if (x, y) in hubs:
                    tile.terrain_type = "hub"
                elif (x >= 17 and y >= 17) or (x >= 19 and 4 <= y <= 18):
                    tile.terrain_type = "water"
                    tile.is_walkable = False
                elif abs((y - 8) - ((x - 3) * 4) / 7) <= 0.65 and 3 <= x <= 10:
                    tile.terrain_type = "road"
                elif abs((y - 12) - ((x - 10) * 5) / 8) <= 0.65 and 10 <= x <= 18:
                    tile.terrain_type = "rail"
                elif (x + y) % 7 == 0 and x < 16:
                    tile.terrain_type = "forest"

        prop = _StandaloneProperty(
            id="prop_vale_01",
            name="Distrito Industrial Vale",
            owner_id="TransAlfa",
            coordinates=[[9, 11], [10, 11], [11, 11], [9, 12], [11, 12], [9, 13], [10, 13]],
        )
        self.properties[prop.id] = prop
        for px, py in prop.coordinates:
            self.grid[px][py].property_node = prop

        initial_buildings = [
            _StandaloneBuilding("bld_arm_1", "Armazém Central", "Armazem", "TransAlfa", 9, 11),
            _StandaloneBuilding("bld_fab_1", "Fábrica Vale", "Fabrica", "TransAlfa", 11, 11),
            _StandaloneBuilding("bld_esc_1", "Escola Politécnica", "Escola", "TransAlfa", 9, 13),
        ]
        for bld in initial_buildings:
            self.buildings[bld.id] = bld
            self.grid[bld.anchor_x][bld.anchor_y].building_node = bld

        self.workers = [
            _StandaloneWorker("u_eng", "Eng. Marina", "Engenheira Chefe", 10, 11),
            _StandaloneWorker("u_sec", "Cap. Vargas", "Segurança Patrimonial", 12, 13),
        ]
        self.vehicles = [
            _StandaloneVehicle("v_cam", "T-1", "Caminhão T-1", "ROAD", 3, 8, tags=["solido", "granel"]),
            _StandaloneVehicle("v_trem", "L-9", "Locomotiva L-9", "RAIL", 10, 12, tags=["solido"]),
            _StandaloneVehicle("v_nav", "N-4", "Navio N-4", "WATER", 18, 17, tags=["solido", "granel", "refrigerado"]),
            _StandaloneVehicle("v_air", "A-7", "Cargueiro A-7", "AIR", 10, 12, tags=["solido", "refrigerado"]),
        ]

    def build_world_context(self) -> Dict[str, Any]:
        entities_by_id: Dict[str, Any] = {}
        for w in self.workers:
            entities_by_id[w.id] = w
        for v in self.vehicles:
            entities_by_id[v.id] = v
        return {
            "workers": self.workers,
            "vehicles": self.vehicles,
            "entities_by_id": entities_by_id,
            "territories_by_id": self.territories,
            "properties_by_id": self.properties,
            "territory_node": self.territories.get("terr_cidade_a"),
            "moving_entities": {},
            "pending_deltas": [],
        }


# ==============================================================================
# 5. GERENCIADOR DE CONEXÕES WEBSOCKET (SD-SYNC HUB)
# ==============================================================================

@dataclass
class ConnectedClient:
    """Representa uma sessão WebSocket ativa e sua janela de interesse espacial."""
    client_id: str
    websocket: Any
    viewport: Optional[ClientViewport] = None
    last_seen: float = field(default_factory=time.time)


class SDSyncHub:
    """Gerencia sessões WebSocket, roteamento por viewport e envio de pacotes SD-Sync."""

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


# ==============================================================================
# 6. MOTOR DE SIMULAÇÃO EM TEMPO REAL (TICK ENGINE)
# ==============================================================================

TickCallback = Callable[[int, float, List[StateDelta]], Any]


class TickEngine:
    """
    Loop autoritativo em frequência fixa (asyncio) que processa intenções discretas,
    avança os subsistemas do domínio e despacha deltas via SDSyncHub.
    """

    def __init__(
        self,
        hub: SDSyncHub,
        chunk_extractor: MapChunkExtractor,
        intent_router: IntentRouter,
        config: Optional[NetworkConfig] = None,
        world_context: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.hub = hub
        self.chunk_extractor = chunk_extractor
        self.intent_router = intent_router
        self.config = config or NetworkConfig.from_env()
        self.world_context: Dict[str, Any] = world_context if world_context is not None else {}
        self.world_context.setdefault("pending_deltas", [])

        self._intent_queue: asyncio.Queue[ClientIntent] = asyncio.Queue()
        self._tick_hooks: List[TickCallback] = []
        self._running: bool = False
        self._task: Optional[asyncio.Task[None]] = None
        self.current_tick: int = 0
        self.last_tick_duration_ms: float = 0.0

    @property
    def tick_interval_sec(self) -> float:
        """Intervalo fixo entre ticks de simulação do servidor definido no .env."""
        return self.config.tick_interval_sec

    def register_tick_hook(self, hook: TickCallback) -> None:
        """Registra callbacks de simulação (ex: WorkerPool, Factories, Logistics, Education)."""
        self._tick_hooks.append(hook)

    def push_delta(self, delta: StateDelta) -> None:
        """Permite que listeners do EventDispatcher injetem deltas para o próximo broadcast."""
        self.world_context["pending_deltas"].append(delta)

    async def handle_raw_message(self, client_id: str, raw_payload: str) -> None:
        """Interpreta mensagens JSON recebidas do cliente via WebSocket."""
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

            viewport, chunk_payload = self.chunk_extractor.validate_and_slice(
                x_start=x_start,
                y_start=y_start,
                width=width,
                height=height,
                world_entities=self.world_context,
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
        """Executa um único tick autoritativo da simulação."""
        t0 = time.perf_counter()
        self.current_tick += 1

        # 1. Processa fila de intenções discretas recebidas dos clientes
        processed = 0
        while not self._intent_queue.empty() and processed < self.config.max_intents_per_tick:
            intent = self._intent_queue.get_nowait()
            processed += 1
            try:
                result = self.intent_router.execute(intent, self.world_context)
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

        # 2. Avança entidades em deslocamento contínuo (1 célula por tick, sem spam de rede)
        deltas: List[StateDelta] = self.world_context["pending_deltas"]
        moving_entities: Dict[str, Dict[str, Any]] = self.world_context.get("moving_entities", {})
        completed_moves: List[str] = []

        for unit_id, move_entry in list(moving_entities.items()):
            unit = move_entry["unit"]
            path: List[Tuple[int, int]] = move_entry["path"]
            if not path:
                completed_moves.append(unit_id)
                continue

            next_x, next_y = path.pop(0)
            if hasattr(unit, "grid_x"):
                unit.grid_x = next_x
                unit.grid_y = next_y
            else:
                unit.x = next_x
                unit.y = next_y

            if not path:
                completed_moves.append(unit_id)
                if hasattr(unit, "state"):
                    unit.state = "idle"
                if hasattr(unit, "status"):
                    unit.status = "IDLE"
                deltas.append(
                    StateDelta(
                        category="UNIT_MOVED",
                        entity_id=unit_id,
                        changes={
                            "x": next_x,
                            "y": next_y,
                            "actor_id": move_entry.get("actor_id"),
                            "state": "idle",
                        },
                        x=next_x,
                        y=next_y,
                    )
                )

        for unit_id in completed_moves:
            moving_entities.pop(unit_id, None)

        # 3. Executa hooks dos subsistemas (trabalhadores, produção, logística, ensino)
        dt = self.tick_interval_sec
        for hook in self._tick_hooks:
            res = hook(self.current_tick, dt, deltas)
            if inspect.isawaitable(res):
                await res

        # 4. Coleta e limpa os deltas gerados neste tick e transmite aos clientes interessados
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


# ==============================================================================
# 7. SERVICE PROVIDER & INTEGRAÇÃO FASTAPI
# ==============================================================================




def create_websocket_router(tick_engine: TickEngine) -> Any:
    """Cria o APIRouter FastAPI para o endpoint /ws/sync/{client_id}."""
    from fastapi import APIRouter, WebSocket, WebSocketDisconnect

    router = APIRouter()

    @router.websocket("/ws/sync/{client_id}")
    async def ws_sync_endpoint(websocket: WebSocket, client_id: str) -> None:
        await tick_engine.hub.connect(client_id, websocket)
        try:
            while True:
                raw_message = await websocket.receive_text()
                await tick_engine.handle_raw_message(client_id, raw_message)
        except WebSocketDisconnect:
            await tick_engine.hub.disconnect(client_id)

    return router