from __future__ import annotations
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from jpynetwork.ports import RegistryIntentDispatcher
from jpynetwork.protocol import (
    ClientIntent,
    ClientViewport,
    IntentAction,
    StateDelta,
)

BUILDING_COSTS = {
    "Armazem": 600,
    "Fabrica": 1200,
    "Escola": 1000,
    "Estacao": 1500,
    "Quartel": 1400,
}

EQUIPMENT_SPECS = {
    "graneleiro": {"tag": "granel", "weight": 20, "volume": 30, "slots": 1},
    "frigo": {"tag": "refrigerado", "weight": 4, "volume": 8, "slots": 0},
    "blindagem": {"tag": "militar", "weight": 10, "volume": 12, "slots": 0},
}

CARGO_SPECS = {
    "containers": {"weight": 8, "volume": 16, "slots": 1, "tag": "solido", "value": 1400},
    "minerio": {"weight": 12, "volume": 18, "slots": 2, "tag": "granel", "value": 1800},
    "vacinas": {"weight": 5, "volume": 8, "slots": 1, "tag": "refrigerado", "value": 2400},
    "armamentos": {"weight": 18, "volume": 28, "slots": 2, "tag": "militar", "value": 3200},
}


@dataclass
class IsometricWorldState:
    grid_size: int = 24
    corp_balance: int = 15000
    gov_treasury: int = 50000
    buildings: List[Dict[str, Any]] = field(default_factory=lambda: [
        {"id": "bld_arm_1", "type": "Armazem", "owner_id": "TransAlfa", "anchor_x": 9, "anchor_y": 11},
        {"id": "bld_fab_1", "type": "Fabrica", "owner_id": "TransAlfa", "anchor_x": 11, "anchor_y": 11},
        {"id": "bld_esc_1", "type": "Escola", "owner_id": "TransAlfa", "anchor_x": 9, "anchor_y": 13},
    ])
    properties: List[Dict[str, Any]] = field(default_factory=lambda: [
        {"id": "prop_vale_01", "owner_id": "TransAlfa", "coordinates": [[9, 11], [10, 11], [11, 11], [9, 12], [11, 12], [9, 13], [10, 13]]}
    ])
    units: Dict[str, Dict[str, Any]] = field(default_factory=lambda: {
        "u_eng": {"id": "u_eng", "name": "Eng. Marina", "role": "Engenheira Chefe", "x": 10, "y": 11, "hp": 100, "path": []},
        "u_sec": {"id": "u_sec", "name": "Cap. Vargas", "role": "Segurança Patrimonial", "x": 12, "y": 13, "hp": 100, "path": []},
    })
    vehicles: Dict[str, Dict[str, Any]] = field(default_factory=lambda: {
        "v_cam": {"id": "v_cam", "name": "Caminhão T-1", "medium": "ROAD", "x": 3, "y": 8, "status": "IDLE", "max_weight": 14, "max_volume": 22, "max_slots": 2, "tags": ["solido", "granel"], "path": []},
        "v_trem": {"id": "v_trem", "name": "Locomotiva L-9", "medium": "RAIL", "x": 10, "y": 12, "status": "IDLE", "max_weight": 25, "max_volume": 40, "max_slots": 3, "tags": ["solido"], "path": []},
        "v_nav": {"id": "v_nav", "name": "Navio N-4", "medium": "WATER", "x": 18, "y": 17, "status": "IDLE", "max_weight": 60, "max_volume": 90, "max_slots": 6, "tags": ["solido", "granel", "refrigerado"], "path": []},
        "v_air": {"id": "v_air", "name": "Cargueiro A-7", "medium": "AIR", "x": 10, "y": 12, "status": "IDLE", "max_weight": 10, "max_volume": 16, "max_slots": 2, "tags": ["solido", "refrigerado"], "path": []},
    })
    routes: Dict[str, List[Tuple[str, int, int]]] = field(default_factory=lambda: {
        "r_mineral": [("v_cam", 10, 12), ("v_trem", 18, 17)],
        "r_maritimo": [("v_nav", 20, 5)],
        "r_aereo": [("v_air", 20, 5)],
    })
    active_shipments: List[Dict[str, Any]] = field(default_factory=list)

    def find_movable(self, entity_id: str) -> Optional[Dict[str, Any]]:
        return self.units.get(entity_id) or self.vehicles.get(entity_id)


class IsometricChunkProvider:
    """Responde ao REQUEST_CHUNK inicial no formato esperado por applyChunkData()."""

    def __init__(self, world: IsometricWorldState) -> None:
        self.world = world

    def get_chunk(
        self,
        viewport: ClientViewport,
        context: Dict[str, Any],
    ) -> Dict[str, Any]:
        return {
            "buildings": [
                b for b in self.world.buildings
                if viewport.contains(b["anchor_x"], b["anchor_y"])
            ],
            "workers": [
                {k: v for k, v in u.items() if k != "path"}
                for u in self.world.units.values()
                if viewport.contains(int(u["x"]), int(u["y"]))
            ],
            "vehicles": [
                {"id": v["id"], "x": v["x"], "y": v["y"], "status": v["status"]}
                for v in self.world.vehicles.values()
                if viewport.contains(int(v["x"]), int(v["y"]))
            ],
        }


class IsometricSimulationHook:
    """Avança unidades/veículos a cada tick e injeta deltas na lista `deltas`."""

    def __init__(self, world: IsometricWorldState) -> None:
        self.world = world

    def __call__(
        self,
        tick: int,
        dt: float,
        deltas: List[StateDelta],
    ) -> None:
        # 1. Avança entidades movidas manualmente (MOVE)
        all_movables = list(self.world.units.values()) + list(self.world.vehicles.values())
        for ent in all_movables:
            path = ent.get("path") or []
            if path:
                nx, ny = path.pop(0)
                ent["x"] = nx
                ent["y"] = ny
                is_done = len(path) == 0
                if is_done and ent.get("status") == "MOVING":
                    ent["status"] = "IDLE"
                deltas.append(
                    StateDelta(
                        category="UNIT_MOVED",
                        entity_id=ent["id"],
                        changes={"x": nx, "y": ny, "state": "idle" if is_done else "moving"},
                        x=nx,
                        y=ny,
                    )
                )

        # 2. Avança remessas multimodais (DISPATCH_SHIPMENT)
        for shp in list(self.world.active_shipments):
            legs = shp["legs"]
            idx = shp["leg_idx"]
            if idx >= len(legs):
                continue
            veh_id, dest_x, dest_y = legs[idx]
            veh = self.world.vehicles[veh_id]
            vx, vy = int(veh["x"]), int(veh["y"])

            if (vx, vy) != (dest_x, dest_y):
                step_x = vx + (1 if dest_x > vx else -1 if dest_x < vx else 0)
                step_y = vy + (1 if dest_y > vy else -1 if dest_y < vy else 0)
                veh["x"], veh["y"] = step_x, step_y
                deltas.append(
                    StateDelta(
                        category="UNIT_MOVED",
                        entity_id=veh_id,
                        changes={"x": step_x, "y": step_y, "state": "moving"},
                        x=step_x,
                        y=step_y,
                    )
                )
            else:
                veh["status"] = "IDLE"
                shp["leg_idx"] += 1
                if shp["leg_idx"] < len(legs):
                    next_veh_id = legs[shp["leg_idx"]][0]
                    self.world.vehicles[next_veh_id]["status"] = "IN_TRANSIT"
                else:
                    self.world.corp_balance += shp["revenue"]
                    self.world.active_shipments.remove(shp)


def build_isometric_dispatcher(world: IsometricWorldState) -> RegistryIntentDispatcher:
    dispatcher = RegistryIntentDispatcher()

    def handle_move(intent: ClientIntent, ctx: Dict[str, Any]) -> Dict[str, Any]:
        unit_id = str(intent.payload["unit_id"])
        ent = world.find_movable(unit_id)
        if not ent:
            raise ValueError(f"Entidade '{unit_id}' não encontrada.")
        if ent.get("status") not in (None, "IDLE", "MOVING"):
            raise ValueError(f"{ent['name']} ocupado ({ent['status']}).")

        tx = int(intent.payload["target_x"])
        ty = int(intent.payload["target_y"])
        if not (0 <= tx < world.grid_size and 0 <= ty < world.grid_size):
            raise ValueError("Coordenada fora do mapa.")

        raw_path = intent.payload.get("path") or [[tx, ty]]
        ent["path"] = [(int(px), int(py)) for px, py in raw_path]
        if "status" in ent:
            ent["status"] = "MOVING"
        return {"unit_id": unit_id, "x": tx, "y": ty}

    def handle_build(intent: ClientIntent, ctx: Dict[str, Any]) -> Dict[str, Any]:
        b_type = str(intent.payload.get("building_type", "Armazem"))
        ax = int(intent.payload["anchor_x"])
        ay = int(intent.payload["anchor_y"])
        b_id = str(intent.payload.get("building_id") or f"bld_{ax}_{ay}")
        cost = BUILDING_COSTS.get(b_type, 600)

        if any(b["anchor_x"] == ax and b["anchor_y"] == ay for b in world.buildings):
            raise ValueError(f"Tile ({ax}, {ay}) já possui edificação.")
        if world.corp_balance < cost:
            raise ValueError(f"Saldo insuficiente ({cost} Ouro necessários).")

        world.corp_balance -= cost
        bld = {
            "id": b_id,
            "type": b_type,
            "owner_id": intent.actor_id,
            "anchor_x": ax,
            "anchor_y": ay,
        }
        world.buildings.append(bld)
        ctx.setdefault("pending_deltas", []).append(
            StateDelta(
                category="BUILDING_CREATED",
                entity_id=b_id,
                changes=bld,
                x=ax,
                y=ay,
            )
        )
        return bld

    def handle_buy_land(intent: ClientIntent, ctx: Dict[str, Any]) -> Dict[str, Any]:
        prop_id = str(intent.payload["property_id"])
        coords = [[int(cx), int(cy)] for cx, cy in intent.payload.get("coordinates", [])]
        price = int(intent.payload.get("price", 400))

        if world.corp_balance < price:
            raise ValueError("Saldo insuficiente para aquisição de lote.")
        for cx, cy in coords:
            if any([cx, cy] in p["coordinates"] for p in world.properties):
                raise ValueError(f"Célula ({cx}, {cy}) já está registrada.")

        world.corp_balance -= price
        prop = {"id": prop_id, "owner_id": intent.actor_id, "coordinates": coords}
        world.properties.append(prop)
        first_x, first_y = coords[0] if coords else (0, 0)
        ctx.setdefault("pending_deltas", []).append(
            StateDelta(
                category="PROPERTY_CLAIMED",
                entity_id=prop_id,
                changes=prop,
                x=first_x,
                y=first_y,
            )
        )
        return prop

    def handle_equip(intent: ClientIntent, ctx: Dict[str, Any]) -> Dict[str, Any]:
        target_id = str(intent.payload["target_id"])
        eq_id = str(intent.payload["equipment_id"])
        veh = world.vehicles.get(target_id)
        spec = EQUIPMENT_SPECS.get(eq_id)
        if not veh or not spec:
            raise ValueError("Veículo ou equipamento inválido.")
        if spec["tag"] in veh["tags"]:
            raise ValueError(f"{veh['name']} já possui suporte a '{spec['tag']}'.")
        if world.corp_balance < 350:
            raise ValueError("Saldo insuficiente (350 Ouro).")

        world.corp_balance -= 350
        veh["tags"].append(spec["tag"])
        veh["max_weight"] += spec["weight"]
        veh["max_volume"] += spec["volume"]
        veh["max_slots"] += spec["slots"]
        return {"target_id": target_id, "equipment_id": eq_id}

    def handle_attack(intent: ClientIntent, ctx: Dict[str, Any]) -> Dict[str, Any]:
        defender_id = str(intent.payload["defender_id"])
        target = world.units.get(defender_id)
        if not target:
            raise ValueError("Alvo inválido para ataque.")

        target["hp"] = max(0, int(target["hp"]) - 20)
        ctx.setdefault("pending_deltas", []).append(
            StateDelta(
                category="COMBAT_RESOLVED",
                entity_id=defender_id,
                changes={"remaining_hp": target["hp"]},
                x=int(target["x"]),
                y=int(target["y"]),
            )
        )
        return {"defender_id": defender_id, "remaining_hp": target["hp"]}

    def handle_dispatch_shipment(intent: ClientIntent, ctx: Dict[str, Any]) -> Dict[str, Any]:
        route_id = str(intent.payload["route_id"])
        cargo_id = str(intent.payload["cargo_id"])
        legs = world.routes.get(route_id)
        cargo = CARGO_SPECS.get(cargo_id)
        if not legs or not cargo:
            raise ValueError("Rota ou carga inválida.")

        for veh_id, _, _ in legs:
            veh = world.vehicles[veh_id]
            if veh["status"] != "IDLE":
                raise ValueError(f"{veh['name']} já está em trânsito.")
            if cargo["tag"] not in veh["tags"]:
                raise ValueError(f"{veh['name']} não suporta carga '{cargo['tag']}'.")
            if cargo["weight"] > veh["max_weight"] or cargo["volume"] > veh["max_volume"]:
                raise ValueError(f"Capacidade de {veh['name']} excedida.")

        cost = 120 + round(cargo["value"] * 0.10)
        if world.corp_balance < cost:
            raise ValueError(f"Saldo insuficiente ({cost} Ouro).")

        world.corp_balance -= cost
        world.gov_treasury += cost
        first_veh_id = legs[0][0]
        world.vehicles[first_veh_id]["status"] = "IN_TRANSIT"
        world.active_shipments.append({
            "legs": list(legs),
            "leg_idx": 0,
            "revenue": cargo["value"],
        })
        return {"route_id": route_id, "cargo_id": cargo_id}

    dispatcher.register(IntentAction.MOVE, handle_move)
    dispatcher.register(IntentAction.BUILD, handle_build)
    dispatcher.register(IntentAction.BUY_LAND, handle_buy_land)
    dispatcher.register(IntentAction.EQUIP, handle_equip)
    dispatcher.register(IntentAction.ATTACK, handle_attack)
    dispatcher.register(IntentAction.DISPATCH_SHIPMENT, handle_dispatch_shipment)
    return dispatcher