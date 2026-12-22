"""
Configuração pura de infraestrutura de rede (SD-Sync).
Responsável apenas por carregar e validar parâmetros do ambiente (.env).
"""
from __future__ import annotations

import os
from dataclasses import dataclass


def load_dotenv_if_present(env_path: str = ".env") -> None:
    """Carrega variáveis de um arquivo .env local caso ainda não existam em os.environ."""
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
    """Parâmetros imutáveis da camada de rede e frequência de ticks."""
    max_chunk_width: int = 64
    max_chunk_height: int = 64
    tick_rate_hz: float = 10.0
    max_intents_per_tick: int = 256
    heartbeat_interval_sec: float = 15.0

    @classmethod
    def from_env(cls, env_path: str = ".env") -> NetworkConfig:
        load_dotenv_if_present(env_path)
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