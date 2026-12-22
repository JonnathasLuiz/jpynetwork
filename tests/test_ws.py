"""
Script de diagnóstico automatizado para identificar a causa exata do
erro 403 Forbidden no handshake WebSocket (/ws/sync/{client_id}).

Como executar na raiz do projeto:
    PYTHONPATH=. python tests/diagnose_ws_403.py
"""

from __future__ import annotations

import importlib
import json
import sys
import traceback
from typing import Any, List, Tuple


def _check_ws_libraries() -> None:
    print("\n[1/5] Verificando bibliotecas ASGI/WebSocket instaladas...")
    for pkg in ("fastapi", "starlette", "uvicorn", "websockets", "wsproto"):
        try:
            mod = importlib.import_module(pkg)
            ver = getattr(mod, "__version__", "instalado")
            print(f"  - {pkg}: OK ({ver})")
        except ImportError:
            print(f"  - {pkg}: NÃO INSTALADO")


def _load_app() -> Any:
    print("\n[2/5] Importando 'web.app:app'...")
    try:
        module = importlib.import_module("web.app")
        app = getattr(module, "app", None)
        if app is None:
            print("  [ERRO] Módulo 'web.app' não expõe variável 'app'.")
            sys.exit(1)
        print(f"  - App carregado: {type(app).__name__} (title={getattr(app, 'title', '')!r})")
        return app
    except Exception:
        print("  [ERRO] Falha ao importar 'web.app':")
        traceback.print_exc()
        sys.exit(1)


def _inspect_routes(app: Any) -> None:
    print("\n[3/5] Inspecionando ordem das rotas registradas (app.routes)...")
    ws_index = -1
    root_mount_index = -1

    for idx, route in enumerate(getattr(app, "routes", [])):
        path = getattr(route, "path", repr(route))
        cls_name = type(route).__name__
        print(f"  #{idx}: {cls_name} -> path={path!r}")
        if "/ws/sync" in str(path):
            ws_index = idx
        if cls_name == "Mount" and path in ("", "/"):
            root_mount_index = idx

    if ws_index == -1:
        print("  [CAUSA PROVÁVEL A] Nenhuma rota '/ws/sync/{client_id}' encontrada em app.routes!")
    elif root_mount_index != -1 and root_mount_index < ws_index:
        print(
            f"  [CAUSA PROVÁVEL B] Mount('/') está na posição #{root_mount_index}, "
            f"ANTES da rota WebSocket (#{ws_index})! O StaticFiles intercepta antes do WS."
        )
    else:
        print("  - Ordem das rotas OK (WebSocket registrado antes de StaticFiles).")


def _inspect_middlewares(app: Any) -> None:
    print("\n[4/5] Inspecionando Middlewares (CORSMiddleware / TrustedHost / Auth)...")
    middlewares: List[Any] = getattr(app, "user_middleware", [])
    if not middlewares:
        print("  - Nenhum user_middleware registrado.")
        return

    for idx, mw in enumerate(middlewares):
        cls = getattr(mw, "cls", None)
        cls_name = getattr(cls, "__name__", repr(cls))
        kwargs = getattr(mw, "kwargs", getattr(mw, "options", {}))
        print(f"  #{idx}: {cls_name} -> {kwargs}")

        if cls_name == "CORSMiddleware":
            origins = kwargs.get("allow_origins", [])
            regex = kwargs.get("allow_origin_regex")
            creds = kwargs.get("allow_credentials", False)
            if "*" in origins and creds and not regex:
                print(
                    "  [CAUSA PROVÁVEL C] CORSMiddleware com allow_origins=['*'] + "
                    "allow_credentials=True sem allow_origin_regex! O Starlette rejeita "
                    "Origin: http://localhost:8000 com 403 Forbidden no WebSocket."
                )


def _test_websocket_handshake(app: Any) -> None:
    print("\n[5/5] Testando handshake WebSocket real via TestClient...")
    from fastapi.testclient import TestClient

    scenarios: List[Tuple[str, dict]] = [
        ("Sem header Origin", {}),
        ("Com Origin: http://localhost:8000", {"Origin": "http://localhost:8000"}),
        ("Com Origin: http://127.0.0.1:8000", {"Origin": "http://127.0.0.1:8000"}),
    ]

    with TestClient(app) as client:
        for label, headers in scenarios:
            try:
                with client.websocket_connect("/ws/sync/diag_client", headers=headers) as ws:
                    ws.send_text(json.dumps({"type": "PING", "client_time": 123}))
                    raw = ws.receive_text()
                    print(f"  - [{label}]: CONECTOU (101)! Resposta: {raw}")
            except Exception as exc:
                print(f"  - [{label}]: FALHOU -> {type(exc).__name__}: {exc}")


if __name__ == "__main__":
    print("=" * 72)
    print("DIAGNÓSTICO AUTOMATIZADO SD-SYNC WEBSOCKET (vota-package)")
    print("=" * 72)
    _check_ws_libraries()
    fastapi_app = _load_app()
    _inspect_routes(fastapi_app)
    _inspect_middlewares(fastapi_app)
    _test_websocket_handshake(fastapi_app)
    print("\n" + "=" * 72)
    print("Fim do diagnóstico. Cole a saída acima no chat!")
    print("=" * 72)