from fastapi.testclient import TestClient
from fastapi import FastAPI
app = FastAPI(title="vota-package-test")

client = TestClient(app)


def test_get_api_tags():
    response = client.get("/api/tags")
    assert response.status_code == 200
    data = response.json()
    assert "headers" in data
    assert "keywords" in data
    assert "scopes" in data
    assert isinstance(data["headers"], dict)
    assert isinstance(data["keywords"], dict)
    assert isinstance(data["scopes"], dict)


def test_get_index():
    response = client.get("/")
    assert response.status_code == 200
    assert "Estudos de Caso Geopolíticos" in response.text


def test_get_dictionary():
    response = client.get("/dictionary.html")
    assert response.status_code == 200
    assert "Dicionário de Palavras-Chave e Tabela de Tokens" in response.text
    assert "Visão Geral do Analisador Léxico (Lexer)" in response.text
