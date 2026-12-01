"""Check that the installed application can serve its framework metadata."""

from fastapi.testclient import TestClient

from imhear_market_data.main import app


def test_openapi_is_available_without_external_services():
    with TestClient(app) as client:
        response = client.get("/openapi.json")
    assert response.status_code == 200
    assert response.json()["info"]["title"] == "imhear-market-data"
    assert response.json()["paths"] == {}
