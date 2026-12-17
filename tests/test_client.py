"""Tests for the BCB HTTP client (parsing, chunking, retries) without real network."""

from __future__ import annotations

import datetime as dt
import itertools

import httpx
import pytest
import respx

from bcb_mcp.bcb_client import (
    BCBClient,
    BCBError,
    SeriesNotFound,
    parse_bcb_date,
    split_date_range,
)

DATA_URL_RE = r"https://api\.bcb\.gov\.br/dados/serie/bcdata\.sgs\.(\d+)/dados"
SGS_ODATA_SERIES_RE = r"https://www3\.bcb\.gov\.br/sgspub/rest/odata/Series.*"


def test_parse_bcb_date() -> None:
    assert parse_bcb_date("09/11/2026") == dt.date(2026, 11, 9)


async def test_client_uses_configured_http_values() -> None:
    from bcb_mcp.config import HTTP_TIMEOUT_SECONDS, MAX_CONCURRENCY

    client = BCBClient()
    try:
        assert client._client.timeout.read == HTTP_TIMEOUT_SECONDS
        assert client._semaphore._value == MAX_CONCURRENCY
    finally:
        await client.close()


def test_split_date_range_short_span() -> None:
    chunks = split_date_range(dt.date(2024, 1, 1), dt.date(2024, 12, 31))
    assert chunks == [(dt.date(2024, 1, 1), dt.date(2024, 12, 31))]


def test_split_date_range_long_span() -> None:
    chunks = split_date_range(dt.date(1986, 1, 1), dt.date(2026, 1, 1))
    assert len(chunks) >= 4
    assert chunks[0][0] == dt.date(1986, 1, 1)
    assert chunks[-1][1] == dt.date(2026, 1, 1)
    for (_, end), (next_start, _) in itertools.pairwise(chunks):
        assert next_start == end + dt.timedelta(days=1)
        assert (end - next_start).days < 0


def test_split_date_range_rejects_inverted_range() -> None:
    with pytest.raises(ValueError):
        split_date_range(dt.date(2024, 1, 2), dt.date(2024, 1, 1))


@respx.mock
async def test_fetch_series_parses_values() -> None:
    respx.get(url__regex=DATA_URL_RE).mock(
        return_value=httpx.Response(
            200,
            json=[
                {"data": "02/01/2024", "valor": "0.043739"},
                {"data": "03/01/2024", "valor": ""},
            ],
        )
    )
    client = BCBClient(min_interval=0)
    try:
        rows = await client.fetch_series_range(11, dt.date(2024, 1, 1), dt.date(2024, 1, 5))
    finally:
        await client.close()
    assert rows == [(dt.date(2024, 1, 2), 0.043739), (dt.date(2024, 1, 3), None)]


@respx.mock
async def test_fetch_series_chunks_long_ranges() -> None:
    route = respx.get(url__regex=DATA_URL_RE).mock(
        return_value=httpx.Response(200, json=[{"data": "02/01/2024", "valor": "1.0"}])
    )
    client = BCBClient(min_interval=0)
    try:
        await client.fetch_series(11, dt.date(2000, 1, 1), dt.date(2024, 1, 1))
    finally:
        await client.close()
    assert route.call_count >= 3


@respx.mock
async def test_fetch_series_raises_on_api_error() -> None:
    respx.get(url__regex=DATA_URL_RE).mock(
        return_value=httpx.Response(200, json={"error": "endpoint not found!"})
    )
    client = BCBClient(min_interval=0, max_retries=1)
    try:
        with pytest.raises(BCBError, match="endpoint not found"):
            await client.fetch_series_range(999999, dt.date(2024, 1, 1), dt.date(2024, 2, 1))
    finally:
        await client.close()


@respx.mock
async def test_fetch_series_404_raises_series_not_found() -> None:
    respx.get(url__regex=DATA_URL_RE).mock(return_value=httpx.Response(404))
    client = BCBClient(min_interval=0, max_retries=1)
    try:
        with pytest.raises(SeriesNotFound):
            await client.fetch_series_range(123, dt.date(2024, 1, 1), dt.date(2024, 2, 1))
    finally:
        await client.close()


@respx.mock
async def test_fetch_series_404_value_not_found_is_empty_chunk() -> None:
    body = {"erro": {"statusCode": 404, "detail": "SGSNegocioException: Value(s) not found"}}
    route = respx.get(url__regex=DATA_URL_RE).mock(return_value=httpx.Response(404, json=body))
    client = BCBClient(min_interval=0, max_retries=3)
    try:
        rows = await client.fetch_series_range(24364, dt.date(1990, 1, 1), dt.date(1999, 12, 31))
    finally:
        await client.close()
    assert rows == []
    assert route.call_count == 1


@respx.mock
async def test_fetch_series_keeps_data_when_early_chunk_is_empty() -> None:
    empty = {"erro": {"statusCode": 404, "detail": "Value(s) not found"}}
    respx.get(url__regex=DATA_URL_RE).mock(
        side_effect=lambda request: (
            httpx.Response(404, json=empty)
            if request.url.params["dataInicial"].endswith("1990")
            else httpx.Response(200, json=[{"data": "01/01/2003", "valor": "1.5"}])
        )
    )
    client = BCBClient(min_interval=0, max_retries=1)
    try:
        rows = await client.fetch_series(24364, dt.date(1990, 1, 1), dt.date(2005, 1, 1))
    finally:
        await client.close()
    assert rows == [(dt.date(2003, 1, 1), 1.5)]


@respx.mock
async def test_fetch_series_invalid_request_html_is_not_retried() -> None:
    html = "<html><body>Requisição inválida!</body></html>"
    route = respx.get(url__regex=DATA_URL_RE).mock(
        return_value=httpx.Response(200, text=html, headers={"content-type": "text/html"})
    )
    client = BCBClient(min_interval=0, max_retries=3)
    try:
        with pytest.raises(SeriesNotFound):
            await client.fetch_series_range(999999, dt.date(2020, 1, 1), dt.date(2020, 12, 31))
    finally:
        await client.close()
    assert route.call_count == 1


@respx.mock
async def test_fetch_series_keeps_period_that_ends_last() -> None:
    # TR (226): 01/07/2026 has the "31 June" period (to 31/07) and the normal one.
    respx.get(url__regex=DATA_URL_RE).mock(
        return_value=httpx.Response(
            200,
            json=[
                {"data": "01/07/2026", "dataFim": "01/08/2026", "valor": "0.1729"},
                {"data": "01/07/2026", "dataFim": "31/07/2026", "valor": "0.1711"},
                {"data": "02/07/2026", "dataFim": "02/08/2026", "valor": "0.1710"},
            ],
        )
    )
    client = BCBClient(min_interval=0)
    try:
        rows = await client.fetch_series_range(226, dt.date(2026, 7, 1), dt.date(2026, 7, 2))
    finally:
        await client.close()
    assert rows == [(dt.date(2026, 7, 1), 0.1729), (dt.date(2026, 7, 2), 0.1710)]


@respx.mock
async def test_fetch_series_retries_server_errors() -> None:
    route = respx.get(url__regex=DATA_URL_RE)
    route.side_effect = [
        httpx.Response(500),
        httpx.Response(200, json=[{"data": "02/01/2024", "valor": "2.0"}]),
    ]
    client = BCBClient(min_interval=0, max_retries=2)
    try:
        rows = await client.fetch_series_range(11, dt.date(2024, 1, 1), dt.date(2024, 1, 5))
    finally:
        await client.close()
    assert rows == [(dt.date(2024, 1, 2), 2.0)]
    assert route.call_count == 2


@respx.mock
async def test_search_catalog_queries_sgs_odata_by_text() -> None:
    route = respx.get(url__regex=SGS_ODATA_SERIES_RE).mock(
        return_value=httpx.Response(
            200,
            json={
                "value": [
                    {
                        "Codigo": 11,
                        "Situacao": "Ativa",
                        "Nome": "Taxa   de juros - Selic",
                        "DataUltimoValor": "2026-12-14",
                        "Periodicidade": "Diária",
                    },
                    {
                        "Codigo": 4390,
                        "Situacao": "Ativa",
                        "Nome": "Taxa de juros - Selic acumulada no mês",
                        "DataUltimoValor": "2026-12-01",
                        "Periodicidade": "Mensal",
                    },
                ]
            },
        )
    )
    client = BCBClient(min_interval=0)
    try:
        rows = await client.search_catalog("Taxa Selic", max_results=10)
    finally:
        await client.close()

    assert [row["id"] for row in rows] == [11, 4390]
    assert rows[0]["name"] == "Taxa de juros - Selic"
    assert rows[0]["frequency"] == "Daily"
    assert rows[0]["status"] == "Ativa"
    assert rows[0]["last_date"] == "2026-12-14"
    assert rows[1]["frequency"] == "Monthly"

    sent_url = str(route.calls[0].request.url)
    assert "contains%28tolower%28Nome%29%2C%27taxa%27%29" in sent_url
    assert "contains%28tolower%28Nome%29%2C%27selic%27%29" in sent_url
    assert "Situacao%20asc" in sent_url
    assert "+" not in sent_url


@respx.mock
async def test_search_catalog_queries_sgs_odata_by_numeric_id() -> None:
    route = respx.get(url__regex=SGS_ODATA_SERIES_RE).mock(
        return_value=httpx.Response(
            200,
            json={
                "value": [
                    {
                        "Codigo": 432,
                        "Situacao": "Ativa",
                        "Nome": "Taxa de juros - Meta Selic definida pelo Copom",
                        "DataUltimoValor": "2027-01-27",
                        "Periodicidade": "Diária",
                    }
                ]
            },
        )
    )
    client = BCBClient(min_interval=0)
    try:
        rows = await client.search_catalog("432", max_results=5)
    finally:
        await client.close()

    assert len(rows) == 1
    assert rows[0]["id"] == 432
    assert "Codigo%20eq%20432" in str(route.calls[0].request.url)


async def test_search_catalog_empty_query_skips_http() -> None:
    client = BCBClient(min_interval=0)
    try:
        assert await client.search_catalog("   ") == []
    finally:
        await client.close()


@respx.mock
async def test_search_catalog_raises_on_unexpected_payload() -> None:
    respx.get(url__regex=SGS_ODATA_SERIES_RE).mock(
        return_value=httpx.Response(200, json={"unexpected": True})
    )
    client = BCBClient(min_interval=0, max_retries=1)
    try:
        with pytest.raises(BCBError, match="SGS OData Series"):
            await client.search_catalog("selic")
    finally:
        await client.close()


@respx.mock
async def test_fetch_focus_expectations_encodes_odata_with_percent20() -> None:
    route = respx.get(
        url__regex=r"https://olinda\.bcb\.gov\.br/olinda/servico/Expectativas/versao/v1/odata/ExpectativasMercadoAnuais.*"
    ).mock(
        return_value=httpx.Response(
            200,
            json={
                "value": [
                    {
                        "Indicador": "IPCA",
                        "Data": "2026-11-13",
                        "DataReferencia": "2026",
                        "Media": 4.5,
                        "Mediana": 4.45,
                        "DesvioPadrao": 0.2,
                        "Minimo": 4.0,
                        "Maximo": 5.1,
                        "numeroRespondentes": 120,
                        "baseCalculo": 0,
                    }
                ]
            },
        )
    )
    client = BCBClient(min_interval=0)
    try:
        rows = await client.fetch_focus_expectations(
            horizon="annual",
            indicator="IPCA",
            first_date=dt.date(2026, 11, 1),
            reference_period="2026",
        )
    finally:
        await client.close()

    assert len(rows) == 1
    assert rows[0]["Mediana"] == 4.45
    sent_url = str(route.calls[0].request.url)
    assert "Data%20desc" in sent_url
    assert "+" not in sent_url


async def test_fetch_focus_expectations_rejects_unknown_horizon() -> None:
    client = BCBClient(min_interval=0)
    try:
        with pytest.raises(ValueError, match="Unknown Focus horizon"):
            await client.fetch_focus_expectations(horizon="weekly")
    finally:
        await client.close()
