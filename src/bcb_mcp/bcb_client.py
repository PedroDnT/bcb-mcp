"""Async clients for the BCB endpoints used by bcb-mcp.

1. SGS Data API (JSON):      https://api.bcb.gov.br/dados/serie/bcdata.sgs.{id}/dados
2. SGS Catalog API (OData):  https://www3.bcb.gov.br/sgspub/rest/odata/Series
3. Olinda Focus API (OData): https://olinda.bcb.gov.br/olinda/servico/Expectativas/versao/v1/odata

All are public and unauthenticated, but the SGS data API caps a single request at
about ten years of daily data, so long spans are fetched in chunks.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import logging
import time
import urllib.parse
from typing import Any

import httpx

from .config import (
    HTTP_TIMEOUT_SECONDS,
    MAX_CONCURRENCY,
    MAX_DAYS_PER_REQUEST,
    MAX_RETRIES,
    MIN_REQUEST_INTERVAL,
    OLINDA_EXPECTATIVAS_URL,
    SGS_DATA_URL,
    SGS_ODATA_URL,
    USER_AGENT,
)

_SGS_FREQUENCY_MAP: dict[str, str] = {
    "diária": "Daily",
    "semanal": "Weekly",
    "mensal": "Monthly",
    "trimestral": "Quarterly",
    "anual": "Annual",
    "decendial": "Ten-day",
    "quinzenal": "Biweekly",
    "semestral": "Semiannual",
}

FOCUS_ENDPOINTS: dict[str, str] = {
    "annual": "ExpectativasMercadoAnuais",
    "monthly": "ExpectativaMercadoMensais",
    "quarterly": "ExpectativasMercadoTrimestrais",
    "inflation_12m": "ExpectativasMercadoInflacao12Meses",
    "selic_meetings": "ExpectativasMercadoSelic",
}

logger = logging.getLogger("bcb_mcp.client")

DATE_FMT_BCB = "%d/%m/%Y"


class BCBError(RuntimeError):
    """Raised when the BCB API returns an unrecoverable error."""


class SeriesNotFound(BCBError):
    """Raised when the SGS id does not exist or has no data in the range."""


class NoValuesInRange(SeriesNotFound):
    """Raised when the data API answers 404 "Value(s) not found" for a date range.

    The id is valid, but the series has no observation in that range (for example
    a chunk that ends before the series starts). Callers can treat it as empty.
    """


# The data API answers an unknown id with HTTP 200 and an HTML page after about
# 30 seconds. It is deterministic, so it is not retried.
_INVALID_REQUEST_MARKERS = ("Requisição inválida", "Requisi&ccedil;&atilde;o Inv&aacute;lida")


def parse_bcb_date(text: str) -> dt.date:
    """Parse the dd/mm/yyyy dates returned by the data API."""
    return dt.datetime.strptime(text.strip(), DATE_FMT_BCB).date()


def split_date_range(
    first_date: dt.date, last_date: dt.date, max_days: int = MAX_DAYS_PER_REQUEST
) -> list[tuple[dt.date, dt.date]]:
    """Split a range into chunks that the BCB API accepts."""
    if last_date < first_date:
        raise ValueError("last_date must be >= first_date")
    chunks: list[tuple[dt.date, dt.date]] = []
    start = first_date
    while start <= last_date:
        end = min(start + dt.timedelta(days=max_days), last_date)
        chunks.append((start, end))
        start = end + dt.timedelta(days=1)
    return chunks


class _RateLimiter:
    """Serialises requests so we never hammer the BCB servers."""

    def __init__(self, min_interval: float) -> None:
        self._min_interval = max(0.0, min_interval)
        self._lock = asyncio.Lock()
        self._last_call = 0.0

    async def wait(self) -> None:
        if self._min_interval <= 0:
            return
        async with self._lock:
            elapsed = time.monotonic() - self._last_call
            delay = self._min_interval - elapsed
            if delay > 0:
                await asyncio.sleep(delay)
            self._last_call = time.monotonic()


class BCBClient:
    """Thin async wrapper around the BCB SGS endpoints."""

    def __init__(
        self,
        *,
        timeout: float = HTTP_TIMEOUT_SECONDS,
        max_retries: int = MAX_RETRIES,
        min_interval: float = MIN_REQUEST_INTERVAL,
        max_concurrency: int = MAX_CONCURRENCY,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.max_retries = max(1, max_retries)
        self._limiter = _RateLimiter(min_interval)
        self._semaphore = asyncio.Semaphore(max(1, max_concurrency))
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            timeout=timeout,
            follow_redirects=True,
            headers={"User-Agent": USER_AGENT, "Accept": "application/json, text/html"},
            limits=httpx.Limits(max_connections=max_concurrency + 2),
        )

    async def close(self) -> None:
        if self._owns_client and not self._client.is_closed:
            await self._client.aclose()

    async def __aenter__(self) -> BCBClient:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    # -- data API ------------------------------------------------------------
    async def fetch_series_range(
        self, series_id: int, first_date: dt.date, last_date: dt.date
    ) -> list[tuple[dt.date, float | None]]:
        """Download one chunk of a series (no chunking logic here)."""
        url = SGS_DATA_URL.format(series_id=series_id)
        params = {
            "formato": "json",
            "dataInicial": first_date.strftime(DATE_FMT_BCB),
            "dataFinal": last_date.strftime(DATE_FMT_BCB),
        }
        try:
            payload = await self._get_json(url, params)
        except NoValuesInRange:
            return []
        if isinstance(payload, dict):
            message = payload.get("error") or payload.get("message") or str(payload)
            raise BCBError(f"SGS {series_id}: {message}")
        if not isinstance(payload, list):
            raise BCBError(f"SGS {series_id}: unexpected response {type(payload).__name__}")

        # Period series (TR 226, TBF 253) give each value for a period from
        # `data` to `dataFim`. BCB moves periods whose start day does not exist
        # (e.g. 31 June) to the 1st of the next month, so one date can hold 2-4
        # values. Keep the standard one-month period: the one that ends last.
        best: dict[dt.date, tuple[dt.date | None, float | None]] = {}
        dropped = 0
        for item in payload:
            if not isinstance(item, dict) or "data" not in item:
                continue
            raw_value = str(item.get("valor", "")).strip()
            value: float | None
            try:
                value = float(raw_value.replace(",", ".")) if raw_value not in ("", "-") else None
            except ValueError:
                value = None
            ref_date = parse_bcb_date(str(item["data"]))
            raw_end = item.get("dataFim")
            end = parse_bcb_date(str(raw_end)) if raw_end else None
            if ref_date in best:
                dropped += 1
                kept_end = best[ref_date][0]
                if kept_end is not None and (end is None or end <= kept_end):
                    continue
            best[ref_date] = (end, value)
        if dropped:
            logger.info(
                "SGS %s: kept the period that ends last for %d date(s) with several periods",
                series_id,
                dropped,
            )
        return [(ref_date, value) for ref_date, (_end, value) in sorted(best.items())]

    async def fetch_series(
        self, series_id: int, first_date: dt.date, last_date: dt.date
    ) -> list[tuple[dt.date, float | None]]:
        """Download a series, splitting long spans into API-friendly chunks."""
        chunks = split_date_range(first_date, last_date)
        chunk_results = await asyncio.gather(
            *(self.fetch_series_range(series_id, start, end) for start, end in chunks)
        )
        collected: dict[dt.date, float | None] = {}
        for rows in chunk_results:
            for ref_date, value in rows:
                collected[ref_date] = value
        return sorted(collected.items())

    async def _get_json(self, url: str, params: dict[str, Any] | None = None) -> Any:
        last_error: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                await self._limiter.wait()
                async with self._semaphore:
                    response = await self._client.get(url, params=params)
                if response.status_code == 404:
                    if "Value(s) not found" in response.text:
                        raise NoValuesInRange(f"no values in range for {url}")
                    raise SeriesNotFound(f"BCB returned 404 for {url}")
                if response.status_code == 429 or response.status_code >= 500:
                    raise BCBError(f"HTTP {response.status_code} from BCB")
                response.raise_for_status()
                try:
                    return response.json()
                except ValueError:
                    if any(marker in response.text for marker in _INVALID_REQUEST_MARKERS):
                        raise SeriesNotFound(
                            f"BCB rejected the request as invalid (unknown series id?): {url}"
                        ) from None
                    text = response.text[:200]
                    raise BCBError(f"BCB returned non-JSON payload: {text!r}") from None
            except SeriesNotFound:
                raise
            except (httpx.HTTPError, BCBError) as exc:
                last_error = exc
                if attempt >= self.max_retries:
                    break
                wait = 2.0**attempt
                logger.warning("request failed (%s); retrying in %.1fs", exc, wait)
                await asyncio.sleep(wait)
        raise BCBError(f"failed to fetch {url}: {last_error}")

    # -- Olinda Focus market expectations (OData) ----------------------------
    async def fetch_focus_expectations(
        self,
        *,
        horizon: str = "annual",
        indicator: str | None = None,
        first_date: dt.date | None = None,
        last_date: dt.date | None = None,
        reference_period: str | None = None,
        base_calculo: int = 0,
        smoothed: str | None = None,
        top: int = 500,
    ) -> list[dict[str, Any]]:
        """Query the BCB Olinda OData API for Boletim Focus market expectations."""
        entity = FOCUS_ENDPOINTS.get(horizon)
        if entity is None:
            raise ValueError(
                f"Unknown Focus horizon {horizon!r}; expected one of {sorted(FOCUS_ENDPOINTS)}."
            )

        filters: list[str] = []
        if indicator:
            escaped = indicator.replace("'", "''")
            filters.append(f"Indicador eq '{escaped}'")
        if first_date:
            filters.append(f"Data ge '{first_date.isoformat()}'")
        if last_date:
            filters.append(f"Data le '{last_date.isoformat()}'")
        if reference_period:
            escaped_ref = reference_period.replace("'", "''")
            field = "Reuniao" if horizon == "selic_meetings" else "DataReferencia"
            if horizon != "inflation_12m":
                filters.append(f"{field} eq '{escaped_ref}'")
        if horizon == "inflation_12m" and smoothed in ("S", "N"):
            filters.append(f"Suavizada eq '{smoothed}'")
        if base_calculo in (0, 1):
            filters.append(f"baseCalculo eq {int(base_calculo)}")

        query_parts: list[tuple[str, str]] = [
            ("$format", "json"),
            ("$orderby", "Data desc"),
            ("$top", str(max(1, min(int(top), 5000)))),
        ]
        if filters:
            query_parts.append(("$filter", " and ".join(filters)))

        # Olinda OData rejects '+' for spaces in $orderby/$filter; use %20.
        encoded = urllib.parse.urlencode(query_parts, quote_via=urllib.parse.quote)
        url = f"{OLINDA_EXPECTATIVAS_URL}/{entity}?{encoded}"
        payload = await self._get_json(url)
        if not isinstance(payload, dict) or not isinstance(payload.get("value"), list):
            raise BCBError(f"Olinda {entity}: unexpected response payload")
        return payload["value"]

    # -- catalog search (SGS OData v4) ---------------------------------------
    async def search_catalog(self, text: str, max_results: int = 50) -> list[dict[str, Any]]:
        """Search the official BCB-SGS catalog via the SGS OData v4 Series endpoint.

        Catalog series names are in Portuguese. A numeric query matches ``Codigo``
        directly; text queries require every whitespace-separated token to appear
        in ``Nome`` (case-insensitive, accent-sensitive on BCB's side).
        """
        cleaned = text.strip()
        if not cleaned:
            return []

        if cleaned.isdigit():
            filter_expr = f"Codigo eq {int(cleaned)}"
        else:
            tokens = [tok.lower().replace("'", "''") for tok in cleaned.split() if tok]
            if not tokens:
                return []
            filter_expr = " and ".join(f"contains(tolower(Nome),'{tok}')" for tok in tokens)

        safe_top = max(1, min(int(max_results), 500))
        query_parts: list[tuple[str, str]] = [
            ("$format", "json"),
            ("$filter", filter_expr),
            ("$orderby", "Situacao asc,Codigo asc"),
            ("$top", str(safe_top)),
        ]
        # Encode spaces as %20 (OData servers reject '+' in $filter/$orderby).
        encoded = urllib.parse.urlencode(query_parts, quote_via=urllib.parse.quote)
        url = f"{SGS_ODATA_URL}/Series?{encoded}"

        payload = await self._get_json(url)
        if not isinstance(payload, dict) or not isinstance(payload.get("value"), list):
            raise BCBError("SGS OData Series: unexpected response payload")

        rows: list[dict[str, Any]] = []
        seen: set[int] = set()
        for item in payload["value"]:
            if not isinstance(item, dict) or item.get("Codigo") is None:
                continue
            series_id = int(item["Codigo"])
            if series_id in seen:
                continue
            seen.add(series_id)
            raw_freq = str(item.get("Periodicidade") or "").strip()
            frequency = _SGS_FREQUENCY_MAP.get(raw_freq.lower(), raw_freq)
            last_val = item.get("DataUltimoValor")
            rows.append(
                {
                    "id": series_id,
                    "name": " ".join(str(item.get("Nome") or "").split()),
                    "unit": "",
                    "frequency": frequency,
                    "status": str(item.get("Situacao") or "").strip(),
                    "first_date": "",
                    "last_date": str(last_val) if last_val else "",
                    "source": "",
                }
            )
        return rows[:safe_top]
