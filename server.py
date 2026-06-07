"""
CFTC Commitments of Traders MCP Connector (SRC-COT)
===================================================

A Model Context Protocol server that gives Claude CFTC Commitments of Traders
(COT) positioning from the CFTC's free Socrata open-data API. Serves SRC-COT for
two frameworks:

  * P2P -> "narrative crowding": when speculators are heavily one-sided, the
           consensus trade is partially priced in.
  * CSR -> "managed-money positioning" (Clock 4 / X4): when Managed Money piles
           long a commodity, the shortage has become consensus = trim signal.

Tools:
  * search_markets   -> resolve a commodity to exact CFTC market name(s)
  * cot_positioning  -> latest positioning for a market: category breakdown, the
                        key net (Managed Money for disaggregated, Non-Commercial
                        for legacy), net as % of open interest, a CROWDING read
                        (percentile + extreme over the window), and the net series
  * cot_change       -> week-over-week net-position change (the flow — is the
                        crowd still piling in, or unwinding?)

Reports:
  * "disaggregated" (default) -> Managed Money / Producer-Merchant / Swap Dealers /
    Other. Best for commodities (CSR). Dataset 72hh-3qpy.
  * "legacy" -> Non-Commercial / Commercial / Nonreportable. The classic spec read
    (P2P). Dataset 6dca-aqww.

Released weekly (Friday, for Tuesday's data). PIT_FULL (market + report_date,
append-only) -> backtestable, no archiver needed.

Data access: CFTC Socrata API is FREE, no key. An optional Socrata app token
(CFTC_APP_TOKEN) raises rate limits. Polite client (~3 req/s).

Transports: stdio (default) or streamable-http (MCP_TRANSPORT=http -> /mcp).
"""

from __future__ import annotations

import asyncio
import os
import time
from typing import Any

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

# ----------------------------------------------------------------------------
# Configuration
# ----------------------------------------------------------------------------

BASE = os.environ.get("CFTC_BASE", "https://publicreporting.cftc.gov/resource").rstrip("/")
APP_TOKEN = os.environ.get("CFTC_APP_TOKEN", "").strip()
MAX_RPS = float(os.environ.get("CFTC_MAX_RPS", "3"))

F_DATE = ["report_date_as_yyyy_mm_dd"]
F_MARKET = ["market_and_exchange_names"]
F_OI = ["open_interest_all"]

REPORTS: dict[str, dict[str, Any]] = {
    "disaggregated": {
        "id": "72hh-3qpy",
        "key_category": "Managed Money",
        "categories": {
            "Producer/Merchant": (["prod_merc_positions_long", "prod_merc_positions_long_all"],
                                   ["prod_merc_positions_short", "prod_merc_positions_short_all"]),
            "Swap Dealers": (["swap__positions_long_all", "swap_positions_long_all"],
                             ["swap__positions_short_all", "swap_positions_short_all"]),
            "Managed Money": (["m_money_positions_long_all"], ["m_money_positions_short_all"]),
            "Other Reportables": (["other_rept_positions_long", "other_rept_positions_long_all"],
                                  ["other_rept_positions_short", "other_rept_positions_short_all"]),
        },
    },
    "legacy": {
        "id": "6dca-aqww",
        "key_category": "Non-Commercial",
        "categories": {
            "Non-Commercial": (["noncomm_positions_long_all"], ["noncomm_positions_short_all"]),
            "Commercial": (["comm_positions_long_all"], ["comm_positions_short_all"]),
            "Nonreportable": (["nonrept_positions_long_all"], ["nonrept_positions_short_all"]),
        },
    },
}

_security = TransportSecuritySettings(enable_dns_rebinding_protection=False)
mcp = FastMCP("cftc-cot", transport_security=_security)


# ----------------------------------------------------------------------------
# Socrata layer
# ----------------------------------------------------------------------------

class _RateLimiter:
    def __init__(self, rps: float) -> None:
        self._min_interval = 1.0 / rps
        self._last = 0.0
        self._lock = asyncio.Lock()

    async def wait(self) -> None:
        async with self._lock:
            delta = time.monotonic() - self._last
            if delta < self._min_interval:
                await asyncio.sleep(self._min_interval - delta)
            self._last = time.monotonic()


_limiter = _RateLimiter(MAX_RPS)


async def _soda(dataset_id: str, params: dict[str, Any]) -> list[dict]:
    await _limiter.wait()
    headers = {"Accept": "application/json"}
    if APP_TOKEN:
        headers["X-App-Token"] = APP_TOKEN
    async with httpx.AsyncClient(timeout=40.0, follow_redirects=True,
                                 headers=headers) as c:
        r = await c.get(f"{BASE}/{dataset_id}.json", params=params)
        r.raise_for_status()
        body = r.json()
    return body if isinstance(body, list) else []


def _pick(row: dict, names: list[str]) -> Any:
    for n in names:
        if n in row and row[n] not in (None, ""):
            return row[n]
    return None


def _num(v: Any) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _resolve_report(report: str) -> tuple[str, dict]:
    key = report.strip().lower()
    if key not in REPORTS:
        raise ValueError(f"report must be one of {list(REPORTS)}.")
    return key, REPORTS[key]


def _esc(s: str) -> str:
    return s.replace("'", "''")


# ----------------------------------------------------------------------------
# Tools
# ----------------------------------------------------------------------------

@mcp.tool()
async def search_markets(query: str, report: str = "disaggregated",
                         limit: int = 15) -> dict:
    """Resolve a commodity to the exact CFTC market name(s).

    CFTC market names are specific (e.g. "GOLD - COMMODITY EXCHANGE INC.",
    "WTI-PHYSICAL - NEW YORK MERCANTILE EXCHANGE"). Use this first to get the
    exact name to pass to cot_positioning.

    Args:
        query: Commodity keyword (e.g. "gold", "crude", "copper", "corn").
        report: "disaggregated" (default) or "legacy".
        limit: Max distinct markets (default 15).
    Returns:
        Matching market names (most recent first).
    """
    _, cfg = _resolve_report(report)
    q = _esc(query.strip())
    params = {
        "$select": "market_and_exchange_names, max(report_date_as_yyyy_mm_dd) as last_report",
        "$where": f"upper(market_and_exchange_names) like upper('%{q}%')",
        "$group": "market_and_exchange_names",
        "$order": "last_report DESC",
        "$limit": str(max(1, min(limit, 100))),
    }
    rows = await _soda(cfg["id"], params)
    markets = [{"market": _pick(r, F_MARKET), "last_report": r.get("last_report")}
               for r in rows if _pick(r, F_MARKET)]
    return {"query": query, "report": report, "match_count": len(markets),
            "markets": markets,
            "note": "Pass an exact 'market' to cot_positioning." if markets else
                    "No match — try a broader keyword or the other report type."}


def _series(rows: list[dict], cfg: dict) -> list[dict]:
    """Build the key-category net series (newest first) from raw rows."""
    long_names, short_names = cfg["categories"][cfg["key_category"]]
    out = []
    for r in rows:
        lng, sht = _num(_pick(r, long_names)), _num(_pick(r, short_names))
        oi = _num(_pick(r, F_OI))
        net = (lng - sht) if (lng is not None and sht is not None) else None
        out.append({"date": _pick(r, F_DATE), "long": lng, "short": sht,
                    "net": net, "open_interest": oi})
    return out


def _crowding(series: list[dict]) -> dict:
    nets = [s["net"] for s in series if s["net"] is not None]
    if len(nets) < 4:
        return {"read": "insufficient history", "points": len(nets)}
    latest = nets[0]
    lo, hi = min(nets), max(nets)
    rng = hi - lo
    pctile = round((latest - lo) / rng * 100, 1) if rng else 50.0
    latest_oi = next((s["open_interest"] for s in series if s["open_interest"]), None)
    net_pct_oi = round(latest / latest_oi * 100, 1) if latest_oi else None
    if pctile >= 90:
        read = ("CROWDED LONG — consensus / partially priced (P2P); if a commodity, "
                "shortage-is-consensus trim signal (CSR Clock 4)")
    elif pctile <= 10:
        read = "CROWDED SHORT — bearish consensus"
    else:
        read = "mid-range positioning"
    return {"read": read, "latest_net": latest, "window_high": hi,
            "window_low": lo, "percentile_in_window": pctile,
            "net_pct_of_open_interest": net_pct_oi, "points": len(nets)}


@mcp.tool()
async def cot_positioning(market: str, report: str = "disaggregated",
                          weeks: int = 52) -> dict:
    """Latest positioning for a market, with a crowding read.

    Resolves the market, returns the latest week's breakdown by trader category,
    the key net (Managed Money for disaggregated; Non-Commercial for legacy), net
    as % of open interest, a crowding read (percentile + extreme over the window),
    and the net series.

    Args:
        market: Exact or partial CFTC market name (use search_markets to resolve).
        report: "disaggregated" (default, Managed Money) or "legacy" (Non-Commercial).
        weeks: History window for the crowding read / series (default 52).
    Returns:
        Latest breakdown + key net + crowding read + net series.
    """
    _, cfg = _resolve_report(report)
    m = _esc(market.strip())
    rows = await _soda(cfg["id"], {
        "$where": f"upper(market_and_exchange_names) like upper('%{m}%')",
        "$order": "report_date_as_yyyy_mm_dd DESC",
        "$limit": str(max(8, min(weeks * 4, 1200))),
    })
    if not rows:
        return {"market": market, "report": report, "found": False,
                "note": "No match. Use search_markets to find the exact name."}
    # pick the single best-matching market (most rows = the liquid contract)
    counts: dict[str, int] = {}
    for r in rows:
        nm = _pick(r, F_MARKET)
        counts[nm] = counts.get(nm, 0) + 1
    best = max(counts, key=counts.get)
    mrows = [r for r in rows if _pick(r, F_MARKET) == best][:weeks]
    series = _series(mrows, cfg)
    latest = mrows[0]
    breakdown = {}
    for cat, (ln, sn) in cfg["categories"].items():
        lng, sht = _num(_pick(latest, ln)), _num(_pick(latest, sn))
        breakdown[cat] = {"long": lng, "short": sht,
                          "net": (lng - sht) if (lng is not None and sht is not None) else None}
    return {
        "market": best, "report": report,
        "report_date": _pick(latest, F_DATE),
        "open_interest": _num(_pick(latest, F_OI)),
        "key_category": cfg["key_category"],
        "breakdown_by_category": breakdown,
        "crowding": _crowding(series),
        "net_series": series,
        "found": True,
    }


@mcp.tool()
async def cot_change(market: str, report: str = "disaggregated",
                     weeks: int = 8) -> dict:
    """Week-over-week change in the key category's net position (the flow).

    Shows whether the crowd is still piling into a trade or unwinding it — the
    momentum behind P2P's "narrative crowding".

    Args:
        market: Exact or partial CFTC market name.
        report: "disaggregated" (default) or "legacy".
        weeks: How many recent weeks of changes (default 8).
    Returns:
        Net position and week-over-week change for each recent week.
    """
    _, cfg = _resolve_report(report)
    m = _esc(market.strip())
    rows = await _soda(cfg["id"], {
        "$where": f"upper(market_and_exchange_names) like upper('%{m}%')",
        "$order": "report_date_as_yyyy_mm_dd DESC",
        "$limit": str(max(8, min((weeks + 2) * 4, 800))),
    })
    if not rows:
        return {"market": market, "report": report, "found": False,
                "note": "No match. Use search_markets to find the exact name."}
    counts: dict[str, int] = {}
    for r in rows:
        nm = _pick(r, F_MARKET)
        counts[nm] = counts.get(nm, 0) + 1
    best = max(counts, key=counts.get)
    series = _series([r for r in rows if _pick(r, F_MARKET) == best], cfg)[:weeks + 1]
    changes = []
    for i in range(len(series) - 1):
        cur, prev = series[i], series[i + 1]
        if cur["net"] is None or prev["net"] is None:
            continue
        changes.append({"date": cur["date"], "net": cur["net"],
                        "week_change": round(cur["net"] - prev["net"], 0)})
    return {"market": best, "report": report, "key_category": cfg["key_category"],
            "weekly_changes": changes, "found": True,
            "note": "Positive week_change = the key category added to its net "
                    "position (crowd building); negative = unwinding."}


# ----------------------------------------------------------------------------
# Entry point
# ----------------------------------------------------------------------------

if __name__ == "__main__":
    import sys
    print(f"[cftc-cot] build-1 | dns_rebinding_protection="
          f"{_security.enable_dns_rebinding_protection} | "
          f"reports={list(REPORTS)} | app_token={'set' if APP_TOKEN else 'none'} | "
          f"transport={os.environ.get('MCP_TRANSPORT', 'stdio')}",
          file=sys.stderr, flush=True)
    transport = os.environ.get("MCP_TRANSPORT", "stdio").lower()
    if transport in ("http", "streamable-http", "streamable_http"):
        mcp.settings.host = os.environ.get("HOST", "0.0.0.0")
        mcp.settings.port = int(os.environ.get("PORT", "8000"))
        mcp.run(transport="streamable-http")
    else:
        mcp.run(transport="stdio")
