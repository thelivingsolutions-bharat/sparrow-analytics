#!/usr/bin/env python3
"""
Sparrow Analytics — Automated Full-Universe NSE EOD + Intraday Live Tracker
Two modes:
  1. EOD Mode (default, runs at 7:00 PM IST Mon-Fri):
     Scans all ~2,200+ NSE EQ + ~220 F&O stocks using:
       - NSE Official Bhavcopy + Security-wise Delivery % (sec_bhavdata_full)
       - NSE F&O Ban List (fo_secban) + UDiFF F&O Futures OI % Change
       - NSE Corporate Announcements (Order Wins, M&A/Merger, USFDA/RBI, Capex, Bulk/Block)
       - Full Technical Suite: Tomorrow's CPR (Pivot/TC/BC, Narrow CPR <0.5%, Ascending CPR),
         EMA 9/20/50/200, Golden Cross (50>200), SuperTrend(7,2), RSI(14), MACD(12,26,9),
         ADX(14), 20D Relative Strength vs NIFTY 50, Volume Surge, 52W High Proximity.
       - Full Financial Suite: Market Cap, P/E, EPS, ROE, Revenue Growth, Earnings Growth, Debt/Equity.
     Outputs top 10 F&O + top 10 Swing bullish setups to eod_radar.json.

  2. Intraday Mode (--intraday, runs every 20 mins during 9:15 AM - 3:30 PM IST):
     Refreshes live LTP, Today's %, Day High/Low, and Trigger/Target/SL Hit status
     for all tracked picks in eod_radar.json so Sparrow Analytics updates live during market hours.

Analytical & educational research tool only — not SEBI-registered investment advice.
"""

from __future__ import annotations

import argparse
import io
import json
import math
import os
import re
import time
import zipfile
from datetime import datetime, timedelta, timezone
from typing import Any

import pandas as pd
import requests
import yfinance as yf

IST = timezone(timedelta(hours=5, minutes=30))

NSE_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/128.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nseindia.com/",
}

CATALYST_KEYWORDS = [
    ("Order Win", r"\b(order|contract|loa|letter of award|letter of acceptance|l1 bidder|bagged|work order|supply agreement|epc)\b"),
    ("M&A / Merger", r"\b(acquir|acquisition|merger|amalgamation|stake|joint venture|jv|mou|strategic alliance|buyback|open offer)\b"),
    ("USFDA / Reg", r"\b(usfda|fda|anda|rbi approv|dcgi|eua|inspection|eir|vai|patent|approval|clearance)\b"),
    ("Capex / Growth", r"\b(capex|expansion|commissioning|commercial production|new plant|capacity|launch)\b"),
    ("Bulk / Corp", r"\b(bonus|stock split|dividend|bulk deal|block deal|fii|preferential|qip)\b"),
    ("EVENT CAUTION", r"\b(financial result|board meeting|quarterly result|earnings|outcome of board)\b"),
]

FALLBACK_FNO_SET = {
    "RELIANCE", "TCS", "HDFCBANK", "ICICIBANK", "INFY", "BHARTIARTL", "SBIN", "LT",
    "ITC", "BAJFINANCE", "HINDUNILVR", "M&M", "KOTAKBANK", "MARUTI", "SUNPHARMA",
    "TITAN", "AXISBANK", "ULTRACEMCO", "NTPC", "ONGC", "BEL", "HAL", "MAZDOCK",
    "BDL", "DATAPATTNS", "TRENT", "AUROPHARMA", "CIPLA", "DRREDDY", "DIVISLAB",
    "HCLTECH", "WIPRO", "TECHM", "COFORGE", "PERSISTENT", "TATASTEEL", "HINDALCO",
    "JSWSTEEL", "COALINDIA", "POWERGRID", "BAJAJ-AUTO", "EICHERMOT", "TVSMOTOR",
    "INDIGO", "BSE", "MAXHEALTH", "APOLLOHOSP", "ADANIPORTS", "ADANIENT", "DLF",
    "SIEMENS", "ABB", "CUMMINSIND", "CGPOWER", "DIXON", "POLYCAB", "APLAPOLLO",
    "ASTRAL", "INDHOTEL", "LUPIN", "BIOCON", "ZYDUSLIFE", "GLENMARK", "NAVINFLUOR",
    "SRF", "PIIND", "SOLARINDS", "BHEL", "IRCTC", "RVNL", "PFC", "RECLTD", "NHPC",
    "TATAPOWER", "JIOFIN", "SHRIRAMFIN", "CHOLAFIN", "MUTHOOTFIN", "SBILIFE",
    "HDFCLIFE", "ICICIPRULI", "BAJAJFINSV", "BANKBARODA", "PNB", "CANBK",
}


def make_nse_session() -> requests.Session:
    s = requests.Session()
    s.headers.update(NSE_HEADERS)
    try:
        s.get("https://www.nseindia.com", timeout=12)
        time.sleep(0.6)
    except Exception:
        pass
    return s


def last_trading_dates(now_ist: datetime, max_back: int = 5) -> list[datetime]:
    dates = []
    d = now_ist
    for _ in range(max_back + 4):
        if d.weekday() < 5:
            dates.append(d)
        d -= timedelta(days=1)
        if len(dates) >= max_back:
            break
    return dates


def next_trading_date(scan_dt: datetime) -> datetime:
    d = scan_dt + timedelta(days=1)
    while d.weekday() >= 5:
        d += timedelta(days=1)
    return d


def fetch_bhavcopy_with_delivery(sess: requests.Session, candidates: list[datetime]) -> tuple[pd.DataFrame, datetime | None]:
    for dt in candidates:
        ddmmyyyy = dt.strftime("%d%m%Y")
        for base in ("https://nsearchives.nseindia.com", "https://archives.nseindia.com"):
            url = f"{base}/products/content/sec_bhavdata_full_{ddmmyyyy}.csv"
            try:
                r = sess.get(url, timeout=20)
                if r.status_code == 200 and "SYMBOL" in r.text[:250]:
                    df = pd.read_csv(io.StringIO(r.text))
                    df.columns = [c.strip().upper() for c in df.columns]
                    for col in df.select_dtypes(include="object").columns:
                        df[col] = df[col].astype(str).str.strip()
                    if "SERIES" in df.columns:
                        df = df[df["SERIES"] == "EQ"].copy()
                    for num_col in [
                        "PREV_CLOSE", "OPEN_PRICE", "HIGH_PRICE", "LOW_PRICE",
                        "CLOSE_PRICE", "TTL_TRD_QNTY", "TURNOVER_LACS",
                        "DELIV_QTY", "DELIV_PER",
                    ]:
                        if num_col in df.columns:
                            df[num_col] = pd.to_numeric(df[num_col], errors="coerce")
                    if len(df) > 200:
                        print(f"[OK] Loaded NSE sec_bhavdata_full for {dt.strftime('%Y-%m-%d')}: {len(df)} EQ stocks")
                        return df, dt
            except Exception as e:
                print(f"[WARN] Bhavcopy fetch failed ({url}): {e}")
    return pd.DataFrame(), None


def fetch_fno_ban_list(sess: requests.Session, candidates: list[datetime]) -> list[str]:
    for dt in candidates:
        ddmmyyyy = dt.strftime("%d%m%Y")
        for base in ("https://nsearchives.nseindia.com", "https://archives.nseindia.com"):
            url = f"{base}/content/fo/fo_secban_{ddmmyyyy}.csv"
            try:
                r = sess.get(url, timeout=15)
                if r.status_code == 200 and len(r.text) > 10:
                    banned = []
                    for line in r.text.splitlines():
                        parts = [p.strip() for p in line.split(",")]
                        if len(parts) >= 2 and parts[0].isdigit():
                            banned.append(parts[1].upper())
                    if banned:
                        print(f"[OK] F&O Ban list ({dt.strftime('%Y-%m-%d')}): {banned}")
                        return banned
            except Exception:
                pass
    return []


def fetch_isin_map(sess: requests.Session) -> dict[str, str]:
    """Fetch official NSE SYMBOL -> ISIN mapping so frontend can query Upstox /market-quote/quotes directly."""
    for base in ("https://nsearchives.nseindia.com", "https://archives.nseindia.com"):
        url = f"{base}/content/equities/EQUITY_L.csv"
        try:
            r = sess.get(url, timeout=20)
            if r.status_code == 200 and "ISIN" in r.text[:250].upper():
                df = pd.read_csv(io.StringIO(r.text))
                df.columns = [c.strip().upper() for c in df.columns]
                sym_col = "SYMBOL" if "SYMBOL" in df.columns else None
                isin_col = next((c for c in df.columns if "ISIN" in c), None)
                if sym_col and isin_col:
                    out: dict[str, str] = {}
                    for _, row in df[[sym_col, isin_col]].dropna().iterrows():
                        s = str(row[sym_col]).strip().upper()
                        isin = str(row[isin_col]).strip().upper()
                        if s and isin.startswith("INE"):
                            out[s] = isin
                    if len(out) > 200:
                        print(f"[OK] Loaded NSE EQUITY_L ISIN map: {len(out)} symbols")
                        return out
        except Exception as e:
            print(f"[WARN] ISIN map fetch failed ({url}): {e}")
    return {}


def fetch_fno_oi_map(sess: requests.Session, candidates: list[datetime]) -> tuple[set[str], dict[str, dict[str, Any]]]:
    """Parse NSE F&O UDiFF Bhavcopy for BOTH Futures (STF) and Options (STO):
    - Futures OI, OI % delta, Futures Volume, Near-Month Futures Basis %
    - Options Near-ATM Put Writing vs Call Unwinding, PCR, Call OI Wall & % Runway, ATM Liquidity
    """
    for dt in candidates:
        ymd = dt.strftime("%Y%m%d")
        url = f"https://nsearchives.nseindia.com/content/fo/BhavCopy_NSE_FO_0_0_0_{ymd}_F_0000.csv.zip"
        try:
            r = sess.get(url, timeout=25)
            if r.status_code == 200 and r.content[:2] == b"PK":
                with zipfile.ZipFile(io.BytesIO(r.content)) as zf:
                    csv_name = zf.namelist()[0]
                    df = pd.read_csv(zf.open(csv_name), low_memory=False)
                df.columns = [c.strip() for c in df.columns]
                if "FinInstrmTp" in df.columns and "TckrSymb" in df.columns:
                    df["TckrSymb"] = df["TckrSymb"].astype(str).str.strip().str.upper()
                    for num_col in ("OpnIntrst", "ChngInOpnIntrst", "ClsPric", "UndrlygPric", "StrkPric", "TtlTradgVol"):
                        if num_col in df.columns:
                            df[num_col] = pd.to_numeric(df[num_col], errors="coerce").fillna(0.0)
                        else:
                            df[num_col] = 0.0

                    # 1) Stock Futures (STF)
                    stf = df[df["FinInstrmTp"] == "STF"].copy()
                    grp = stf.groupby("TckrSymb", as_index=False)[["OpnIntrst", "ChngInOpnIntrst", "TtlTradgVol"]].sum()
                    # Near-month futures basis: pick earliest expiry contract per symbol
                    basis_map: dict[str, float] = {}
                    spot_map: dict[str, float] = {}
                    if "XpryDt" in stf.columns:
                        stf_sorted = stf.sort_values(["TckrSymb", "XpryDt"])
                    else:
                        stf_sorted = stf
                    for sym, sub in stf_sorted.groupby("TckrSymb"):
                        first = sub.iloc[0]
                        fut_p = float(first["ClsPric"])
                        und_p = float(first["UndrlygPric"])
                        if und_p > 0:
                            spot_map[sym] = und_p
                            if fut_p > 0:
                                basis_map[sym] = round(((fut_p - und_p) / und_p) * 100.0, 2)

                    oi_map: dict[str, dict[str, Any]] = {}
                    for _, row in grp.iterrows():
                        sym = row["TckrSymb"]
                        oi = float(row["OpnIntrst"])
                        chg = float(row["ChngInOpnIntrst"])
                        prev_oi = max(oi - chg, 1.0)
                        oi_pct = round((chg / prev_oi) * 100.0, 2)
                        oi_map[sym] = {
                            "oi": oi,
                            "oi_chg": chg,
                            "oi_chg_pct": oi_pct,
                            "fut_vol": float(row["TtlTradgVol"]),
                            "basis_pct": basis_map.get(sym),
                            "und_price": spot_map.get(sym),
                            "pcr": None,
                            "near_pe_chg": 0.0,
                            "near_ce_chg": 0.0,
                            "call_wall": None,
                            "call_wall_runway_pct": None,
                            "atm_opt_vol": 0.0,
                        }

                    # 2) Stock Options (STO) — PCR, Near-ATM Put Writing vs Call Unwinding, Call OI Wall & Runway, ATM Vol
                    sto = df[df["FinInstrmTp"] == "STO"].copy()
                    if not sto.empty and "OptnTp" in sto.columns:
                        sto["OptnTp"] = sto["OptnTp"].astype(str).str.strip().str.upper()
                        # Use nearest expiry per symbol for clean intraday/positional runway
                        if "XpryDt" in sto.columns:
                            min_exp = sto.groupby("TckrSymb")["XpryDt"].transform("min")
                            sto_near = sto[sto["XpryDt"] == min_exp].copy()
                        else:
                            sto_near = sto
                        for sym, sub in sto_near.groupby("TckrSymb"):
                            if sym not in oi_map:
                                continue
                            ce = sub[sub["OptnTp"] == "CE"]
                            pe = sub[sub["OptnTp"] == "PE"]
                            tot_ce_oi = float(ce["OpnIntrst"].sum())
                            tot_pe_oi = float(pe["OpnIntrst"].sum())
                            pcr = round(tot_pe_oi / tot_ce_oi, 2) if tot_ce_oi > 0 else None

                            spot = oi_map[sym].get("und_price") or (float(sub["UndrlygPric"].max()) if len(sub) else 0.0)
                            near_pe_chg = 0.0
                            near_ce_chg = 0.0
                            atm_opt_vol = 0.0
                            call_wall = None
                            runway_pct = None
                            if spot and spot > 0:
                                near_mask_ce = (ce["StrkPric"] >= spot * 0.96) & (ce["StrkPric"] <= spot * 1.04)
                                near_mask_pe = (pe["StrkPric"] >= spot * 0.96) & (pe["StrkPric"] <= spot * 1.04)
                                near_ce_chg = float(ce.loc[near_mask_ce, "ChngInOpnIntrst"].sum())
                                near_pe_chg = float(pe.loc[near_mask_pe, "ChngInOpnIntrst"].sum())
                                atm_opt_vol = float(ce.loc[near_mask_ce, "TtlTradgVol"].sum() + pe.loc[near_mask_pe, "TtlTradgVol"].sum())
                                # Call OI Wall = highest CE OI strike strictly >= spot * 0.995
                                ce_above = ce[ce["StrkPric"] >= spot * 0.995]
                                if not ce_above.empty and float(ce_above["OpnIntrst"].max()) > 0:
                                    top_ce_row = ce_above.loc[ce_above["OpnIntrst"].idxmax()]
                                    call_wall = round(float(top_ce_row["StrkPric"]), 2)
                                    runway_pct = round(((call_wall - spot) / spot) * 100.0, 2)

                            oi_map[sym].update({
                                "pcr": pcr,
                                "near_pe_chg": near_pe_chg,
                                "near_ce_chg": near_ce_chg,
                                "call_wall": call_wall,
                                "call_wall_runway_pct": runway_pct,
                                "atm_opt_vol": atm_opt_vol,
                            })

                    fno_set = set(oi_map.keys())
                    print(f"[OK] Loaded NSE F&O UDiFF Bhavcopy ({ymd}): {len(fno_set)} F&O stocks (Futures + Options)")
                    return fno_set, oi_map
        except Exception as e:
            print(f"[WARN] F&O Bhavcopy fetch failed ({ymd}): {e}")
    return set(FALLBACK_FNO_SET), {}


def fetch_fii_dii_activity(sess: requests.Session) -> dict[str, Any]:
    """Fetch latest NSE provisional FII/DII cash buying/selling (₹ Cr)."""
    out: dict[str, Any] = {"date": None, "fii_net_cr": None, "dii_net_cr": None, "fii_buy_cr": None, "fii_sell_cr": None}
    try:
        r = sess.get("https://www.nseindia.com/api/fiidiiTradeReact", timeout=15)
        if r.status_code == 200:
            rows = r.json()
            if isinstance(rows, list):
                for item in rows:
                    cat = str(item.get("category", "")).upper()
                    net_v = float(str(item.get("netValue", 0)).replace(",", "") or 0)
                    buy_v = float(str(item.get("buyValue", 0)).replace(",", "") or 0)
                    sell_v = float(str(item.get("sellValue", 0)).replace(",", "") or 0)
                    if "FII" in cat or "FPI" in cat:
                        out["fii_net_cr"] = round(net_v, 1)
                        out["fii_buy_cr"] = round(buy_v, 1)
                        out["fii_sell_cr"] = round(sell_v, 1)
                        out["date"] = item.get("date")
                    elif "DII" in cat:
                        out["dii_net_cr"] = round(net_v, 1)
            print(f"[OK] FII/DII Flow ({out.get('date')}): FII {out.get('fii_net_cr')} Cr | DII {out.get('dii_net_cr')} Cr")
    except Exception as e:
        print(f"[WARN] FII/DII fetch failed: {e}")
    return out


def _parse_participant_oi_csv(text: str) -> dict[str, Any] | None:
    """Parse NSE fao_participant_oi_DDMMYYYY.csv and extract FII Index Futures & Options contracts."""
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    hdr_idx = -1
    for i, ln in enumerate(lines[:10]):
        if "client type" in ln.lower() and "future index" in ln.lower():
            hdr_idx = i
            break
    if hdr_idx < 0:
        return None
    headers = [h.strip().strip('"').lower() for h in lines[hdr_idx].split(",")]

    def col_idx(name: str, fallback: int) -> int:
        for idx, h in enumerate(headers):
            if name in h:
                return idx
        return fallback

    i_client = col_idx("client type", 0)
    i_fi_l = col_idx("future index long", 1)
    i_fi_s = col_idx("future index short", 2)
    i_fs_l = col_idx("future stock long", 3)
    i_fs_s = col_idx("future stock short", 4)
    i_oi_cl = col_idx("option index call long", 5)
    i_oi_pl = col_idx("option index put long", 6)
    i_oi_cs = col_idx("option index call short", 7)
    i_oi_ps = col_idx("option index put short", 8)
    i_os_cl = col_idx("option stock call long", 9)
    i_os_pl = col_idx("option stock put long", 10)
    i_os_cs = col_idx("option stock call short", 11)
    i_os_ps = col_idx("option stock put short", 12)

    def to_int(parts: list[str], idx: int) -> int:
        if idx >= len(parts):
            return 0
        raw = parts[idx].strip().strip('"').replace(",", "")
        try:
            return int(round(float(raw)))
        except Exception:
            return 0

    for ln in lines[hdr_idx + 1:]:
        parts = [p.strip() for p in ln.split(",")]
        if len(parts) <= i_oi_ps:
            continue
        ctype = parts[i_client].strip().strip('"').upper()
        if ctype == "FII":
            fi_l = to_int(parts, i_fi_l)
            fi_s = to_int(parts, i_fi_s)
            fi_net = fi_l - fi_s
            fi_tot = fi_l + fi_s
            fi_lpct = round((fi_l / fi_tot) * 100.0, 1) if fi_tot > 0 else 50.0
            fs_l = to_int(parts, i_fs_l)
            fs_s = to_int(parts, i_fs_s)
            fs_net = fs_l - fs_s
            fs_tot = fs_l + fs_s
            fs_lpct = round((fs_l / fs_tot) * 100.0, 1) if fs_tot > 0 else 50.0
            cl = to_int(parts, i_oi_cl)
            pl = to_int(parts, i_oi_pl)
            cs = to_int(parts, i_oi_cs)
            ps = to_int(parts, i_oi_ps)
            scl = to_int(parts, i_os_cl)
            spl = to_int(parts, i_os_pl)
            scs = to_int(parts, i_os_cs)
            sps = to_int(parts, i_os_ps)
            return {
                "fut_idx_long": fi_l,
                "fut_idx_short": fi_s,
                "fut_idx_net": fi_net,
                "fut_idx_long_pct": fi_lpct,
                "fut_stk_long": fs_l,
                "fut_stk_short": fs_s,
                "fut_stk_net": fs_net,
                "fut_stk_long_pct": fs_lpct,
                "opt_idx_call_long": cl,
                "opt_idx_put_long": pl,
                "opt_idx_call_short": cs,
                "opt_idx_put_short": ps,
                "opt_idx_call_net": cl - cs,
                "opt_idx_put_net": pl - ps,
                "opt_idx_buy_total": cl + pl,
                "opt_idx_buy_skew": cl - pl,
                "opt_stk_call_long": scl,
                "opt_stk_put_long": spl,
                "opt_stk_call_short": scs,
                "opt_stk_put_short": sps,
                "opt_stk_call_net": scl - scs,
                "opt_stk_put_net": spl - sps,
                "opt_stk_buy_total": scl + spl,
                "opt_stk_buy_skew": scl - spl,
            }
    return None


def fetch_fii_fno_participant_oi(sess: requests.Session, cand_dates: list[datetime]) -> dict[str, Any]:
    """Fetch latest 2 trading days of NSE Participant-Wise OI CSV for FII Index Futures & Option Buying."""
    snapshots: list[tuple[datetime, dict[str, Any]]] = []
    seen_dates: set[str] = set()
    for d in cand_dates:
        dmy = d.strftime("%d%m%Y")
        if dmy in seen_dates:
            continue
        seen_dates.add(dmy)
        url = f"https://nsearchives.nseindia.com/content/nsccl/fao_participant_oi_{dmy}.csv"
        try:
            r = sess.get(url, timeout=15)
            if r.status_code == 200 and "Future Index Long" in r.text:
                parsed = _parse_participant_oi_csv(r.text)
                if parsed:
                    snapshots.append((d, parsed))
                    if len(snapshots) >= 2:
                        break
        except Exception as e:
            print(f"[WARN] Participant OI fetch failed ({dmy}): {e}")

    if not snapshots:
        return {}

    cur_dt, cur = snapshots[0]
    out = dict(cur)
    out["date"] = cur_dt.strftime("%d-%b-%Y")
    if len(snapshots) >= 2:
        prev_dt, prev = snapshots[1]
        out["prev_date"] = prev_dt.strftime("%d-%b-%Y")
        out["fut_idx_net_chg"] = cur["fut_idx_net"] - prev["fut_idx_net"]
        out["opt_idx_call_long_chg"] = cur["opt_idx_call_long"] - prev["opt_idx_call_long"]
        out["opt_idx_put_long_chg"] = cur["opt_idx_put_long"] - prev["opt_idx_put_long"]
        out["opt_idx_call_net_chg"] = cur["opt_idx_call_net"] - prev["opt_idx_call_net"]
        out["opt_idx_put_net_chg"] = cur["opt_idx_put_net"] - prev["opt_idx_put_net"]
        out["fut_stk_net_chg"] = cur["fut_stk_net"] - prev["fut_stk_net"]
        out["opt_stk_call_long_chg"] = cur["opt_stk_call_long"] - prev["opt_stk_call_long"]
        out["opt_stk_put_long_chg"] = cur["opt_stk_put_long"] - prev["opt_stk_put_long"]

    fi_net = out["fut_idx_net"]
    fi_lpct = out["fut_idx_long_pct"]
    if fi_net < 0 and fi_lpct <= 20.0:
        out["fut_verdict"] = "EXTREME NET SHORT (Squeeze Risk)"
    elif fi_net <= -25000:
        out["fut_verdict"] = "NET SHORT (Bearish)"
    elif fi_net >= 25000:
        out["fut_verdict"] = "NET LONG (Bullish)"
    else:
        out["fut_verdict"] = "NEUTRAL"

    cl, pl = out["opt_idx_call_long"], out["opt_idx_put_long"]
    if cl > pl * 1.12:
        out["opt_buy_verdict"] = "CE BUY HEAVY"
    elif pl > cl * 1.12:
        out["opt_buy_verdict"] = "PE BUY HEAVY"
    else:
        out["opt_buy_verdict"] = "HEDGED / TWO-WAY"

    print(
        f"[OK] FII F&O ({out['date']}): Idx Fut Net {fi_net:+,} ({fi_lpct}% Long) | "
        f"Idx Opt Buy CE {cl:,} / PE {pl:,}"
    )
    return out



def fetch_fii_derivatives_stats_cr(sess: requests.Session, cand_dates: list[datetime]) -> dict[str, Any]:
    """Fetch NSE daily FII Derivatives Stats XLS for Net Buy/Sell in Rs. Cr (Idx Fut, Idx Opt, Stk Fut, Stk Opt)."""
    seen: set[str] = set()
    for d in cand_dates:
        dstr = d.strftime("%d-%b-%Y")
        if dstr in seen:
            continue
        seen.add(dstr)
        url = f"https://nsearchives.nseindia.com/content/fo/fii_stats_{dstr}.xls"
        try:
            r = sess.get(url, timeout=15)
            if r.status_code != 200 or len(r.content) < 500:
                continue
            df = None
            try:
                df = pd.read_excel(io.BytesIO(r.content), header=None)
            except Exception:
                try:
                    tables = pd.read_html(io.BytesIO(r.content))
                    if tables:
                        df = tables[0]
                except Exception:
                    df = None
            if df is None or df.empty:
                continue

            res: dict[str, Any] = {"date": dstr}
            label_map = {
                "INDEX FUTURES": "idx_fut_cr",
                "INDEX OPTIONS": "idx_opt_cr",
                "STOCK FUTURES": "stk_fut_cr",
                "STOCK OPTIONS": "stk_opt_cr",
            }
            for _, row in df.iterrows():
                vals = [str(x).strip() for x in row.tolist()]
                if not vals:
                    continue
                first = vals[0].upper()
                for key, field in label_map.items():
                    if first == key or first.startswith(key):
                        nums: list[float] = []
                        for cell in vals[1:]:
                            clean = cell.replace(",", "").strip()
                            try:
                                v = float(clean)
                                if pd.notna(v):
                                    nums.append(v)
                            except Exception:
                                pass
                        # NSE fii_stats columns: Buy Contracts, Buy Amt (Cr), Sell Contracts, Sell Amt (Cr), OI Contracts, OI Amt (Cr)
                        if len(nums) >= 4:
                            buy_cr = nums[1]
                            sell_cr = nums[3]
                            res[field] = round(buy_cr - sell_cr, 2)
                            res[field + "_buy"] = round(buy_cr, 2)
                            res[field + "_sell"] = round(sell_cr, 2)
            if any(k in res for k in ("idx_fut_cr", "idx_opt_cr", "stk_fut_cr", "stk_opt_cr")):
                print(
                    f"[OK] FII Deriv Stats Cr ({dstr}): IdxFut {res.get('idx_fut_cr')} | "
                    f"IdxOpt {res.get('idx_opt_cr')} | StkFut {res.get('stk_fut_cr')} | StkOpt {res.get('stk_opt_cr')}"
                )
                return res
        except Exception as e:
            print(f"[WARN] FII Deriv Stats XLS fetch failed ({dstr}): {e}")
    return {}


def fetch_bulk_block_buyers(sess: requests.Session) -> dict[str, list[str]]:
    """Fetch NSE recent Bulk/Block deal institutional buyers by symbol."""
    buyers: dict[str, list[str]] = {}
    try:
        r = sess.get("https://www.nseindia.com/api/snapshot-capital-market-largedeal", timeout=15)
        if r.status_code == 200:
            data = r.json()
            for bucket in ("BULK_DEALS_DATA", "BLOCK_DEALS_DATA"):
                for item in (data.get(bucket) or []):
                    bs = str(item.get("buySell", "")).upper()
                    if "BUY" not in bs:
                        continue
                    sym = str(item.get("symbol", "")).strip().upper()
                    client = str(item.get("clientName", "")).strip()
                    if sym and client:
                        buyers.setdefault(sym, []).append(client)
            if buyers:
                print(f"[OK] Loaded NSE Bulk/Block BUY deals for {len(buyers)} symbols")
    except Exception as e:
        print(f"[WARN] Bulk/Block deals fetch failed: {e}")
    return buyers


def fetch_corporate_announcements(sess: requests.Session, scan_dt: datetime) -> dict[str, list[dict[str, str]]]:
    from_dt = (scan_dt - timedelta(days=2)).strftime("%d-%m-%Y")
    to_dt = scan_dt.strftime("%d-%m-%Y")
    url = (
        "https://www.nseindia.com/api/corporate-announcements"
        f"?index=equities&from_date={from_dt}&to_date={to_dt}"
    )
    ann_map: dict[str, list[dict[str, str]]] = {}
    try:
        r = sess.get(url, timeout=20)
        if r.status_code == 200:
            items = r.json()
            if isinstance(items, list):
                for it in items:
                    sym = str(it.get("symbol", "")).strip().upper()
                    desc = f"{it.get('desc', '')} {it.get('attchmntText', '')}".strip()
                    if not sym or not desc:
                        continue
                    low = desc.lower()
                    matched_tag = None
                    for tag, pat in CATALYST_KEYWORDS:
                        if re.search(pat, low):
                            matched_tag = tag
                            break
                    if matched_tag:
                        clean = re.sub(r"\s+", " ", desc)[:140]
                        ann_map.setdefault(sym, []).append({"tag": matched_tag, "text": clean})
                print(f"[OK] Corporate announcements tagged for {len(ann_map)} symbols")
    except Exception as e:
        print(f"[WARN] Corporate announcements fetch failed: {e}")
    return ann_map


def compute_rsi(series: pd.Series, period: int = 14) -> float:
    delta = series.diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / period, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / period, adjust=False).mean()
    rs = gain / loss.replace(0, 1e-9)
    rsi = 100 - (100 / (1 + rs))
    val = float(rsi.iloc[-1])
    return round(val, 1) if not math.isnan(val) else 50.0


def compute_macd_bullish(series: pd.Series) -> bool:
    ema12 = series.ewm(span=12, adjust=False).mean()
    ema26 = series.ewm(span=26, adjust=False).mean()
    macd = ema12 - ema26
    sig = macd.ewm(span=9, adjust=False).mean()
    return bool(float(macd.iloc[-1]) > float(sig.iloc[-1]))


def compute_adx(df: pd.DataFrame, period: int = 14) -> float:
    if len(df) < period + 5:
        return 20.0
    high, low, close = df["High"], df["Low"], df["Close"]
    up_move = high.diff()
    down_move = -low.diff()
    plus_dm = up_move.where((up_move > down_move) & (up_move > 0), 0.0)
    minus_dm = down_move.where((down_move > up_move) & (down_move > 0), 0.0)
    tr = pd.concat([
        high - low,
        (high - close.shift(1)).abs(),
        (low - close.shift(1)).abs(),
    ], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1 / period, adjust=False).mean().replace(0, 1e-9)
    plus_di = 100 * (plus_dm.ewm(alpha=1 / period, adjust=False).mean() / atr)
    minus_di = 100 * (minus_dm.ewm(alpha=1 / period, adjust=False).mean() / atr)
    dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, 1e-9)
    adx = float(dx.ewm(alpha=1 / period, adjust=False).mean().iloc[-1])
    return round(adx, 1) if not math.isnan(adx) else 20.0


def compute_cpr(high: float, low: float, close: float) -> dict[str, float]:
    pivot = (high + low + close) / 3.0
    bc = (high + low) / 2.0
    tc = 2.0 * pivot - bc
    top, bot = max(tc, bc), min(tc, bc)
    width_pct = ((top - bot) / max(pivot, 0.01)) * 100.0
    return {
        "pivot": round(pivot, 2),
        "tc": round(top, 2),
        "bc": round(bot, 2),
        "width_pct": round(width_pct, 2),
    }


def compute_supertrend_bullish(df: pd.DataFrame, period: int = 7, mult: float = 2.0) -> bool:
    if len(df) < period + 3:
        return True
    high, low, close = df["High"], df["Low"], df["Close"]
    tr = pd.concat([
        high - low,
        (high - close.shift(1)).abs(),
        (low - close.shift(1)).abs(),
    ], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1 / period, adjust=False).mean()
    hl2 = (high + low) / 2.0
    upper = hl2 + mult * atr
    lower = hl2 - mult * atr
    bull = True
    f_up, f_lo = upper.iloc[0], lower.iloc[0]
    for i in range(1, len(df)):
        c_prev = close.iloc[i - 1]
        c_now = close.iloc[i]
        u_now, l_now = upper.iloc[i], lower.iloc[i]
        f_up = u_now if (u_now < f_up or c_prev > f_up) else f_up
        f_lo = l_now if (l_now > f_lo or c_prev < f_lo) else f_lo
        if bull and c_now < f_lo:
            bull = False
        elif not bull and c_now > f_up:
            bull = True
    return bull


def fetch_nifty_snapshot() -> dict[str, Any]:
    try:
        df = yf.download("^NSEI", period="2mo", interval="1d", progress=False)
        if len(df) >= 22:
            s = df["Close"].iloc[:, 0] if isinstance(df["Close"], pd.DataFrame) else df["Close"]
            c = float(s.iloc[-1])
            p = float(s.iloc[-2])
            c20 = float(s.iloc[-21])
            return {
                "close": round(c, 2),
                "chg_pct": round(((c - p) / p) * 100, 2),
                "ret_20d_pct": round(((c - c20) / c20) * 100, 2),
            }
    except Exception:
        pass
    return {"close": None, "chg_pct": None, "ret_20d_pct": 0.0}


def enrich_with_upstox(
    symbols: list[str],
    isin_map: dict[str, str],
    token: str,
    nifty_ret20: float,
) -> dict[str, dict[str, Any]]:
    """Fetch 1Y daily OHLCV via Upstox V3 Historical Candle + Key Ratios/Shareholding/Income via V2 Fundamentals API."""
    hdrs = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
    to_dt = datetime.now(IST).strftime("%Y-%m-%d")
    from_dt = (datetime.now(IST) - timedelta(days=390)).strftime("%Y-%m-%d")
    out: dict[str, dict[str, Any]] = {}

    for sym in symbols:
        isin = isin_map.get(sym)
        if not isin:
            continue
        ikey = f"NSE_EQ|{isin}"
        try:
            url = f"https://api.upstox.com/v3/historical-candle/{requests.utils.quote(ikey, safe='')}/days/1/{to_dt}/{from_dt}"
            r = requests.get(url, headers=hdrs, timeout=15)
            if r.status_code != 200:
                continue
            candles = (r.json().get("data") or {}).get("candles") or []
            if len(candles) < 30:
                continue
            # Upstox returns newest-first: [ts, open, high, low, close, volume, oi]
            candles.sort(key=lambda x: x[0])
            df = pd.DataFrame(candles, columns=["ts", "Open", "High", "Low", "Close", "Volume", "OI"][:len(candles[0])])
            for c_col in ("Open", "High", "Low", "Close", "Volume"):
                df[c_col] = pd.to_numeric(df[c_col], errors="coerce")
            df = df.dropna(subset=["Close", "High", "Low", "Volume"])
            if len(df) < 25:
                continue

            close = df["Close"]
            vol = df["Volume"]
            last_c = float(close.iloc[-1])
            ema10 = float(close.ewm(span=10, adjust=False).mean().iloc[-1])
            ema20 = float(close.ewm(span=20, adjust=False).mean().iloc[-1])
            ema30 = float(close.ewm(span=30, adjust=False).mean().iloc[-1])
            ema50 = float(close.ewm(span=50, adjust=False).mean().iloc[-1])
            ema100 = float(close.ewm(span=100, adjust=False).mean().iloc[-1]) if len(df) >= 60 else ema50
            ema200 = float(close.ewm(span=200, adjust=False).mean().iloc[-1]) if len(df) >= 150 else ema50
            rsi14 = compute_rsi(close, 14)
            macd_bull = compute_macd_bullish(close)
            adx14 = compute_adx(df, 14)
            st_bull = compute_supertrend_bullish(df, 10, 3.0)
            prev_high = float(df["High"].iloc[-2]) if len(df) >= 2 else last_c
            prev_low = float(df["Low"].iloc[-2]) if len(df) >= 2 else last_c
            last_low = float(df["Low"].iloc[-1])
            high_20d = float(df["High"].iloc[-21:-1].max()) if len(df) >= 22 else prev_high

            tmr_cpr = compute_cpr(float(df["High"].iloc[-1]), float(df["Low"].iloc[-1]), last_c)
            tdy_cpr = compute_cpr(float(df["High"].iloc[-2]), float(df["Low"].iloc[-2]), float(close.iloc[-2]))
            ret20 = round(((last_c - float(close.iloc[-21])) / max(float(close.iloc[-21]), 0.01)) * 100.0, 2)
            avg_vol20 = float(vol.iloc[-21:-1].mean()) if len(df) >= 22 else float(vol.mean())
            vol_ratio = round(float(vol.iloc[-1]) / max(avg_vol20, 1.0), 2)
            high_52w = float(df["High"].max())
            tr = pd.concat([
                df["High"] - df["Low"],
                (df["High"] - close.shift(1)).abs(),
                (df["Low"] - close.shift(1)).abs(),
            ], axis=1).max(axis=1)
            atr14 = float(tr.tail(14).mean())

            rec: dict[str, Any] = {
                "yf_close": round(last_c, 2),
                "above_ema10": last_c > ema10,
                "above_ema20": last_c > ema20,
                "above_ema30": last_c > ema30,
                "above_ema50": last_c > ema50,
                "above_ema100": last_c > ema100,
                "above_ema200": last_c > ema200,
                "golden_cross": ema50 > ema200,
                "ema_stack_count": sum([last_c > ema10, last_c > ema20, last_c > ema30, last_c > ema50, last_c > ema100, last_c > ema200]),
                "close_gt_pdh": last_c > prev_high,
                "brk_20d": last_c >= high_20d * 0.995,
                "pb_ema20": abs(last_c - ema20) / max(ema20, 0.01) <= 0.025 and last_c >= ema20,
                "liq_sweep_reclaim": (last_low < prev_low) and (last_c > prev_low),
                "rsi14": rsi14,
                "macd_bull": macd_bull,
                "adx14": adx14,
                "st_bull": st_bull,
                "cpr": tmr_cpr,
                "cpr_narrow": tmr_cpr["width_pct"] <= 0.55,
                "cpr_ascending": tmr_cpr["pivot"] > tdy_cpr["pivot"],
                "above_tdy_cpr": last_c > tdy_cpr["tc"],
                "rs_vs_nifty": round(ret20 - nifty_ret20, 1),
                "vol_ratio": vol_ratio,
                "high_52w": round(high_52w, 2),
                "dist_52w_pct": round(((high_52w - last_c) / max(high_52w, 1.0)) * 100.0, 2),
                "atr14": round(atr14, 2),
                "data_source": "Upstox V3 + Fundamentals",
                "sector": "Equity",
            }

            # Upstox V2 Fundamentals: Key Ratios (P/E, P/B, ROA, ROE, ROCE, EV/EBITDA)
            try:
                kr = requests.get(f"https://api.upstox.com/v2/fundamentals/{isin}/key-ratios", headers=hdrs, timeout=10)
                if kr.status_code == 200:
                    for item in (kr.json().get("data") or []):
                        nm = str(item.get("name") or "").upper()
                        raw_v = str(item.get("company_value") or "").replace("%", "").replace(",", "").strip()
                        try:
                            val = float(raw_v)
                        except ValueError:
                            continue
                        if nm == "P/E": rec["pe"] = round(val, 1)
                        elif nm == "ROE": rec["roe_pct"] = round(val, 1)
                        elif nm == "ROCE": rec["roce_pct"] = round(val, 1)
            except Exception:
                pass

            # Upstox V2 Fundamentals: Shareholdings (Promoters %, FII %, DII %)
            try:
                sh = requests.get(f"https://api.upstox.com/v2/fundamentals/{isin}/share-holdings", headers=hdrs, timeout=10)
                if sh.status_code == 200:
                    sdata = sh.json().get("data")
                    if isinstance(sdata, list) and sdata:
                        for row_s in sdata:
                            cat = str(row_s.get("category") or row_s.get("holder_type") or "").lower()
                            if "promoter" in cat:
                                vals = row_s.get("values") or row_s.get("holdings") or []
                                if isinstance(vals, list) and vals:
                                    rec["promoter_pct"] = str(vals[0])
                                break
            except Exception:
                pass

            out[sym] = rec
            time.sleep(0.05)  # stay comfortably under Upstox 50 req/s limit
        except Exception:
            continue

    print(f"[OK] Upstox V3 + Fundamentals enriched {len(out)}/{len(symbols)} symbols")
    return out


def enrich_with_yfinance(symbols: list[str], nifty_ret20: float) -> dict[str, dict[str, Any]]:
    if not symbols:
        return {}
    yf_syms = [f"{s}.NS" for s in symbols]
    data = yf.download(
        tickers=yf_syms,
        period="1y",
        interval="1d",
        group_by="ticker",
        auto_adjust=False,
        threads=True,
        progress=False,
    )
    out: dict[str, dict[str, Any]] = {}
    single = len(yf_syms) == 1
    for sym, ysym in zip(symbols, yf_syms):
        try:
            df = data.copy() if single else data[ysym].copy()
            df = df.dropna(subset=["Close", "High", "Low", "Volume"])
            if len(df) < 25:
                continue
            close = df["Close"]
            vol = df["Volume"]
            last_c = float(close.iloc[-1])
            ema10 = float(close.ewm(span=10, adjust=False).mean().iloc[-1])
            ema20 = float(close.ewm(span=20, adjust=False).mean().iloc[-1])
            ema30 = float(close.ewm(span=30, adjust=False).mean().iloc[-1])
            ema50 = float(close.ewm(span=50, adjust=False).mean().iloc[-1])
            ema100 = float(close.ewm(span=100, adjust=False).mean().iloc[-1]) if len(df) >= 60 else ema50
            ema200 = float(close.ewm(span=200, adjust=False).mean().iloc[-1]) if len(df) >= 150 else ema50
            rsi14 = compute_rsi(close, 14)
            macd_bull = compute_macd_bullish(close)
            adx14 = compute_adx(df, 14)
            st_bull = compute_supertrend_bullish(df, 10, 3.0)
            prev_high = float(df["High"].iloc[-2]) if len(df) >= 2 else last_c
            prev_low = float(df["Low"].iloc[-2]) if len(df) >= 2 else last_c
            last_low = float(df["Low"].iloc[-1])
            high_20d = float(df["High"].iloc[-21:-1].max()) if len(df) >= 22 else prev_high
            close_gt_pdh = last_c > prev_high
            brk_20d = last_c >= high_20d * 0.995
            pb_ema20 = abs(last_c - ema20) / max(ema20, 0.01) <= 0.025 and last_c >= ema20
            liq_sweep_reclaim = (last_low < prev_low) and (last_c > prev_low)

            # Tomorrow's CPR (from latest session H/L/C) & Today's CPR (from prior session H/L/C)
            tmr_cpr = compute_cpr(float(df["High"].iloc[-1]), float(df["Low"].iloc[-1]), last_c)
            tdy_cpr = compute_cpr(float(df["High"].iloc[-2]), float(df["Low"].iloc[-2]), float(close.iloc[-2]))
            cpr_narrow = tmr_cpr["width_pct"] <= 0.55
            cpr_ascending = tmr_cpr["pivot"] > tdy_cpr["pivot"]
            above_tdy_cpr = last_c > tdy_cpr["tc"]

            # Relative strength vs NIFTY 50 (20-day)
            ret20 = round(((last_c - float(close.iloc[-21])) / max(float(close.iloc[-21]), 0.01)) * 100.0, 2)
            rs_vs_nifty = round(ret20 - nifty_ret20, 1)

            avg_vol20 = float(vol.iloc[-21:-1].mean()) if len(df) >= 22 else float(vol.mean())
            vol_ratio = round(float(vol.iloc[-1]) / max(avg_vol20, 1.0), 2)
            high_52w = float(df["High"].max())
            dist_52w_pct = round(((high_52w - last_c) / max(high_52w, 1.0)) * 100.0, 2)
            tr = pd.concat([
                df["High"] - df["Low"],
                (df["High"] - close.shift(1)).abs(),
                (df["Low"] - close.shift(1)).abs(),
            ], axis=1).max(axis=1)
            atr14 = float(tr.tail(14).mean())

            out[sym] = {
                "yf_close": round(last_c, 2),
                "above_ema10": last_c > ema10,
                "above_ema20": last_c > ema20,
                "above_ema30": last_c > ema30,
                "above_ema50": last_c > ema50,
                "above_ema100": last_c > ema100,
                "above_ema200": last_c > ema200,
                "golden_cross": ema50 > ema200,
                "ema_stack_count": sum([last_c > ema10, last_c > ema20, last_c > ema30, last_c > ema50, last_c > ema100, last_c > ema200]),
                "close_gt_pdh": close_gt_pdh,
                "brk_20d": brk_20d,
                "pb_ema20": pb_ema20,
                "liq_sweep_reclaim": liq_sweep_reclaim,
                "rsi14": rsi14,
                "macd_bull": macd_bull,
                "adx14": adx14,
                "st_bull": st_bull,
                "cpr": tmr_cpr,
                "cpr_narrow": cpr_narrow,
                "cpr_ascending": cpr_ascending,
                "above_tdy_cpr": above_tdy_cpr,
                "rs_vs_nifty": rs_vs_nifty,
                "vol_ratio": vol_ratio,
                "high_52w": round(high_52w, 2),
                "dist_52w_pct": dist_52w_pct,
                "atr14": round(atr14, 2),
            }
        except Exception:
            continue

    for sym in list(out.keys()):
        try:
            info = yf.Ticker(f"{sym}.NS").info or {}
            mcap = info.get("marketCap")
            pe = info.get("trailingPE")
            eps = info.get("trailingEps")
            rev_g = info.get("revenueGrowth")
            earn_g = info.get("earningsGrowth")
            roe = info.get("returnOnEquity")
            op_m = info.get("operatingMargins")
            dte = info.get("debtToEquity")
            sector = info.get("sector") or info.get("industry") or "Equity"
            out[sym]["mcap_cr"] = round(mcap / 1e7, 0) if mcap else None
            out[sym]["pe"] = round(float(pe), 1) if pe and pe > 0 else None
            out[sym]["eps"] = round(float(eps), 1) if eps else None
            out[sym]["rev_growth_pct"] = round(float(rev_g) * 100, 1) if rev_g is not None else None
            out[sym]["earn_growth_pct"] = round(float(earn_g) * 100, 1) if earn_g is not None else None
            out[sym]["roe_pct"] = round(float(roe) * 100, 1) if roe is not None else None
            out[sym]["op_margin_pct"] = round(float(op_m) * 100, 1) if op_m is not None else None
            out[sym]["debt_to_eq"] = round(float(dte) / 100.0, 2) if dte is not None else None
            out[sym]["sector"] = str(sector)[:18]
        except Exception:
            out[sym]["sector"] = "Equity"
    return out


def format_mcap(mcap_cr: float | None) -> str:
    if not mcap_cr:
        return "N/A"
    if mcap_cr >= 100000:
        return f"₹{mcap_cr / 100000:.2f}L Cr"
    return f"₹{mcap_cr:,.0f} Cr"


def build_radar_record(
    row: pd.Series,
    tech: dict[str, Any],
    oi_info: dict[str, Any] | None,
    anns: list[dict[str, str]],
    is_fno: bool,
    isin: str | None = None,
    sector_rs: float = 0.0,
    bulk_buyers: list[str] | None = None,
    fii_flow: dict[str, Any] | None = None,
) -> dict[str, Any]:
    sym = str(row["SYMBOL"])
    close = round(float(row["CLOSE_PRICE"]), 2)
    prev = float(row["PREV_CLOSE"])
    high = round(float(row["HIGH_PRICE"]), 2)
    low = round(float(row["LOW_PRICE"]), 2)
    chg_pct = round(((close - prev) / max(prev, 0.01)) * 100.0, 2)
    deliv_pct = round(float(row["DELIV_PER"]), 1) if pd.notna(row.get("DELIV_PER")) else None
    turnover_cr = round(float(row["TURNOVER_LACS"]) / 100.0, 1) if pd.notna(row.get("TURNOVER_LACS")) else None
    deliv_val_cr = round(turnover_cr * (deliv_pct / 100.0), 1) if (turnover_cr and deliv_pct) else None

    cpr = tech["cpr"]
    atr = tech.get("atr14") or max(high - low, close * 0.02)
    trigger = round(max(close * 1.004, high * 0.998), 2)
    sl = round(min(cpr["bc"], max(low * 0.995, close - 1.2 * atr)), 2)
    risk = max(trigger - sl, close * 0.015)
    t1 = round(trigger + 1.6 * risk, 2)
    t2 = round(trigger + 2.8 * risk, 2)

    vol_ratio = float(tech.get("vol_ratio") or 1.0)
    rsi14 = float(tech.get("rsi14") or 50.0)
    rs_nifty = float(tech.get("rs_vs_nifty") or 0.0)
    # Approximate session VWAP (typical price = (H+L+C)/3)
    sess_vwap = round((high + low + close) / 3.0, 2)
    above_vwap = close >= sess_vwap * 0.998

    pillars: dict[str, int] = {}
    oi_lbl = None
    fii_tag = None

    if is_fno:
        # === 4-PILLAR 100-POINT F&O INSTITUTIONAL SCORING ENGINE ===
        # Pillar 1: Futures OI & Volume (30 pts)
        p1 = 0
        oi_p = float((oi_info or {}).get("oi_chg_pct") or 0.0)
        if oi_p >= 3.0 and chg_pct > 0:
            p1 += 14
            oi_lbl = "Long Buildup"
        elif oi_p >= 1.0 and chg_pct > 0:
            p1 += 10
            oi_lbl = "Long Buildup"
        elif oi_p <= -1.5 and chg_pct > 0.4:
            p1 += 7
            oi_lbl = "Short Cover"
        else:
            p1 += 3 if chg_pct > 0 else 0
            oi_lbl = "Flat OI"
        # OI % momentum intensity (8 pts)
        if oi_p >= 6.0 and chg_pct > 0:
            p1 += 8
        elif oi_p >= 2.5 and chg_pct > 0:
            p1 += 5
        elif abs(oi_p) >= 1.5 and chg_pct > 0.4:
            p1 += 3
        # Relative Volume Multiple (8 pts)
        if vol_ratio >= 2.0:
            p1 += 8
        elif vol_ratio >= 1.4:
            p1 += 6
        elif vol_ratio >= 1.1:
            p1 += 3
        p1 = min(30, p1)

        # Pillar 2: Option Chain & Runway (30 pts)
        p2 = 0
        near_pe_chg = float((oi_info or {}).get("near_pe_chg") or 0.0)
        near_ce_chg = float((oi_info or {}).get("near_ce_chg") or 0.0)
        pcr_val = (oi_info or {}).get("pcr")
        runway_pct = (oi_info or {}).get("call_wall_runway_pct")
        # Near-ATM Put writing vs Call unwinding (12 pts)
        if near_pe_chg > 0 and near_ce_chg < 0:
            p2 += 12
        elif near_pe_chg > 0 and near_pe_chg > near_ce_chg:
            p2 += 9
        elif near_ce_chg < 0:
            p2 += 6
        elif near_pe_chg > 0:
            p2 += 4
        # PCR zone (8 pts)
        if pcr_val is not None:
            if 0.85 <= pcr_val <= 1.45:
                p2 += 8
            elif (0.65 <= pcr_val < 0.85) or (1.45 < pcr_val <= 1.75):
                p2 += 5
            else:
                p2 += 2
        # % Distance to Call OI Wall / Runway (10 pts)
        if runway_pct is not None:
            if runway_pct >= 3.5:
                p2 += 10
            elif runway_pct >= 2.0:
                p2 += 7
            elif runway_pct >= 1.0:
                p2 += 4
            else:
                p2 += 0  # Pinned right under Call OI wall
        else:
            p2 += 4
        p2 = min(30, p2)

        # Pillar 3: Technical Alignment (25 pts)
        p3 = 0
        if above_vwap and tech.get("above_tdy_cpr") and tech.get("cpr_ascending"):
            p3 += 6
        elif above_vwap and (close >= cpr["tc"] or close >= cpr["pivot"]):
            p3 += 4
        elif above_vwap:
            p3 += 2
        # 50/200 EMA stack (6 pts)
        if tech.get("above_ema20") and tech.get("above_ema50") and tech.get("above_ema200") and tech.get("golden_cross"):
            p3 += 6
        elif tech.get("above_ema20") and tech.get("above_ema50") and tech.get("above_ema200"):
            p3 += 5
        elif tech.get("above_ema20") and tech.get("above_ema50"):
            p3 += 3
        # Supertrend (5 pts)
        if tech.get("st_bull"):
            p3 += 5
        # RSI(14) (4 pts)
        if 54 <= rsi14 <= 70:
            p3 += 4
        elif 48 <= rsi14 <= 75:
            p3 += 2
        # RS vs Nifty (4 pts)
        if rs_nifty >= 3.0:
            p3 += 4
        elif rs_nifty > 0.0:
            p3 += 2
        p3 = min(25, p3)

        # Pillar 4: Sector & Execution (15 pts)
        p4 = 0
        # Sector outperformance vs Nifty (6 pts)
        if sector_rs >= 1.0:
            p4 += 6
        elif sector_rs >= 0.0:
            p4 += 3
        # ATM Liquidity / Bid-Ask Tightness proxy (5 pts)
        atm_vol = float((oi_info or {}).get("atm_opt_vol") or 0.0)
        if atm_vol >= 5000 or (turnover_cr and turnover_cr >= 250):
            p4 += 5
        elif atm_vol >= 1500 or (turnover_cr and turnover_cr >= 100):
            p4 += 3
        else:
            p4 += 1
        # Healthy Futures Basis (4 pts)
        basis_pct = (oi_info or {}).get("basis_pct")
        if basis_pct is not None:
            if 0.05 <= basis_pct <= 0.85:
                p4 += 4
            elif -0.25 <= basis_pct <= 1.25:
                p4 += 2
        else:
            p4 += 2
        p4 = min(15, p4)

        score = p1 + p2 + p3 + p4
        if anns and any(a.get("tag") == "EVENT CAUTION" for a in anns):
            score = max(0, score - 8)
        pillars = {"fut_oi": p1, "opt_chain": p2, "tech": p3, "sector_exec": p4}
    else:
        # === CASH / SWING STOCK SCORING (Delivery % + FII/Institutional Buying + Tech + Sector) ===
        # Delivery % & Institutional Delivery Value (30 pts)
        d_pts = 0
        if deliv_pct is not None:
            if deliv_pct >= 60:
                d_pts += 16
            elif deliv_pct >= 48:
                d_pts += 12
            elif deliv_pct >= 40:
                d_pts += 8
            elif deliv_pct >= 32:
                d_pts += 4
        if deliv_val_cr is not None:
            if deliv_val_cr >= 50:
                d_pts += 14
            elif deliv_val_cr >= 20:
                d_pts += 10
            elif deliv_val_cr >= 8:
                d_pts += 6
            else:
                d_pts += 3
        d_pts = min(30, d_pts)

        # FII / Institutional Buying Signal (20 pts)
        fii_pts = 0
        has_bulk = bool(bulk_buyers)
        fii_net = (fii_flow or {}).get("fii_net_cr")
        if has_bulk:
            fii_pts += 10
            fii_tag = f"Bulk/Block Buy ({bulk_buyers[0][:18]})"
        if deliv_pct and deliv_pct >= 50 and vol_ratio >= 1.5 and chg_pct > 0.5:
            fii_pts += 10
            if not fii_tag:
                fii_tag = "Strong Inst. Accumulation"
        elif deliv_pct and deliv_pct >= 45 and vol_ratio >= 1.2 and chg_pct > 0.3:
            fii_pts += 6
            if not fii_tag:
                fii_tag = "Inst. Accumulation"
        if fii_net is not None and fii_net > 0 and rs_nifty > 1.5:
            fii_pts += 4
        fii_pts = min(20, fii_pts)

        # Technical Alignment (35 pts)
        t_pts = 0
        if above_vwap and tech.get("above_tdy_cpr") and tech.get("cpr_ascending"):
            t_pts += 8
        elif above_vwap:
            t_pts += 4
        if tech.get("above_ema20") and tech.get("above_ema50") and tech.get("above_ema200"):
            t_pts += 8 + (2 if tech.get("golden_cross") else 0)
        elif tech.get("above_ema20") and tech.get("above_ema50"):
            t_pts += 5
        if tech.get("st_bull"):
            t_pts += 6
        if 52 <= rsi14 <= 72:
            t_pts += 5
        if rs_nifty >= 3.0:
            t_pts += 6
        elif rs_nifty > 0:
            t_pts += 3
        t_pts = min(35, t_pts)

        # Sector & Fundamentals (15 pts)
        s_pts = 0
        if sector_rs >= 1.0:
            s_pts += 5
        elif sector_rs >= 0.0:
            s_pts += 2
        if (tech.get("roe_pct") or 0) >= 15:
            s_pts += 4
        if (tech.get("rev_growth_pct") or 0) >= 10:
            s_pts += 3
        if anns and not any(a.get("tag") == "EVENT CAUTION" for a in anns):
            s_pts += 3
        s_pts = min(15, s_pts)

        score = d_pts + fii_pts + t_pts + s_pts
        if anns and any(a.get("tag") == "EVENT CAUTION" for a in anns):
            score = max(0, score - 8)
        pillars = {"deliv": d_pts, "fii_inst": fii_pts, "tech": t_pts, "sector_fund": s_pts}

    # Technical summary
    cpr_tag = "Narrow Asc CPR" if (tech["cpr_narrow"] and tech["cpr_ascending"]) else (
        "Asc CPR" if tech["cpr_ascending"] else "CPR"
    )
    tech_bits = [f"{cpr_tag} {cpr['bc']}-{cpr['tc']} ({cpr['width_pct']}%)"]
    if tech.get("above_ema20") and tech.get("above_ema50") and tech.get("above_ema200"):
        tech_bits.append(">20/50/200 EMA" + (" (GC)" if tech.get("golden_cross") else ""))
    elif tech.get("above_ema20") and tech.get("above_ema50"):
        tech_bits.append(">20/50 EMA")
    tech_bits.append(f"RSI {tech.get('rsi14', '-')} | ST {'Bull' if tech.get('st_bull') else 'Mix'}")
    if vol_ratio >= 1.2:
        tech_bits.append(f"RVOL {vol_ratio}x")
    if deliv_pct is not None:
        tech_bits.append(f"Deliv {deliv_pct}%" + (f" (₹{deliv_val_cr}Cr)" if deliv_val_cr else ""))
    if is_fno and oi_info:
        oi_p = oi_info.get("oi_chg_pct", 0)
        tech_bits.append(f"Fut OI {oi_p:+.1f}% ({oi_lbl or 'OI'})")
        if oi_info.get("pcr") is not None:
            tech_bits.append(f"PCR {oi_info['pcr']}")
        if oi_info.get("call_wall") and oi_info.get("call_wall_runway_pct") is not None:
            tech_bits.append(f"CE Wall {int(oi_info['call_wall'])} ({oi_info['call_wall_runway_pct']:+.1f}%)")
        if oi_info.get("basis_pct") is not None:
            tech_bits.append(f"Basis {oi_info['basis_pct']:+.2f}%")

    fin_bits = [format_mcap(tech.get("mcap_cr"))]
    if tech.get("pe"):
        fin_bits.append(f"P/E {tech['pe']}")
    if tech.get("roe_pct") is not None:
        fin_bits.append(f"ROE {tech['roe_pct']:.0f}%")
    if tech.get("roce_pct") is not None:
        fin_bits.append(f"ROCE {tech['roce_pct']:.0f}%")
    if tech.get("rev_growth_pct") is not None:
        fin_bits.append(f"Rev {tech['rev_growth_pct']:+.0f}%")

    if anns:
        cat_text = f"[{anns[0]['tag']}] {anns[0]['text']}"
    elif fii_tag:
        cat_text = f"{fii_tag} · RS vs Nifty {rs_nifty:+.1f}% · Sec RS {sector_rs:+.1f}%"
    else:
        cat_text = (
            f"RS vs Nifty {rs_nifty:+.1f}% · Sec RS {sector_rs:+.1f}% · Turn ₹{turnover_cr} Cr"
            if turnover_cr
            else f"RS vs Nifty {rs_nifty:+.1f}% · Sec RS {sector_rs:+.1f}%"
        )

    return {
        "symbol": sym,
        "isin": isin,
        "instrument_key": f"NSE_EQ|{isin}" if isin else None,
        "sector": tech.get("sector", "Equity"),
        "close": close,
        "chg_pct": chg_pct,
        "high_52w": tech.get("high_52w"),
        "cpr_bc": cpr["bc"],
        "cpr_tc": cpr["tc"],
        "cpr_width_pct": cpr["width_pct"],
        "deliv_pct": deliv_pct,
        "deliv_val_cr": deliv_val_cr,
        "fii_inst_tag": fii_tag,
        "vol_ratio": tech.get("vol_ratio"),
        "oi_chg_pct": oi_info.get("oi_chg_pct") if oi_info else None,
        "oi_buildup": oi_lbl,
        "pcr": oi_info.get("pcr") if oi_info else None,
        "call_wall": oi_info.get("call_wall") if oi_info else None,
        "call_wall_runway_pct": oi_info.get("call_wall_runway_pct") if oi_info else None,
        "basis_pct": oi_info.get("basis_pct") if oi_info else None,
        "sector_rs": round(sector_rs, 2),
        "rs_vs_nifty": round(rs_nifty, 2),
        "pillars": pillars,
        "score": min(int(score), 100),
        "technical": " | ".join(tech_bits),
        "financials": " | ".join(fin_bits),
        "catalyst": cat_text,
        "trigger": trigger,
        "sl": sl,
        "t1": t1,
        "t2": t2,
        "live_ltp": None,
        "live_chg_pct": None,
        "live_status": "EOD READY",
    }


def run_intraday_refresh(out_path: str) -> None:
    """Refresh live LTP, Today's %, and Trigger/Target/SL status for tracked picks during market hours."""
    if not os.path.exists(out_path):
        print("[WARN] eod_radar.json not found — running full EOD scan instead.")
        run_eod_scan(out_path)
        return

    with open(out_path, "r", encoding="utf-8") as f:
        payload = json.load(f)

    all_rows = payload.get("fno_bullish", []) + payload.get("swing_bullish", [])
    syms = list(dict.fromkeys(r["symbol"] for r in all_rows if r.get("symbol")))
    if not syms:
        print("[WARN] No tracked symbols in eod_radar.json.")
        return

    yf_syms = [f"{s}.NS" for s in syms]
    data = yf.download(
        tickers=yf_syms,
        period="2d",
        interval="5m",
        group_by="ticker",
        auto_adjust=False,
        threads=True,
        progress=False,
    )
    single = len(yf_syms) == 1
    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")

    live_map: dict[str, dict[str, float]] = {}
    for sym, ysym in zip(syms, yf_syms):
        try:
            df = data.copy() if single else data[ysym].copy()
            if isinstance(df.columns, pd.MultiIndex):
                df.columns = df.columns.get_level_values(-1)
            df = df.dropna(subset=["Close", "High", "Low"])
            if df.empty:
                fi = yf.Ticker(ysym).fast_info
                last_p = fi.get("lastPrice") or fi.get("last_price")
                if not last_p:
                    continue
                ltp = round(float(last_p), 2)
                dh = round(float(fi.get("dayHigh") or fi.get("day_high") or ltp), 2)
                dl = round(float(fi.get("dayLow") or fi.get("day_low") or ltp), 2)
                live_map[sym] = {"ltp": ltp, "day_high": dh, "day_low": dl}
                continue
            c_col = df["Close"].iloc[:, 0] if isinstance(df["Close"], pd.DataFrame) else df["Close"]
            h_col = df["High"].iloc[:, 0] if isinstance(df["High"], pd.DataFrame) else df["High"]
            l_col = df["Low"].iloc[:, 0] if isinstance(df["Low"], pd.DataFrame) else df["Low"]
            ltp = round(float(c_col.iloc[-1]), 2)
            idx_ist = df.index.tz_convert(IST) if df.index.tz is not None else df.index
            tdy_mask = (idx_ist.strftime("%Y-%m-%d") == today_str)
            day_high = round(float(h_col[tdy_mask].max()), 2) if tdy_mask.any() else ltp
            day_low = round(float(l_col[tdy_mask].min()), 2) if tdy_mask.any() else ltp
            live_map[sym] = {"ltp": ltp, "day_high": day_high, "day_low": day_low}
        except Exception:
            continue

    def update_bucket(rows: list[dict[str, Any]]) -> None:
        for r in rows:
            m = live_map.get(r["symbol"])
            if not m:
                continue
            ltp = m["ltp"]
            base = float(r["close"])
            r["live_ltp"] = ltp
            r["live_chg_pct"] = round(((ltp - base) / max(base, 0.01)) * 100.0, 2)
            trig = float(r["trigger"])
            sl = float(r["sl"])
            t1 = float(r["t1"])
            t2 = float(r["t2"])
            if m["day_high"] >= t2 or ltp >= t2:
                r["live_status"] = "T2 HIT"
                r["intraday_pass"] = True
            elif m["day_high"] >= t1 or ltp >= t1:
                r["live_status"] = "T1 HIT"
                r["intraday_pass"] = True
            elif ltp <= sl:
                r["live_status"] = "SL HIT"
                r["intraday_pass"] = False
            elif ltp >= trig or m["day_high"] >= trig:
                r["live_status"] = "TRIGGERED"
                r["intraday_pass"] = True
            elif r["live_chg_pct"] < -0.5:
                r["live_status"] = "WEAK / SKIP"
                r["intraday_pass"] = False
            else:
                r["live_status"] = "WATCHING"
                r["intraday_pass"] = True

    update_bucket(payload.get("fno_bullish", []))
    update_bucket(payload.get("swing_bullish", []))
    def sort_key(r: dict[str, Any]) -> tuple:
        st = r.get("live_status", "EOD READY")
        rank = {"T2 HIT": 5, "T1 HIT": 4, "TRIGGERED": 3, "WATCHING": 2, "EOD READY": 2, "WEAK / SKIP": 1, "SL HIT": 0}.get(st, 1)
        return (rank, float(r.get("live_chg_pct") or 0.0), int(r.get("score") or 0))
    payload["fno_bullish"] = sorted(payload.get("fno_bullish", []), key=sort_key, reverse=True)
    payload["swing_bullish"] = sorted(payload.get("swing_bullish", []), key=sort_key, reverse=True)
    payload["live_updated_at_ist"] = now_ist.strftime("%d %b %Y, %I:%M %p IST")
    payload["scan_mode"] = "intraday_live_filter"
    payload["nifty"] = fetch_nifty_snapshot()

    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
    print(f"[DONE] Live intraday refresh complete for {len(live_map)}/{len(syms)} symbols at {payload['live_updated_at_ist']}")


def run_eod_scan(out_path: str) -> None:
    now_ist = datetime.now(IST)
    cand_dates = last_trading_dates(now_ist, max_back=5)
    sess = make_nse_session()

    bhav, scan_dt = fetch_bhavcopy_with_delivery(sess, cand_dates)
    if bhav.empty or scan_dt is None:
        raise RuntimeError("Could not download NSE sec_bhavdata_full CSV for recent trading days.")

    ban_list = fetch_fno_ban_list(sess, [scan_dt] + cand_dates)
    ban_set = set(ban_list)
    isin_map = fetch_isin_map(sess)
    fno_set, oi_map = fetch_fno_oi_map(sess, [scan_dt] + cand_dates)
    fii_flow = fetch_fii_dii_activity(sess)
    fii_fno = fetch_fii_fno_participant_oi(sess, [scan_dt] + cand_dates)
    fii_stats_cr = fetch_fii_derivatives_stats_cr(sess, [scan_dt] + cand_dates)
    if fii_stats_cr:
        fii_fno['stats_cr'] = fii_stats_cr
    bulk_buyers = fetch_bulk_block_buyers(sess)
    ann_map = fetch_corporate_announcements(sess, scan_dt)
    nifty = fetch_nifty_snapshot()

    bhav["PCT_CHG"] = ((bhav["CLOSE_PRICE"] - bhav["PREV_CLOSE"]) / bhav["PREV_CLOSE"].replace(0, pd.NA)) * 100.0
    bhav["CLOSE_POS"] = (bhav["CLOSE_PRICE"] - bhav["LOW_PRICE"]) / (bhav["HIGH_PRICE"] - bhav["LOW_PRICE"]).replace(0, pd.NA)
    bhav["IS_FNO"] = bhav["SYMBOL"].isin(fno_set)
    bhav["HAS_CAT"] = bhav["SYMBOL"].isin(ann_map.keys())

    # Anti-exhaustion Stage 1 pools (broad enough to catch quality RS leaders on choppy/red days)
    fno_pool = bhav[
        bhav["IS_FNO"]
        & (~bhav["SYMBOL"].isin(ban_set))
        & (bhav["PCT_CHG"] >= 0.3)
        & (bhav["PCT_CHG"] <= 4.5)
        & (bhav["CLOSE_POS"] >= 0.58)
        & (bhav["CLOSE_PRICE"] >= 50)
        & (bhav["DELIV_PER"].fillna(32) >= 32)
    ].copy()
    fno_pool["PRE_SCORE"] = (
        fno_pool["DELIV_PER"].fillna(35) * 0.25
        + (4.5 - (fno_pool["PCT_CHG"] - 1.6).abs()) * 2.0
        + fno_pool["HAS_CAT"].astype(int) * 4.0
    )
    fno_shortlist = fno_pool.sort_values("PRE_SCORE", ascending=False).head(50)

    swing_pool = bhav[
        (~bhav["IS_FNO"])
        & (bhav["PCT_CHG"] >= 0.4)
        & (bhav["PCT_CHG"] <= 5.5)
        & (bhav["CLOSE_POS"] >= 0.60)
        & (bhav["CLOSE_PRICE"] >= 40)
        & (bhav["TURNOVER_LACS"] >= 1000)
        & (bhav["DELIV_PER"].fillna(36) >= 36)
    ].copy()
    swing_pool["PRE_SCORE"] = (
        swing_pool["DELIV_PER"].fillna(38) * 0.28
        + (5.5 - (swing_pool["PCT_CHG"] - 2.0).abs()) * 1.8
        + swing_pool["HAS_CAT"].astype(int) * 5.0
    )
    swing_shortlist = swing_pool.sort_values("PRE_SCORE", ascending=False).head(60)

    all_short_syms = list(dict.fromkeys(list(fno_shortlist["SYMBOL"]) + list(swing_shortlist["SYMBOL"])))
    print(f"[INFO] Enriching {len(all_short_syms)} shortlisted stocks (from {len(bhav)} total NSE EQ stocks)...")
    upstox_tok = (os.environ.get("UPSTOX_ACCESS_TOKEN") or "").strip()
    if upstox_tok:
        print("[INFO] UPSTOX_ACCESS_TOKEN detected — using Upstox V3 Historical Candles + V2 Company Fundamentals API!")
        tech_map = enrich_with_upstox(all_short_syms, isin_map, upstox_tok, nifty.get("ret_20d_pct", 0.0))
        if len(tech_map) < max(5, len(all_short_syms) // 4):
            print("[WARN] Upstox returned few records — supplementing missing symbols from yfinance.")
            yf_fill = enrich_with_yfinance([s for s in all_short_syms if s not in tech_map], nifty.get("ret_20d_pct", 0.0))
            tech_map.update(yf_fill)
    else:
        print("[INFO] UPSTOX_ACCESS_TOKEN not set — using yfinance fallback for 1Y OHLCV & fundamentals.")
        tech_map = enrich_with_yfinance(all_short_syms, nifty.get("ret_20d_pct", 0.0))

    def passes_strict(t: dict[str, Any]) -> bool:
        return bool(
            t.get("above_ema20")
            and t.get("above_ema50")
            and t.get("st_bull")
            and t.get("macd_bull")
            and t.get("adx14", 0) >= 18.0
            and 55.0 <= t.get("rsi14", 50.0) <= 70.0
            and t.get("vol_ratio", 0) >= 1.15
            and t.get("rs_vs_nifty", -99.0) > 0.0
        )

    def passes_moderate(t: dict[str, Any]) -> bool:
        return bool(
            t.get("above_ema20")
            and t.get("st_bull")
            and 48.0 <= t.get("rsi14", 50.0) <= 70.0
            and t.get("vol_ratio", 0) >= 0.95
            and t.get("rs_vs_nifty", -99.0) > 0.0
        )

    nf_chg = nifty.get("chg_pct") if nifty.get("chg_pct") is not None else 0.0
    nf_ret20 = nifty.get("ret_20d_pct") if nifty.get("ret_20d_pct") is not None else 0.0
    bearish_regime = (nf_chg <= -0.5) or (nf_ret20 <= -2.0)
    regime_warning = (
        f"Bearish NIFTY regime ({nf_chg:+.2f}% 1D / {nf_ret20:+.1f}% 20D) — STRICT / RS LEADER picks listed first, topped up with WATCHLIST leaders to keep 10 F&O + 25 Swing ready."
        if bearish_regime
        else None
    )

    # Compute Sector RS vs Nifty across enriched stocks
    sec_buckets: dict[str, list[float]] = {}
    for sym_k, t_val in tech_map.items():
        sec_k = str(t_val.get("sector") or "Equity")
        sec_buckets.setdefault(sec_k, []).append(float(t_val.get("rs_vs_nifty") or 0.0))
    sector_rs_map = {k: round(sum(v) / max(len(v), 1), 2) for k, v in sec_buckets.items()}

    def collect_bucket(shortlist: pd.DataFrame, is_fno: bool, target_min: int) -> list[dict[str, Any]]:
        strict_hits, mod_hits, watch_hits = [], [], []
        seen = set()
        for _, row in shortlist.iterrows():
            sym = row["SYMBOL"]
            if sym not in tech_map or sym in seen:
                continue
            t = tech_map[sym]
            oi_i = oi_map.get(sym) if is_fno else None
            sec_rs = sector_rs_map.get(str(t.get("sector") or "Equity"), 0.0)
            rec = build_radar_record(
                row, t, oi_i, ann_map.get(sym, []),
                is_fno=is_fno, isin=isin_map.get(sym),
                sector_rs=sec_rs, bulk_buyers=bulk_buyers.get(sym), fii_flow=fii_flow,
            )
            # For F&O STRICT tier: also require positive runway (>=1.0% to Call wall) when option chain available
            fno_wall_ok = (not is_fno) or (rec.get("call_wall_runway_pct") is None) or (rec["call_wall_runway_pct"] >= 1.0)
            if passes_strict(t) and fno_wall_ok:
                rec["filter_tier"] = "STRICT"
                strict_hits.append(rec)
            elif passes_moderate(t):
                rec["filter_tier"] = "RS LEADER"
                mod_hits.append(rec)
            else:
                rec["filter_tier"] = "WATCHLIST"
                watch_hits.append(rec)
            seen.add(sym)
        strict_hits.sort(key=lambda x: (x["score"], x["chg_pct"]), reverse=True)
        mod_hits.sort(key=lambda x: (x["score"], x["chg_pct"]), reverse=True)
        watch_hits.sort(key=lambda x: (x["score"], x["chg_pct"]), reverse=True)
        # Always return at least target_min (10 F&O, 25 Swing): STRICT first -> RS LEADER -> WATCHLIST
        out = strict_hits + mod_hits
        if len(out) < target_min:
            out.extend(watch_hits[: target_min - len(out)])
        return out[:target_min] if len(out) > target_min else out

    fno_records = collect_bucket(fno_shortlist, is_fno=True, target_min=10)
    swing_records = collect_bucket(swing_shortlist, is_fno=False, target_min=25)

    fno_records.sort(key=lambda x: (x["score"], x["chg_pct"]), reverse=True)
    swing_records.sort(key=lambda x: (x["score"], x["chg_pct"]), reverse=True)

    target_dt = next_trading_date(scan_dt)
    payload = {
        "scan_date": scan_dt.strftime("%a, %d %b %Y"),
        "target_date": target_dt.strftime("%a, %d %b %Y"),
        "generated_at_ist": now_ist.strftime("%d %b %Y, %I:%M %p IST"),
        "live_updated_at_ist": None,
        "universe_scanned": int(len(bhav)),
        "fno_universe": int(len(fno_set)),
        "fno_ban_list": ban_list,
        "nifty": nifty,
        "fii_dii": fii_flow,
        "fii_fno": fii_fno,
        "scoring_model": "FNO_4PILLAR_100PT_V2",
        "regime": "BEARISH" if bearish_regime else "CONSTRUCTIVE",
        "regime_warning": regime_warning,
        "scan_mode": "eod_bhavcopy",
        "fno_bullish": fno_records[:12],
        "swing_bullish": swing_records[:25],
    }

    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)

    print(
        f"[DONE] Saved {out_path} | Universe: {len(bhav)} NSE EQ + {len(fno_set)} F&O | "
        f"Top F&O: {len(payload['fno_bullish'])}, Top Swing: {len(payload['swing_bullish'])}"
    )


def main() -> None:
    ap = argparse.ArgumentParser(description="Sparrow Analytics Full-Universe NSE EOD + Intraday Tracker")
    ap.add_argument("--intraday", action="store_true", help="Refresh live LTP & Trigger/Target/SL status only")
    args = ap.parse_args()
    out_path = os.environ.get("EOD_RADAR_OUT", "eod_radar.json")
    if args.intraday:
        run_intraday_refresh(out_path)
    else:
        run_eod_scan(out_path)


if __name__ == "__main__":
    main()
