"""
pa_scan_cloud.py — GitHub Actions용 PA 스캐너 (parquet 없음)

pa_scan.py 대비 변경사항:
  - parquet 제거: yfinance 로 price / ret1d 수집
  - iv30d: CBOE 30DTE ATM IV 보간 (OI 스냅샷에서 직접 계산)
            fallback: OI 가중평균 IV (기존과 동일)
  - Telegram 알림 추가

의존 패키지: yfinance, pandas, requests (pip install yfinance pandas)
"""

import os, sys, time
import pandas as pd
import numpy as np
from pathlib import Path
from datetime import date, timedelta, datetime, timezone
import urllib.request, urllib.error, json

try:
    import yfinance as yf
except ImportError:
    print("❌ yfinance 미설치 — pip install yfinance")
    sys.exit(1)

BASE_DIR = Path(__file__).parent
OI_DIR   = BASE_DIR / "oi_snapshots"

# ── 환경변수
TELEGRAM_TOKEN   = os.environ.get("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")
SCAN_DATE_ENV    = os.environ.get("SCAN_DATE", "").strip()

# ── PA 파라미터 (pa_scan.py 와 완전 동일)
IV30D_MIN       = 59.0
OI_CHG_MIN      = 2.0
RET1D_MAX       = -2.0
WGT_OTM_BASE    = 5.0
WGT_OTM_NODROP  = -0.5
PERSIST_MAX     = 2
VOL_OI_MIN      = 0.01
VOL_OI_MAX      = 1.0
MIN_TOTAL_C     = 500
MIN_PRICE       = 5.0
MIN_N_STR       = 3

# ★ 매주 업데이트: 실적발표 예정 종목
EARNS = set()


# ── 유틸 ──────────────────────────────────────────────────────────────────────

def dte_days(scan_str, exp_str):
    s = date.fromisoformat(scan_str)
    e = date.fromisoformat(exp_str)
    return (e - s).days


def cboe_iv30d(sym_calls, price, scan_date_str):
    """
    CBOE 스냅샷 콜 옵션으로 30DTE ATM IV 보간
    - 각 만기별 ATM(strike ≈ price) 콜 IV 추출
    - 30DTE 전후 두 만기 사이 선형 보간
    Returns: iv30d (%) or NaN
    """
    sub = sym_calls[sym_calls["iv"].notna() & (sym_calls["iv"] > 0)].copy()
    if len(sub) == 0:
        return np.nan

    sub["dte"] = sub["expiry"].apply(lambda e: dte_days(scan_date_str, e))

    exp_ivs = {}
    for exp, grp in sub.groupby("expiry"):
        d = grp["dte"].iloc[0]
        if d < 5:
            continue
        idx = (grp["strike"] - price).abs().idxmin()
        exp_ivs[d] = float(grp.loc[idx, "iv"]) * 100

    if not exp_ivs:
        return np.nan

    dtes  = sorted(exp_ivs.keys())
    below = [d for d in dtes if d <= 30]
    above = [d for d in dtes if d >  30]

    if below and above:
        d1, d2 = below[-1], above[0]
        w = (30 - d1) / (d2 - d1)
        return exp_ivs[d1] + w * (exp_ivs[d2] - exp_ivs[d1])
    elif below:
        return exp_ivs[below[-1]]
    else:
        return exp_ivs[above[0]]


def send_telegram(text):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        print("  (Telegram 미설정 — 출력만)")
        return
    url  = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    body = json.dumps({
        "chat_id":    TELEGRAM_CHAT_ID,
        "text":       text,
        "parse_mode": "HTML",
    }).encode()
    try:
        req = urllib.request.Request(
            url, data=body, headers={"Content-Type": "application/json"}
        )
        urllib.request.urlopen(req, timeout=10)
        print("  ✅ Telegram 발송 완료")
    except Exception as e:
        print(f"  ⚠️ Telegram 오류: {e}")


def fetch_prices_yfinance(symbols, scan_date_str):
    """
    yfinance 배치 다운로드 → {sym: {"price": float, "ret1d": float}}
    scan_date 종가 + 전일 대비 수익률
    """
    results = {}
    scan_d  = date.fromisoformat(scan_date_str)
    start   = (scan_d - timedelta(days=10)).isoformat()
    end     = (scan_d + timedelta(days=1)).isoformat()

    BATCH = 50
    total = len(symbols)
    print(f"    yfinance 수집 ({total}종목, 배치 {BATCH})...")

    for i in range(0, total, BATCH):
        batch = symbols[i:i + BATCH]
        if i % 500 == 0:
            print(f"      진행: {i}/{total}...", flush=True)
        try:
            raw = yf.download(
                batch, start=start, end=end,
                progress=False, threads=False, auto_adjust=True
            )
            if raw.empty:
                continue

            # Close 컬럼 추출 (단일/복수 티커 모두 처리)
            if isinstance(raw.columns, pd.MultiIndex):
                close = raw["Close"]
            else:
                close = raw[["Close"]].rename(columns={"Close": batch[0]})

            close.index = pd.to_datetime(close.index).tz_localize(None).normalize()
            avail = close[close.index <= pd.Timestamp(scan_date_str)]
            if len(avail) < 2:
                continue

            today_row = avail.iloc[-1]
            prev_row  = avail.iloc[-2]

            for sym in batch:
                if sym not in today_row.index:
                    continue
                p = float(today_row[sym])
                q = float(prev_row[sym]) if sym in prev_row.index else np.nan
                if pd.isna(p) or p <= 0:
                    continue
                ret1d = (p - q) / q * 100 if not pd.isna(q) and q > 0 else np.nan
                results[sym] = {"price": p, "ret1d": ret1d}

        except Exception as e:
            # 배치 오류는 무시하고 계속
            pass

        time.sleep(0.1)

    print(f"    yfinance 완료: {len(results)}종목")
    return results


# ── 메인 ─────────────────────────────────────────────────────────────────────

def main():
    # ── 1. 스캔 날짜 결정
    all_dates = sorted([
        f.name.replace(".csv.gz", "")
        for f in OI_DIR.glob("*.csv.gz")
        if ".failed" not in f.name
    ])
    if not all_dates:
        print("❌ OI 스냅샷 없음. collect_oi_cloud.py 를 먼저 실행하세요.")
        sys.exit(1)

    SCAN_DATE = SCAN_DATE_ENV if SCAN_DATE_ENV else all_dates[-1]
    if SCAN_DATE not in all_dates:
        print(f"❌ {SCAN_DATE}.csv.gz 없음. 사용 가능: {all_dates[-3:]}")
        sys.exit(1)

    dates_upto = [d for d in all_dates if d <= SCAN_DATE]
    PREV_DATE  = dates_upto[-2] if len(dates_upto) >= 2 else None

    print(f"\n{'='*62}")
    print(f"  PA 스캐너 (Cloud) — 스캔 날짜: {SCAN_DATE}")
    print(f"  스냅샷 {len(dates_upto)}개 ({dates_upto[0]} ~ {SCAN_DATE})")
    print(f"{'='*62}")

    # ── 2. OI 스냅샷 로드 (persist 계산용)
    print("\n[1] OI 스냅샷 로드...")
    snaps = {}
    for d in dates_upto:
        p = OI_DIR / f"{d}.csv.gz"
        if p.exists():
            snaps[d] = pd.read_csv(p, compression="gzip")
    print(f"    {len(snaps)}개 로드 완료")

    # ── 3. persist 계산 (pa_scan.py 와 동일)
    print("\n[2] persist 계산...")
    persist_tracker = {}
    for d in dates_upto:
        if d not in snaps:
            continue
        calls_d = snaps[d][snaps[d]["type"] == "C"]
        for sym, dc in calls_d.groupby("symbol"):
            str_oi = dc.groupby("strike")["open_interest"].sum()
            if len(str_oi) == 0:
                continue
            top1 = str_oi.idxmax()
            prev = persist_tracker.get(sym)
            if prev is not None and prev[0] == top1:
                persist_tracker[sym] = (top1, prev[1] + 1)
            else:
                persist_tracker[sym] = (top1, 1)
    print(f"    {len(persist_tracker)}종목 완료")

    # ── 4. 오늘 스냅샷
    snap_today  = snaps[SCAN_DATE]
    calls_today = snap_today[snap_today["type"] == "C"].copy()
    calls_prev  = (snaps[PREV_DATE][snaps[PREV_DATE]["type"] == "C"]
                   if PREV_DATE and PREV_DATE in snaps else pd.DataFrame())

    # OI가중 IV (iv30d fallback)
    calls_iv = calls_today[
        calls_today["iv"].notna() &
        (calls_today["iv"] > 0) &
        (calls_today["open_interest"] > 0)
    ]
    iv_snap = (
        calls_iv.groupby("symbol").apply(
            lambda x: (x["iv"] * x["open_interest"]).sum() / x["open_interest"].sum()
        ) * 100
    )

    # ── 5. yfinance 가격 수집
    print("\n[3] yfinance 가격 수집...")
    all_syms   = sorted(calls_today["symbol"].unique().tolist())
    price_data = fetch_prices_yfinance(all_syms, SCAN_DATE)

    # ── 6. 피쳐 계산
    print("\n[4] 피쳐 계산 및 PA 필터...")
    records = []

    for sym, dc in calls_today.groupby("symbol"):
        total_c = float(dc["open_interest"].sum())
        if total_c < MIN_TOTAL_C:
            continue
        if sym in EARNS:
            continue

        pd_row = price_data.get(sym)
        if pd_row is None:
            continue
        price = pd_row["price"]
        ret1d = pd_row["ret1d"]
        if np.isnan(price) or price < MIN_PRICE:
            continue

        str_oi = dc.groupby("strike")["open_interest"].sum()
        n_str  = int((str_oi > 0).sum())
        if n_str < MIN_N_STR:
            continue

        # oi_chg
        pc = calls_prev[calls_prev["symbol"] == sym] if len(calls_prev) > 0 else pd.DataFrame()
        prev_total = float(pc["open_interest"].sum()) if len(pc) > 0 else np.nan
        oi_chg = ((total_c - prev_total) / max(prev_total, 1.0) * 100
                  if not np.isnan(prev_total) else np.nan)

        # wgt_otm (pa_scan.py 와 동일)
        wgt_strike = (dc["strike"] * dc["open_interest"]).sum() / total_c
        wgt_otm    = (wgt_strike - price) / price * 100

        # persist
        persist = persist_tracker.get(sym, (None, 1))[1]

        # vol_oi_top1
        top1_str = str_oi.idxmax()
        dc_top1  = dc[dc["strike"] == top1_str]
        oi_top1  = float(dc_top1["open_interest"].sum())
        vol_oi_top1 = float(dc_top1["volume"].sum()) / oi_top1 if oi_top1 > 0 else 0.0
        if vol_oi_top1 >= VOL_OI_MAX:
            continue

        # iv30d: CBOE 30DTE 보간 → fallback: OI가중 평균
        iv30d_cboe = cboe_iv30d(dc, price, SCAN_DATE)
        iv30d_snap = float(iv_snap.get(sym, np.nan))
        iv30d = iv30d_cboe if not np.isnan(iv30d_cboe) else iv30d_snap
        if np.isnan(iv30d) or iv30d > 300:
            continue

        records.append({
            "sym":         sym,
            "price":       round(price, 2),
            "ret1d":       round(ret1d, 2) if not np.isnan(ret1d) else np.nan,
            "oi_chg":      round(oi_chg, 1) if not np.isnan(oi_chg) else np.nan,
            "iv30d":       round(iv30d, 1),
            "wgt_otm":     round(wgt_otm, 2),
            "persist":     persist,
            "vol_oi_top1": round(vol_oi_top1, 3),
            "total_c":     int(total_c),
        })

    df = pd.DataFrame(records)
    print(f"    유동성 통과: {len(df)}종목")

    # ── 7. PA 필터
    if len(df) == 0:
        msg = f"📊 PA 스캔 {SCAN_DATE}\n\n조건 충족 종목 없음"
        print(msg)
        send_telegram(msg)
        return

    PA_BASE   = (df["iv30d"]      >= IV30D_MIN)   & \
                (df["oi_chg"]     >= OI_CHG_MIN)  & \
                (df["ret1d"]      <= RET1D_MAX)   & \
                (df["wgt_otm"]    <= WGT_OTM_BASE)
    PA_ELITE  = PA_BASE & (df["persist"] <= PERSIST_MAX) & (df["vol_oi_top1"] >  VOL_OI_MIN)
    PA_NODROP = PA_BASE & (df["persist"] <= PERSIST_MAX) & (df["wgt_otm"]     <= WGT_OTM_NODROP)
    PA_SUPER  = PA_ELITE & PA_NODROP

    # ── 8. 출력 + Telegram
    print(f"\n{'='*62}")
    print(f"  PA 스캔 {SCAN_DATE}")
    print(f"  ELITE:{PA_ELITE.sum()}  SUPER:{PA_SUPER.sum()}  NODROP:{PA_NODROP.sum()}")
    print(f"{'='*62}")

    tg_lines = [
        f"📊 <b>PA 스캔 {SCAN_DATE}</b>",
        f"ELITE:{PA_ELITE.sum()}  SUPER:{PA_SUPER.sum()}  NODROP:{PA_NODROP.sum()}",
        "",
    ]

    HDR = (f"  {'sym':<6}  {'price':>7}  {'ret1d':>6}  "
           f"{'oi_chg':>7}  {'iv30d':>6}  {'wgt_otm':>8}  {'per':>3}  {'vol_oi':>7}")
    SEP = "  " + "-" * 65

    sections = [
        ("⭐ PA_ELITE only  [1순위 — 풀사이즈]", PA_ELITE & ~PA_SUPER, "⭐ <b>ELITE</b>"),
        ("🏆 PA_SUPER       [2순위 — 풀사이즈]", PA_SUPER,              "🏆 <b>SUPER</b>"),
        ("🛡  PA_NODROP only [3순위 — 하프사이즈]", PA_NODROP & ~PA_SUPER, "🛡 <b>NODROP</b>"),
    ]

    any_hit = False
    for title, mask, tg_header in sections:
        sub = df[mask].sort_values("oi_chg", ascending=False)
        if mask.sum() == 0:
            print(f"\n[{title}]  없음")
            continue
        any_hit = True
        print(f"\n[{title}]  {mask.sum()}종목")
        print(HDR)
        print(SEP)
        tg_lines.append(tg_header)
        for _, row in sub.iterrows():
            # 콘솔
            ret_s = f"{row['ret1d']:>+6.1f}%" if not pd.isna(row["ret1d"]) else "   N/A"
            oi_s  = f"{row['oi_chg']:>+7.1f}%" if not pd.isna(row["oi_chg"]) else "    N/A"
            print(f"  {row['sym']:<6}  {row['price']:>7.2f}  {ret_s}  {oi_s}  "
                  f"{row['iv30d']:>6.1f}%  {row['wgt_otm']:>+8.2f}%  "
                  f"{int(row['persist']):>3}  {row['vol_oi_top1']:>7.3f}")
            # Telegram
            ret_tg = f"{row['ret1d']:+.1f}%" if not pd.isna(row["ret1d"]) else "N/A"
            oi_tg  = f"{row['oi_chg']:+.0f}%" if not pd.isna(row["oi_chg"]) else "N/A"
            tg_lines.append(
                f"  {row['sym']}  ${row['price']:.0f}"
                f"  ret:{ret_tg}  oi:{oi_tg}"
                f"  iv:{row['iv30d']:.0f}%"
                f"  wgt:{row['wgt_otm']:+.1f}%"
                f"  p{int(row['persist'])}"
            )
        tg_lines.append("")

    if not any_hit:
        msg = f"📊 PA 스캔 {SCAN_DATE}\n\n조건 충족 종목 없음"
        print("\n  → 조건 충족 종목 없음")
        send_telegram(msg)
        return

    print(f"\n{'='*62}")
    print(f"  ※ iv30d: CBOE 30DTE 보간 (fallback: OI가중 IV)")
    print(f"  ※ price/ret1d: yfinance")
    print(f"{'='*62}\n")

    send_telegram("\n".join(tg_lines))


if __name__ == "__main__":
    main()
