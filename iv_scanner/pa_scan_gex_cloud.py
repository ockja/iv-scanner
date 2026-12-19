"""
pa_scan_gex_cloud.py — GitHub Actions용 PA + GEX 스캐너

pa_scan_cloud.py 대비 추가사항:
  - GEX 필터 (전 클래스 공통):
      Net GEX > 0  (콜GEX > 풋GEX)
      PCR < 2.0    (풋OI / 콜OI < 2.0)
  - Telegram 메시지에 감마월·무게중심·PCR 포함
  - 조건별 깔때기(funnel) 진단: 로그 + '조건 충족 없음' 텔레그램 메시지에 숫자 포함

의존 패키지: yfinance, pandas, requests
"""

import os, sys, time
from collections import Counter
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

# ── PA 파라미터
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

# ── GEX 필터 파라미터
PCR_MAX = 2.0

# ★ 매주 업데이트: 실적발표 예정 종목
EARNS = set()

# ── 유틸 ──────────────────────────────────────────────────────────────────────

def dte_days(scan_str, exp_str):
    return (date.fromisoformat(exp_str) - date.fromisoformat(scan_str)).days

def cboe_iv30d(sym_calls, price, scan_date_str):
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

def compute_gex_metrics(sym_data, price, scan_date_str):
    """OI 스냅샷 한 종목 데이터로 GEX 지표 계산"""
    calls = sym_data[sym_data["type"] == "C"].copy()
    puts  = sym_data[sym_data["type"] == "P"].copy()

    # PCR
    total_call_oi = float(calls["open_interest"].sum())
    total_put_oi  = float(puts["open_interest"].sum())
    pcr = total_put_oi / total_call_oi if total_call_oi > 0 else 999.0

    # Net GEX
    gex_data = sym_data[
        sym_data["gamma"].notna() &
        (sym_data["gamma"] > 0) &
        (sym_data["open_interest"] > 0)
    ].copy()
    if "expiry" in gex_data.columns:
        gex_data["dte_val"] = gex_data["expiry"].apply(
            lambda e: dte_days(scan_date_str, str(e))
        )
        gex_data = gex_data[gex_data["dte_val"] >= 3]

    if len(gex_data) > 0:
        gex_data["gex_signed"] = gex_data.apply(
            lambda r: r["gamma"] * r["open_interest"] * 100 * (1 if r["type"] == "C" else -1),
            axis=1
        )
        net_gex = float(gex_data["gex_signed"].sum())
    else:
        net_gex = 0.0

    # 콜 GEX 프로파일
    calls2 = calls[
        calls["gamma"].notna() &
        (calls["gamma"] > 0) &
        (calls["open_interest"] > 0)
    ].copy()
    if "expiry" in calls2.columns and len(calls2) > 0:
        calls2["dte_val"] = calls2["expiry"].apply(
            lambda e: dte_days(scan_date_str, str(e))
        )
        calls2 = calls2[calls2["dte_val"] >= 3]

    wall1_upside = centroid_upside = np.nan
    wall1 = np.nan

    if len(calls2) > 0:
        calls2["gex"] = calls2["gamma"] * calls2["open_interest"] * 100
        gex_by_str = calls2.groupby("strike")["gex"].sum()
        total_gex  = float(gex_by_str.sum())

        if total_gex > 0:
            wall1        = float(gex_by_str.idxmax())
            wall1_upside = (wall1 - price) / price * 100

            above_price = gex_by_str[gex_by_str.index >= price * 0.98]
            if len(above_price) > 0 and above_price.sum() > 0:
                centroid = float(
                    (np.array(above_price.index, dtype=float) * above_price.values).sum()
                    / above_price.sum()
                )
                centroid_upside = (centroid - price) / price * 100

    return {
        "wall1":           wall1,
        "wall1_upside":    round(wall1_upside,    1) if not np.isnan(wall1_upside)    else np.nan,
        "centroid_upside": round(centroid_upside, 1) if not np.isnan(centroid_upside) else np.nan,
        "net_gex":         round(net_gex, 0),
        "net_gex_pos":     net_gex > 0,
        "pcr":             round(pcr, 2),
    }

def gex_filter_pass(gex):
    """Net GEX > 0 AND PCR < 2.0"""
    if not gex["net_gex_pos"]:
        return False, f"NetGEX음수({gex['net_gex']:+,.0f})"
    if gex["pcr"] >= PCR_MAX:
        return False, f"PCR={gex['pcr']:.2f}(≥{PCR_MAX})"
    return True, f"NetGEX+,PCR={gex['pcr']:.2f}"

def priority_score(r):
    """진입 우선순위 점수 (높을수록 우선)
    산식:
      클래스    : SUPER=6, ELITE=4, NODROP=2
      centroid  : 5%당 1pt, 최대 4pt  (감마 저항 전 여력)
      iv30d     : 30%당 1pt, 최대 3pt (비정상 활동 강도)
      oi_chg    : 10%당 1pt, 최대 3pt (매집 적극성)
      persist≤1 : +1pt                (신선한 신호)
      ret1d<-4% : +1pt                (강한 oversold)
      pcr<1.0   : +1pt                (풋 압력 거의 없음)
    """
    cls_pts     = {"SUPER": 6, "ELITE": 4, "NODROP": 2}.get(r["cls"], 0)
    cen         = r.get("centroid_upside", np.nan)
    cen_pts     = min(float(cen) / 5.0, 4.0) if not pd.isna(cen) else 0.0
    iv_pts      = min((r["iv30d"] - 59.0) / 30.0, 3.0)
    oi          = r.get("oi_chg", np.nan)
    oi_pts      = min(float(oi) / 10.0, 3.0) if not pd.isna(oi) else 0.0
    persist_pts = 1.0 if r["persist"] <= 1 else 0.0
    ret         = r.get("ret1d", np.nan)
    ret_pts     = 1.0 if not pd.isna(ret) and float(ret) < -4.0 else 0.0
    pcr_pts     = 1.0 if r["pcr"] < 1.0 else 0.0
    return cls_pts + cen_pts + iv_pts + oi_pts + persist_pts + ret_pts + pcr_pts

def build_priority_block(ranked):
    """우선순위 요약 + 자연어 해설 블록 생성"""
    lines = [
        "──────────────────────",
        "📋 <b>진입 우선순위</b>",
        "──────────────────────",
    ]

    for i, r in enumerate(ranked, 1):
        sym  = r["sym"]
        cls  = r["cls"]
        size = "하프사이즈" if cls == "NODROP" else "풀사이즈"
        stars = {"SUPER": "★★★", "ELITE": "★★", "NODROP": "★"}.get(cls, "")

        ret = r.get("ret1d", np.nan)
        oi  = r.get("oi_chg", np.nan)
        cen = r.get("centroid_upside", np.nan)

        # 어제 하락 + OI 설명
        if not pd.isna(ret):
            ret_v = float(ret)
            if ret_v < -5:
                drop_msg = f"{ret_v:+.1f}% 급락 후 콜 매집"
            elif ret_v < -3:
                drop_msg = f"{ret_v:+.1f}% 하락 후 콜 매집"
            else:
                drop_msg = f"{ret_v:+.1f}% 하락 + 콜 신호"
        else:
            drop_msg = "콜 매집 신호"

        if not pd.isna(oi):
            oi_v   = float(oi)
            oi_adv = "적극" if oi_v > 10 else "소폭"
            drop_msg += f" ({oi_adv} {oi_v:+.0f}%)"

        # 상승 여력 설명
        if not pd.isna(cen):
            cen_v = float(cen)
            if cen_v > 15:
                room_msg = f"감마 여력 {cen_v:+.1f}% (충분)"
            elif cen_v > 8:
                room_msg = f"감마 여력 {cen_v:+.1f}%"
            else:
                room_msg = f"감마 여력 {cen_v:+.1f}% (제한적)"
        else:
            room_msg = "여력 N/A"

        # 클래스별 근거 설명
        if cls == "SUPER":
            note = "콜OI 급증 + 가격방어 동시 충족 → 최강 신호"
        elif cls == "ELITE":
            note = "스마트머니 콜 집중 (거래량 수반) → 강한 신호"
        else:
            note = "현재가 아래 콜 집중 (지지선 형성) → 보수적 신호"

        lines.append(f"<b>#{i} {sym}</b>  [{cls}] {stars}")
        lines.append(f"  {drop_msg}")
        lines.append(f"  {room_msg}  PCR {r['pcr']:.2f}")
        lines.append(f"  {note}")
        lines.append(f"  → <b>{size} 진입 고려</b>")
        if i < len(ranked):
            lines.append("")

    return lines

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
    results = {}
    scan_d  = date.fromisoformat(scan_date_str)
    start   = (scan_d - timedelta(days=10)).isoformat()
    end     = (scan_d + timedelta(days=1)).isoformat()
    BATCH   = 50
    total   = len(symbols)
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
        except Exception:
            pass
        time.sleep(0.1)

    print(f"    yfinance 완료: {len(results)}종목")
    return results

# ── 메인 ─────────────────────────────────────────────────────────────────────

def oi_chg_history(snaps, dates):
    """진단: 스냅샷 전체에 대해 날짜별 oi_chg 분포 (이미 로드된 snaps 재사용)
    gap=직전 스냅샷과의 달력 간격(일), same=콜OI합이 전일과 완전히 같은 종목 비율(%),
    n2=oi_chg가 OI_CHG_MIN 이상인 종목 수"""
    totals = {}
    for d in dates:
        if d in snaps:
            c = snaps[d][snaps[d]["type"] == "C"]
            totals[d] = c.groupby("symbol")["open_interest"].sum()
    ds = [d for d in dates if d in totals]
    rows = []
    for i in range(1, len(ds)):
        d, pv_d = ds[i], ds[i - 1]
        gap = (date.fromisoformat(d) - date.fromisoformat(pv_d)).days
        cur, prev = totals[d], totals[pv_d]
        idx = cur[cur >= MIN_TOTAL_C].index
        p = prev.reindex(idx)
        ok = p.notna()
        c_ = cur[idx][ok]
        p_ = p[ok]
        if len(c_) == 0:
            continue
        chg = (c_ - p_) / p_.clip(lower=1.0) * 100
        rows.append({
            "date": d,
            "gap":  gap,
            "n":    int(len(chg)),
            "med":  float(chg.median()),
            "p95":  float(chg.quantile(0.95)),
            "same": float((c_ == p_).mean() * 100),
            "n2":   int((chg >= OI_CHG_MIN).sum()),
        })
    return rows

def contract_pair_diag(snaps, dates, n_pairs=6):
    """진단: 최근 연속 스냅샷 쌍에서 같은 계약끼리 volume/open_interest/iv가 몇 % 같은지.
    - OI만 같고 volume/iv는 다르면 → OI 필드만 갱신 안 됨
    - 셋 다 같으면 → 응답 전체가 캐시/복사된 값
    - 셋 다 다르면 → 정상 갱신"""
    ds = [d for d in dates if d in snaps]
    out = []
    for i in range(max(1, len(ds) - n_pairs), len(ds)):
        a, b = snaps[ds[i - 1]], snaps[ds[i]]
        if "contract" in a.columns and "contract" in b.columns:
            key = ["contract"]
        else:
            key = ["symbol", "expiry", "strike", "type"]
        cols = [c for c in ("volume", "open_interest", "iv")
                if c in a.columns and c in b.columns]
        a2 = a[key + cols].drop_duplicates(key)
        b2 = b[key + cols].drop_duplicates(key)
        m = a2.merge(b2, on=key, suffixes=("_a", "_b"))
        rec = {"d0": ds[i - 1], "d1": ds[i],
               "n_a": int(len(a2)), "n_b": int(len(b2)), "m": int(len(m))}
        for c in cols:
            x, y = m[c + "_a"], m[c + "_b"]
            both = x.notna() & y.notna()
            if int(both.sum()) == 0:
                rec[c] = np.nan
                continue
            if c == "iv":
                eq = np.isclose(x[both].astype(float).to_numpy(),
                                y[both].astype(float).to_numpy(),
                                rtol=0.0, atol=1e-9)
            else:
                eq = (x[both] == y[both]).to_numpy()
            rec[c] = float(np.mean(eq) * 100)
        out.append(rec)
    return out

def main():
    # ── 1. 스캔 날짜 결정
    all_dates = sorted([
        f.name.replace(".csv.gz", "")
        for f in OI_DIR.glob("*.csv.gz")
        if ".failed" not in f.name
    ])
    if not all_dates:
        print("❌ OI 스냅샷 없음.")
        sys.exit(1)

    SCAN_DATE = SCAN_DATE_ENV if SCAN_DATE_ENV else all_dates[-1]
    if SCAN_DATE not in all_dates:
        print(f"❌ {SCAN_DATE}.csv.gz 없음. 사용 가능: {all_dates[-3:]}")
        sys.exit(1)

    dates_upto = [d for d in all_dates if d <= SCAN_DATE]
    PREV_DATE  = dates_upto[-2] if len(dates_upto) >= 2 else None

    now_kst = datetime.now(timezone.utc) + timedelta(hours=9)
    print(f"\n{'='*64}")
    print(f"  PA + GEX 스캐너 (Cloud)")
    print(f"  실행: {now_kst.strftime('%Y-%m-%d %H:%M')} KST")
    print(f"  스캔 날짜: {SCAN_DATE}  (전일: {PREV_DATE})")
    print(f"  스냅샷 {len(dates_upto)}개 ({dates_upto[0]} ~ {SCAN_DATE})")
    print(f"{'='*64}")

    # ── 2. OI 스냅샷 로드
    print("\n[1] OI 스냅샷 로드...")
    snaps = {}
    for d in dates_upto:
        p = OI_DIR / f"{d}.csv.gz"
        if p.exists():
            snaps[d] = pd.read_csv(p, compression="gzip")
    print(f"    {len(snaps)}개 로드 완료")

    # ── 3. persist 계산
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

    # ── 6. 피쳐 계산 + PA 분류 + GEX 필터
    print("\n[4] 피쳐 계산 + PA 분류 + GEX 필터...")

    pa_signals   = []
    gex_passed   = []
    gex_rejected = []
    funnel       = Counter()   # 진단용: 조건별 통과 수

    for sym, dc in calls_today.groupby("symbol"):
        funnel["0 전체종목"] += 1
        total_c = float(dc["open_interest"].sum())
        if total_c < MIN_TOTAL_C or sym in EARNS:
            continue
        funnel["1 콜OI합500이상·실적제외"] += 1

        pd_row = price_data.get(sym)
        if pd_row is None:
            continue
        price = pd_row["price"]
        ret1d = pd_row["ret1d"]
        if np.isnan(price) or price < MIN_PRICE:
            continue
        funnel["2 가격확보·5달러이상"] += 1

        str_oi = dc.groupby("strike")["open_interest"].sum()
        if int((str_oi > 0).sum()) < MIN_N_STR:
            continue
        funnel["3 행사가3개이상"] += 1

        # oi_chg
        pc         = calls_prev[calls_prev["symbol"] == sym] if len(calls_prev) > 0 else pd.DataFrame()
        prev_total = float(pc["open_interest"].sum()) if len(pc) > 0 else np.nan
        oi_chg     = ((total_c - prev_total) / max(prev_total, 1.0) * 100
                      if not np.isnan(prev_total) else np.nan)

        # wgt_otm
        wgt_strike = (dc["strike"] * dc["open_interest"]).sum() / total_c
        wgt_otm    = (wgt_strike - price) / price * 100

        # persist
        persist = persist_tracker.get(sym, (None, 1))[1]

        # vol_oi_top1
        top1_str    = str_oi.idxmax()
        dc_top1     = dc[dc["strike"] == top1_str]
        oi_top1     = float(dc_top1["open_interest"].sum())
        vol_oi_top1 = float(dc_top1["volume"].sum()) / oi_top1 if oi_top1 > 0 else 0.0
        if vol_oi_top1 >= VOL_OI_MAX:
            continue
        funnel["4 vol_oi_top1 1미만"] += 1

        # iv30d
        iv30d_cboe = cboe_iv30d(dc, price, SCAN_DATE)
        iv30d_snap = float(iv_snap.get(sym, np.nan))
        iv30d = iv30d_cboe if not np.isnan(iv30d_cboe) else iv30d_snap
        if np.isnan(iv30d) or iv30d > 300:
            continue
        funnel["5 iv30d유효"] += 1

        # PA 조건 체크
        pa_base = (
            not np.isnan(iv30d)  and iv30d  >= IV30D_MIN  and
            not np.isnan(oi_chg) and oi_chg >= OI_CHG_MIN and
            not np.isnan(ret1d)  and ret1d  <= RET1D_MAX  and
            wgt_otm <= WGT_OTM_BASE
        )

        # 진단: 조건별 단독/누적 통과 수 + NaN 수
        c_iv  = bool(iv30d >= IV30D_MIN)
        c_oi  = (not np.isnan(oi_chg)) and bool(oi_chg >= OI_CHG_MIN)
        c_ret = (not np.isnan(ret1d)) and bool(ret1d <= RET1D_MAX)
        c_otm = bool(wgt_otm <= WGT_OTM_BASE)
        funnel["i1 iv30d59이상(단독)"]   += int(c_iv)
        funnel["i2 oi_chg2%이상(단독)"]  += int(c_oi)
        funnel["i3 ret1d-2%이하(단독)"]  += int(c_ret)
        funnel["i4 wgt_otm5%이하(단독)"] += int(c_otm)
        funnel["n1 oi_chg NaN"]          += int(bool(np.isnan(oi_chg)))
        funnel["n2 ret1d NaN"]           += int(bool(np.isnan(ret1d)))
        funnel["6a iv30d59이상"]         += int(c_iv)
        funnel["6b +oi_chg2%이상"]       += int(c_iv and c_oi)
        funnel["6c +ret1d-2%이하"]       += int(c_iv and c_oi and c_ret)
        funnel["6d +wgt_otm5%이하"]      += int(c_iv and c_oi and c_ret and c_otm)

        if not pa_base:
            continue
        funnel["7 PA base통과"] += 1

        pa_elite  = (vol_oi_top1 > VOL_OI_MIN) and (persist <= PERSIST_MAX)
        pa_nodrop = (wgt_otm <= WGT_OTM_NODROP) and (persist <= PERSIST_MAX)
        pa_super  = pa_elite and pa_nodrop

        if pa_super:
            cls = "SUPER"
        elif pa_elite:
            cls = "ELITE"
        elif pa_nodrop:
            cls = "NODROP"
        else:
            continue

        funnel["8 " + cls] += 1

        # GEX 계산
        sym_data = snap_today[snap_today["symbol"] == sym]
        gex = compute_gex_metrics(sym_data, price, SCAN_DATE)

        rec = {
            "sym":         sym,
            "cls":         cls,
            "price":       round(price, 2),
            "ret1d":       round(ret1d, 2)       if not np.isnan(ret1d)   else np.nan,
            "oi_chg":      round(oi_chg, 1)      if not np.isnan(oi_chg)  else np.nan,
            "iv30d":       round(iv30d, 1),
            "wgt_otm":     round(wgt_otm, 2),
            "persist":     persist,
            "vol_oi_top1": round(vol_oi_top1, 3),
            **gex,
        }
        pa_signals.append(rec)

        passed, reason = gex_filter_pass(gex)
        if passed:
            gex_passed.append({**rec, "gex_reason": reason})
        else:
            gex_rejected.append({**rec, "gex_reason": reason})

    funnel_lines = [f"  {k}: {v}" for k, v in sorted(funnel.items())]
    print("\n    ── 조건별 깔때기 (진단) ──")
    for _ln in funnel_lines:
        print("   " + _ln)
    hist_rows = oi_chg_history(snaps, dates_upto)
    print("\n    ── 날짜별 oi_chg 분포 (진단) ──")
    print("      date        gap     n    med%   p95%  same%   n2")
    for h in hist_rows:
        flag = "  ◀공백" if h["gap"] > 4 else ""
        print(f"      {h['date']}  {h['gap']:>3}  {h['n']:>4}  {h['med']:>6.2f} "
              f"{h['p95']:>6.2f}  {h['same']:>5.1f}  {h['n2']:>3}{flag}")
    hist_tg = ["", "oi_chg 분포 (최근 10일)  gap/med%/same%/n2",
               "<pre>"]
    for h in hist_rows[-10:]:
        hist_tg.append(f"{h['date'][5:]} g{h['gap']} {h['med']:+.1f} "
                       f"{h['same']:.0f}% n2:{h['n2']}")
    hist_tg.append("</pre>")

    pair_rows = contract_pair_diag(snaps, dates_upto)
    print("\n    ── 계약 단위 비교: 연속 스냅샷 쌍 (진단) ──")
    print("      전날        → 당일          매칭   vol=%   oi=%   iv=%")
    hist_tg += ["", "계약 단위 일치율 (같은 계약끼리)  vol/oi/iv", "<pre>"]
    for r in pair_rows:
        def _p(k):
            v = r.get(k, np.nan)
            return f"{v:5.1f}" if not pd.isna(v) else "  N/A"
        print(f"      {r['d0']} → {r['d1']}  {r['m']:>6}  "
              f"{_p('volume')}  {_p('open_interest')}  {_p('iv')}")
        hist_tg.append(f"{r['d0'][5:]}→{r['d1'][5:]} m{r['m']} "
                       f"v{_p('volume').strip()} o{_p('open_interest').strip()} "
                       f"i{_p('iv').strip()}")
    hist_tg.append("</pre>")
    print(f"    PA 통과: {len(pa_signals)}종목")
    print(f"    GEX 통과: {len(gex_passed)}종목  탈락: {len(gex_rejected)}종목")

    # ── 7. 출력 + Telegram
    cls_order = {"SUPER": 0, "ELITE": 1, "NODROP": 2}

    print(f"\n{'='*64}")
    print(f"  PA + GEX 스캔 결과 — {SCAN_DATE}")
    print(f"{'='*64}")

    now_kst = datetime.now(timezone.utc) + timedelta(hours=9)
    tg_lines = [
        f"📊 <b>PA+GEX 스캔 {SCAN_DATE}</b>  ({now_kst.strftime('%H:%M')} KST)",
        f"PA통과:{len(pa_signals)}  GEX통과:{len(gex_passed)}  탈락:{len(gex_rejected)}",
        f"필터: NetGEX&gt;0 + PCR&lt;{PCR_MAX}",
        "",
    ]

    if not gex_passed:
        msg = (f"📊 PA+GEX 스캔 {SCAN_DATE}\n\n조건 충족 종목 없음\n"
               f"PA통과:{len(pa_signals)}  GEX탈락:{len(gex_rejected)}\n"
               + "\n".join(funnel_lines)
               + "\n".join(hist_tg))
        print("\n  → 오늘은 조건 충족 종목 없음")
        send_telegram(msg)
        return

    gex_passed.sort(key=lambda x: (cls_order.get(x["cls"], 9), -x["iv30d"]))

    sections = [
        ("⭐ PA_ELITE only  [1순위 — 풀사이즈]",      "ELITE",  "⭐ <b>ELITE</b>"),
        ("🏆 PA_SUPER       [2순위 — 풀사이즈]",      "SUPER",  "🏆 <b>SUPER</b>"),
        ("🛡  PA_NODROP only [3순위 — 하프사이즈]",    "NODROP", "🛡 <b>NODROP</b>"),
    ]

    HDR = (f"  {'sym':<6}  {'price':>7}  {'ret1d':>6}  {'oi_chg':>7}  "
           f"{'iv30d':>6}  {'wgt_otm':>8}  {'per':>3}  {'vol_oi':>7}  "
           f"{'wall':>7}  {'centroid':>9}  {'PCR':>5}")
    SEP = "  " + "─" * 88

    for title, cls_name, tg_header in sections:
        rows = [r for r in gex_passed if r["cls"] == cls_name]
        rows.sort(key=lambda x: -x["oi_chg"])
        if not rows:
            print(f"\n[{title}]  없음")
            continue

        print(f"\n[{title}]  {len(rows)}종목")
        print(HDR)
        print(SEP)
        tg_lines.append(tg_header)

        for r in rows:
            ret_s  = f"{r['ret1d']:>+6.1f}%" if not pd.isna(r["ret1d"]) else "   N/A"
            oi_s   = f"{r['oi_chg']:>+7.1f}%" if not pd.isna(r["oi_chg"]) else "    N/A"
            wall_s = f"{r['wall1_upside']:>+6.1f}%" if not pd.isna(r["wall1_upside"]) else "    NaN"
            cen_s  = f"{r['centroid_upside']:>+8.1f}%" if not pd.isna(r["centroid_upside"]) else "      NaN"

            # 콘솔
            print(f"  {r['sym']:<6}  {r['price']:>7.2f}  {ret_s}  {oi_s}  "
                  f"{r['iv30d']:>6.1f}%  {r['wgt_otm']:>+8.2f}%  "
                  f"{int(r['persist']):>3}  {r['vol_oi_top1']:>7.3f}  "
                  f"{wall_s}  {cen_s}  {r['pcr']:>5.2f}")

            # Telegram
            ret_tg = f"{r['ret1d']:+.1f}%" if not pd.isna(r["ret1d"]) else "N/A"
            oi_tg  = f"{r['oi_chg']:+.0f}%" if not pd.isna(r["oi_chg"]) else "N/A"
            wall_tg = f"{r['wall1_upside']:+.1f}%" if not pd.isna(r["wall1_upside"]) else "N/A"
            cen_tg  = f"{r['centroid_upside']:+.1f}%" if not pd.isna(r["centroid_upside"]) else "N/A"
            tg_lines.append(
                f"  {r['sym']}  ${r['price']:.0f}"
                f"  ret:{ret_tg}  oi:{oi_tg}"
                f"  iv:{r['iv30d']:.0f}%"
                f"  wall:{wall_tg}  cen:{cen_tg}  PCR:{r['pcr']:.2f}"
            )
        tg_lines.append("")

    # GEX 탈락 (Telegram에 간략히 포함)
    if gex_rejected:
        print(f"\n  ✗ PA 통과 but GEX 탈락 {len(gex_rejected)}건:")
        rej_sorted = sorted(gex_rejected, key=lambda x: (cls_order.get(x["cls"], 9), -x["iv30d"]))
        tg_lines.append(f"✗ <b>GEX 탈락</b> {len(gex_rejected)}건")
        for r in rej_sorted:
            print(f"    {r['cls']:<7} {r['sym']:<6} ${r['price']:>6.2f}  {r['gex_reason']}")
            tg_lines.append(f"  {r['sym']} ({r['cls']}) — {r['gex_reason']}")
        tg_lines.append("")

    print(f"\n{'='*64}")
    print(f"  ※ GEX 필터: Net GEX > 0  AND  PCR < {PCR_MAX}")
    print(f"  ※ iv30d: CBOE 30DTE 보간 (fallback: OI가중 IV)")
    print(f"  ※ price/ret1d: yfinance")
    print(f"{'='*64}\n")

    # 우선순위 요약 + 자연어 해설 추가
    if gex_passed:
        ranked = sorted(gex_passed, key=priority_score, reverse=True)
        tg_lines.extend(build_priority_block(ranked))

    send_telegram("\n".join(tg_lines))

if __name__ == "__main__":
    main()
