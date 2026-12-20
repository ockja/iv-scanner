"""
probe_cboe.py (v2) — 두 호스트 응답 비교 점검 (읽기 전용, 아무것도 저장하지 않음)

목적: "낡은 데이터는 새 호스트(cdn-api.cboe.com)만의 문제인가, 옛 호스트(cdn.cboe.com)도 같은가?"
  1) 최신 스냅샷(기본: oi_snapshots 안의 가장 최근 날짜)을 읽어 종목을 세 부류로 나눈다.
       - 낡음의심 : 만기가 스냅샷 날짜보다 앞선 계약에 거래량이 있는 종목
       - 신선(대조군): 위클리가 있고 위 조건에 안 걸린 종목
       - 월물만    : 위클리가 없는 종목
  2) 부류마다 N개씩 뽑아 **두 호스트에서 모두** 지금 다시 받는다.
  3) 호스트별로 응답의 timestamp, 기초자산 마지막 체결일(last_trade_time),
     Last-Modified, 저장본과의 OI 일치율을 비교한다.
  4) 응답 timestamp가 스냅샷 날짜 이상이면 '최신'으로 센다.

사용: 이 파일 내용을 iv_scanner/pa_scan_gex_cloud.py 자리에 붙여넣고
      'PA+GEX Scanner'를 수동 실행. (끝나면 원래 스캐너 코드로 되돌릴 것)
저장: 없음. oi_snapshots 는 읽기만 하고, 결과는 Actions 로그에만 출력한다.
"""

import os, re, sys, time, json, random
import urllib.request, urllib.error
from collections import Counter
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

import numpy as np
import pandas as pd

BASE_DIR      = Path(__file__).parent
OI_DIR        = BASE_DIR / "oi_snapshots"
SCAN_DATE_ENV = os.environ.get("SCAN_DATE", "").strip()

N_PER_GROUP   = 15
REQUEST_DELAY = 0.6

URL_NEW = "https://cdn-api.cboe.com/api/global/delayed_quotes/options/{t}.json"
URL_OLD = "https://cdn.cboe.com/api/global/delayed_quotes/options/{t}.json"

HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.cboe.com/",
    "Origin": "https://www.cboe.com",
    "Connection": "keep-alive",
}

OCC_RE  = re.compile(r"^([A-Z][A-Z0-9 .]{0,5}?)(\d{6})([CP])(\d{8})$")
ISO_RE  = re.compile(r"^\d{4}-\d{2}-\d{2}")
SHOW_HDR = ("date", "last-modified", "cache-control", "cf-cache-status",
            "x-cache", "age", "etag", "server", "via")


# ── 네트워크 ─────────────────────────────────────────────────────────────────

def http_get(url):
    """(상태코드, payload|None, 헤더dict, 오류문구). 429는 1회만 재시도."""
    for attempt in range(2):
        try:
            req = urllib.request.Request(url, headers=HEADERS, method="GET")
            with urllib.request.urlopen(req, timeout=20) as resp:
                raw = resp.read()
                hdr = {k.lower(): v for k, v in resp.headers.items() if k.lower() != "set-cookie"}
                try:
                    return resp.status, json.loads(raw.decode("utf-8-sig")), hdr, None
                except Exception as e:
                    return resp.status, None, hdr, f"JSON 오류: {e}; 앞부분={raw[:120]!r}"
        except urllib.error.HTTPError as e:
            if e.code == 429 and attempt == 0:
                time.sleep(20)
                continue
            try:
                body = e.read(200).decode("utf-8", errors="replace").replace("\n", " ")
            except Exception:
                body = ""
            return e.code, None, {}, f"HTTP {e.code} {body[:100]}"
        except Exception as e:
            return None, None, {}, f"{type(e).__name__}: {e}"
    return None, None, {}, "재시도 실패"


# ── 유틸 ─────────────────────────────────────────────────────────────────────

def now_et():
    u = datetime.now(timezone.utc)
    return u + timedelta(hours=(-4 if 3 <= u.month <= 10 else -5))


def third_friday(d):
    return d.weekday() == 4 and 15 <= d.day <= 21


def parse_occ(s):
    m = OCC_RE.match(str(s).strip().replace(" ", ""))
    if not m:
        return None
    try:
        exp = datetime.strptime("20" + m.group(2), "%Y%m%d").strftime("%Y-%m-%d")
    except ValueError:
        return None
    return m.group(1), exp, m.group(3), int(m.group(4)) / 1000.0


def _num(v):
    try:
        return int(float(v)) if v not in (None, "") and not pd.isna(v) else 0
    except (ValueError, TypeError):
        return 0


def _iv(v):
    try:
        if v is None or v == "" or pd.isna(v):
            return None
        return round(float(v), 9)
    except (ValueError, TypeError):
        return None


def live_contracts(payload, ticker):
    """응답 -> {계약: (volume, OI, iv)} (수집기와 같은 필터: 거래량·OI 모두 0이면 제외)."""
    out = {}
    try:
        opts = payload["data"]["options"]
    except (KeyError, TypeError):
        return out
    if not isinstance(opts, list):
        return out
    for o in opts:
        if not isinstance(o, dict):
            continue
        p = parse_occ(o.get("option", ""))
        if not p or p[0].replace(".", "") != ticker.replace(".", ""):
            continue
        vol, oi = _num(o.get("volume")), _num(o.get("open_interest"))
        if vol == 0 and oi == 0:
            continue
        out[str(o.get("option", "")).strip()] = (vol, oi, _iv(o.get("iv")))
    return out


def iso_day(v):
    """'2026-11-23 16:42:40' 같은 값에서 날짜만. 형식이 ISO가 아니면 ''."""
    s = str(v or "")
    return s[:10] if ISO_RE.match(s) else ""


def md(s):
    return s[5:] if s else "  -  "


def pct(x):
    return f"{x * 100:5.1f}" if x is not None and not pd.isna(x) else "  N/A"


def fetch_one(url_tmpl, t, snapc):
    """한 호스트에서 한 종목을 받아 요약 dict로 반환."""
    st, payload, hdr, err = http_get(url_tmpl.format(t=t))
    time.sleep(REQUEST_DELAY)
    info = {"ok": False, "err": err or (None if payload is not None else f"HTTP {st}"),
            "hdr": hdr, "live": {}}
    if err or payload is None:
        return info
    d = payload.get("data") if isinstance(payload, dict) else None
    lm = ""
    if "last-modified" in hdr:
        try:
            lm = parsedate_to_datetime(hdr["last-modified"]).strftime("%Y-%m-%d")
        except Exception:
            lm = ""
    live = live_contracts(payload, t)
    matched = [c for c in live if c in snapc]
    if matched:
        eq_v = float(np.mean([live[c][0] == snapc[c][0] for c in matched]))
        eq_o = float(np.mean([live[c][1] == snapc[c][1] for c in matched]))
    else:
        eq_v = eq_o = None
    info.update(
        ok=True, live=live, n=len(matched),
        ts=iso_day(payload.get("timestamp")) if isinstance(payload, dict) else "",
        lt=iso_day(d.get("last_trade_time")) if isinstance(d, dict) else "",
        lm=lm, eq_v=eq_v, eq_o=eq_o,
    )
    return info


def host_equal(a, b):
    """두 호스트 응답의 OI 일치율 (같은 계약끼리)."""
    common = [c for c in a if c in b]
    if not common:
        return None
    return float(np.mean([a[c][1] == b[c][1] for c in common]))


# ── 메인 ─────────────────────────────────────────────────────────────────────

def main():
    et = now_et()
    print("=" * 70)
    print("  probe_cboe.py v2 — 두 호스트 응답 비교 (저장 없음)")
    print(f"  현재 ET: {et.strftime('%Y-%m-%d %a %H:%M')}")
    print("=" * 70)

    dates = sorted(f.name.replace(".csv.gz", "") for f in OI_DIR.glob("*.csv.gz")
                   if ".failed" not in f.name)
    if not dates:
        print("❌ 스냅샷 없음")
        sys.exit(1)
    snap_date = SCAN_DATE_ENV if SCAN_DATE_ENV else dates[-1]
    path = OI_DIR / f"{snap_date}.csv.gz"
    if not path.exists():
        print(f"❌ {path.name} 없음. 사용 가능: {dates[-3:]}")
        sys.exit(1)
    S = pd.Timestamp(snap_date)
    print(f"\n비교 기준 스냅샷: {snap_date}   (응답 timestamp가 이 날짜 이상이면 '최신'으로 셈)")

    snap = pd.read_csv(path, compression="gzip",
                       usecols=["symbol", "contract", "expiry", "volume", "open_interest", "iv"])
    snap["exp"] = pd.to_datetime(snap["expiry"])
    allsym = set(snap["symbol"].unique())

    expired = snap[(snap["exp"] < S) & (snap["volume"] > 0)]
    stale = set(expired["symbol"].unique())
    ex = snap[["symbol", "exp"]].drop_duplicates()
    near = ex[(ex["exp"] > S) & (ex["exp"] <= S + pd.Timedelta(days=45))]
    near = near[~near["exp"].apply(third_friday)]
    weekly = set(near["symbol"].unique())
    fresh = weekly - stale
    monthly = allsym - weekly - stale
    print(f"전체 {len(allsym)}종목 → 낡음의심 {len(stale)} / 신선(위클리) {len(fresh)} / 월물만 {len(monthly)}")

    rnd = random.Random(42)
    groups = {
        "낡음의심": sorted(rnd.sample(sorted(stale), min(N_PER_GROUP, len(stale)))),
        "신선(대조군)": sorted(rnd.sample(sorted(fresh), min(N_PER_GROUP, len(fresh)))),
        "월물만": sorted(rnd.sample(sorted(monthly), min(N_PER_GROUP, len(monthly)))),
    }
    picked = {x for v in groups.values() for x in v}
    snap_map = {}
    for s, g in snap[snap["symbol"].isin(picked)].groupby("symbol"):
        snap_map[s] = {c: (_num(v), _num(o), _iv(i))
                       for c, v, o, i in zip(g["contract"], g["volume"], g["open_interest"], g["iv"])}

    print("\n── 종목별 비교 (ts=응답 timestamp, lt=기초자산 마지막 체결일, oi=저장본과 OI 일치%) ──")
    print(f"  {'부류':<9}{'종목':<6}| 새 호스트: ts    lt     oi% | 옛 호스트: ts    lt     oi% | 새=옛 oi%")
    results, shown = [], {"new": False, "old": False}

    for gname, tickers in groups.items():
        for t in tickers:
            snapc = snap_map.get(t, {})
            new = fetch_one(URL_NEW, t, snapc)
            old = fetch_one(URL_OLD, t, snapc)
            for key, info in (("new", new), ("old", old)):
                if info["ok"] and not shown[key]:
                    shown[key] = True
                    print(f"\n  [샘플 응답 헤더 — {'새' if key == 'new' else '옛'} 호스트, {t}]")
                    for k in SHOW_HDR:
                        if k in info["hdr"]:
                            print(f"    {k}: {str(info['hdr'][k])[:90]}")
                    print()

            def cell(info):
                if not info["ok"]:
                    return f"실패({str(info['err'])[:28]})".ljust(27)
                return f"{md(info['ts']):<7}{md(info['lt']):<7}{pct(info['eq_o']):>5}  ".ljust(27)

            hh = host_equal(new["live"], old["live"]) if new["ok"] and old["ok"] else None
            print(f"  {gname:<9}{t:<6}| {cell(new)}| {cell(old)}| {pct(hh)}")
            results.append({"group": gname, "ticker": t, "new": new, "old": old, "hh": hh})

    # ── 요약
    print("\n" + "=" * 70)
    print(f"  부류별 요약 — '최신' = 응답 timestamp ≥ {snap_date}")
    print("=" * 70)
    share = {}
    for gname in groups:
        rs = [r for r in results if r["group"] == gname]
        parts = []
        for key, label in (("new", "새"), ("old", "옛")):
            ok = [r[key] for r in rs if r[key]["ok"]]
            known = [x for x in ok if x["ts"]]
            n_fresh = sum(1 for x in known if x["ts"] >= snap_date)
            oi_list = [x["eq_o"] for x in ok if x["eq_o"] is not None]
            med_oi = float(np.median(oi_list)) if oi_list else None
            share[(gname, key)] = (n_fresh / len(known)) if known else None
            parts.append(f"{label}호스트 성공 {len(ok)}/{len(rs)}, 최신 {n_fresh}/{len(known)}, "
                         f"저장본과 OI 일치 중앙값 {pct(med_oi).strip()}%")
        print(f"  {gname}: " + " | ".join(parts))

    print("\n── 응답 timestamp 날짜 분포 ──")
    for key, label in (("new", "새 호스트"), ("old", "옛 호스트")):
        c = Counter(r[key]["ts"] or "(없음)" for r in results if r[key]["ok"])
        fails = sum(1 for r in results if not r[key]["ok"])
        print(f"  {label}: {sorted(c.items(), reverse=True)[:8]}  (실패 {fails})")

    # ── 해석
    print("\n── 해석 ──")
    ns, os_ = share.get(("낡음의심", "new")), share.get(("낡음의심", "old"))
    if ns is None or os_ is None:
        print("  낡음의심 종목 중 한쪽 호스트 응답을 받지 못해 비교 불가 (위 종목별 줄의 실패 사유 확인)")
    else:
        print(f"  낡음의심 종목의 '최신' 비율 — 새 호스트 {ns * 100:.0f}%  /  옛 호스트 {os_ * 100:.0f}%")
        if os_ >= 0.8 and ns <= 0.2:
            print("  → 옛 호스트는 최신 값을 주고, 새 호스트는 낡은 값을 줌.")
            print("    수집기의 호스트 순서를 옛 호스트 우선으로 되돌릴 근거가 됨 (접속이 계속 되는지는 별도 확인 필요).")
        elif os_ <= 0.2 and ns <= 0.2:
            print("  → 두 호스트 모두 낡은 값. 데이터 제공 쪽 문제로 보이며 호스트 변경으로는 해결되지 않음.")
        else:
            print("  → 호스트마다 일부만 최신. 종목별 줄에서 어느 종목이 어느 호스트에서 최신인지 확인 필요.")
    print("\n(저장 없음: oi_snapshots 는 읽기만 했습니다)")


if __name__ == "__main__":
    main()
