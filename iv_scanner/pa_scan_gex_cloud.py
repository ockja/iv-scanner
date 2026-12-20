"""
probe_cboe.py — CBOE 응답 점검용 (읽기 전용, 아무것도 저장하지 않음)

목적: "호스트가 지금도 낡은 값을 주는가?"를 확인한다.
  1) 최신 스냅샷(기본: oi_snapshots 안의 가장 최근 날짜)을 읽어 종목을 세 부류로 나눈다.
       - 낡음의심 : 만기가 스냅샷 날짜보다 앞선 계약에 거래량이 있는 종목
       - 신선(대조군): 위클리가 있고 위 조건에 안 걸린 종목
       - 월물만    : 위클리가 없는 종목
  2) 부류마다 N개씩 뽑아 지금 새 호스트(cdn-api.cboe.com)에서 다시 받는다.
  3) 저장본과 같은 계약끼리 volume / OI / iv 가 몇 % 같은지 비교한다.
  4) 응답 헤더(Age, Last-Modified, 캐시 항목)와 JSON 안의 시각 필드를 출력한다.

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
OLD_HOST_TEST = 3      # 옛 호스트(cdn.cboe.com)는 이 개수만 시험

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

OCC_RE = re.compile(r"^([A-Z][A-Z0-9 .]{0,5}?)(\d{6})([CP])(\d{8})$")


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
            return e.code, None, {}, f"HTTP {e.code} {body[:120]}"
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
    out, expiries, ltt = {}, {}, []
    try:
        opts = payload["data"]["options"]
    except (KeyError, TypeError):
        return out, expiries, ltt
    if not isinstance(opts, list):
        return out, expiries, ltt
    for o in opts:
        if not isinstance(o, dict):
            continue
        p = parse_occ(o.get("option", ""))
        if not p or p[0].replace(".", "") != ticker.replace(".", ""):
            continue
        vol, oi = _num(o.get("volume")), _num(o.get("open_interest"))
        if vol == 0 and oi == 0:
            continue
        name = str(o.get("option", "")).strip()
        out[name] = (vol, oi, _iv(o.get("iv")))
        expiries[name] = (p[1], vol)
        t = o.get("last_trade_time")
        if t:
            ltt.append(str(t)[:10])
    return out, expiries, ltt


def pct(x):
    return f"{x * 100:5.1f}" if x is not None and not pd.isna(x) else "  N/A"


# ── 메인 ─────────────────────────────────────────────────────────────────────

def main():
    et = now_et()
    print("=" * 66)
    print("  probe_cboe.py — CBOE 응답 점검 (저장 없음)")
    print(f"  현재 ET: {et.strftime('%Y-%m-%d %a %H:%M')}")
    print("=" * 66)

    # 1. 스냅샷 선택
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
    print(f"\n비교 기준 스냅샷: {snap_date}")

    snap = pd.read_csv(path, compression="gzip",
                       usecols=["symbol", "contract", "expiry", "volume", "open_interest", "iv"])
    snap["exp"] = pd.to_datetime(snap["expiry"])
    allsym = set(snap["symbol"].unique())

    # 2. 부류 나누기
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

    by_sym = {s: g for s, g in snap.groupby("symbol") if s in {x for v in groups.values() for x in v}}
    snap_map = {}
    for s, g in by_sym.items():
        snap_map[s] = {c: (_num(v), _num(o), _iv(i))
                       for c, v, o, i in zip(g["contract"], g["volume"], g["open_interest"], g["iv"])}

    # 3. 옛 호스트 시험 (막혀 있는지만 확인)
    print("\n── 옛 호스트(cdn.cboe.com) 현재 상태 ──")
    for t in groups["신선(대조군)"][:OLD_HOST_TEST]:
        st, _, _, err = http_get(URL_OLD.format(t=t))
        print(f"  {t}: {'성공' if st == 200 and not err else (err or st)}")
        time.sleep(REQUEST_DELAY)

    # 4. 새 호스트에서 다시 받아 비교
    print("\n── 새 호스트(cdn-api.cboe.com) 재수집 vs 저장본 ──")
    print(f"  {'부류':<10}{'종목':<7}{'상태':<6}{'계약(지금/저장/매칭)':<22}"
          f"{'vol=%':>7}{'oi=%':>7}{'iv=%':>7}  만료계약  최근거래일")
    rows, shown_hdr, hdr_stats = [], 0, {"age": [], "lastmod": Counter(), "cache": Counter()}
    ptime, payload_keys = {}, None

    for gname, tickers in groups.items():
        for t in tickers:
            st, payload, hdr, err = http_get(URL_NEW.format(t=t))
            time.sleep(REQUEST_DELAY)
            if err or payload is None:
                print(f"  {gname:<10}{t:<7}{'실패':<6}{err}")
                rows.append({"group": gname, "ticker": t, "ok": False})
                continue

            if shown_hdr < 2:
                shown_hdr += 1
                print(f"\n  [샘플 응답 헤더 {t}]")
                for k, v in sorted(hdr.items()):
                    print(f"    {k}: {str(v)[:100]}")
                print()
            if "age" in hdr:
                try:
                    hdr_stats["age"].append(int(hdr["age"]))
                except ValueError:
                    pass
            if "last-modified" in hdr:
                try:
                    lm = parsedate_to_datetime(hdr["last-modified"]).strftime("%Y-%m-%d")
                except Exception:
                    lm = str(hdr["last-modified"])[:16]
                hdr_stats["lastmod"][lm] += 1
            for k in ("cf-cache-status", "x-cache", "x-cache-status", "cache-control"):
                if k in hdr:
                    hdr_stats["cache"][f"{k}={str(hdr[k])[:40]}"] += 1
            if isinstance(payload, dict):
                if payload_keys is None:
                    d = payload.get("data")
                    payload_keys = (sorted(payload.keys()),
                                    sorted(k for k in d.keys() if k != "options") if isinstance(d, dict) else [])
                for scope, obj in (("top", payload), ("data", payload.get("data"))):
                    if isinstance(obj, dict):
                        for k, v in obj.items():
                            if isinstance(v, (str, int, float)) and any(x in k.lower() for x in ("time", "date", "stamp")):
                                ptime.setdefault(f"{scope}.{k}", Counter())[str(v)[:10]] += 1

            live, exps, ltt = live_contracts(payload, t)
            snapc = snap_map.get(t, {})
            matched = [c for c in live if c in snapc]
            if matched:
                eq_v = np.mean([live[c][0] == snapc[c][0] for c in matched])
                eq_o = np.mean([live[c][1] == snapc[c][1] for c in matched])
                eq_i = np.mean([(live[c][2] == snapc[c][2]) or
                                (live[c][2] is not None and snapc[c][2] is not None
                                 and abs(live[c][2] - snapc[c][2]) <= 1e-9) for c in matched])
            else:
                eq_v = eq_o = eq_i = None
            n_exp = sum(1 for c, (e, v) in exps.items() if e < snap_date and v > 0)
            last = max(ltt) if ltt else "-"
            print(f"  {gname:<10}{t:<7}{'성공':<6}{len(live):>5}/{len(snapc):>5}/{len(matched):>5}"
                  f"{'':<7}{pct(eq_v):>7}{pct(eq_o):>7}{pct(eq_i):>7}  {n_exp:>6}   {last}")
            rows.append({"group": gname, "ticker": t, "ok": True, "n": len(matched),
                         "eq_v": eq_v, "eq_o": eq_o, "eq_i": eq_i, "n_exp": n_exp})

    # 5. 요약
    print("\n" + "=" * 66)
    print("  부류별 요약 (성공한 종목 기준)")
    print("=" * 66)
    summ = {}
    for gname in groups:
        g = [r for r in rows if r["group"] == gname and r.get("ok") and r.get("eq_o") is not None]
        tot = len([r for r in rows if r["group"] == gname])
        if not g:
            print(f"  {gname}: 성공 {0}/{tot}")
            continue
        med = lambda k: float(np.median([r[k] for r in g]))
        same = sum(1 for r in g if r["eq_o"] >= 0.99 and r["eq_v"] >= 0.99)
        summ[gname] = med("eq_o")
        print(f"  {gname}: 성공 {len(g)}/{tot}  OI 일치 중앙값 {med('eq_o') * 100:.1f}%  "
              f"volume {med('eq_v') * 100:.1f}%  iv {med('eq_i') * 100:.1f}%  "
              f"(vol·OI 99%이상 동일 {same}/{len(g)}종목)  만료계약 있는 종목 "
              f"{sum(1 for r in g if r['n_exp'] > 0)}")

    print("\n── 헤더 / 시각 필드 ──")
    if hdr_stats["age"]:
        a = hdr_stats["age"]
        print(f"  Age 헤더: {len(a)}건  최대 {max(a)}초  중앙값 {sorted(a)[len(a) // 2]}초")
    else:
        print("  Age 헤더: 없음")
    print(f"  Last-Modified 날짜 분포: {hdr_stats['lastmod'].most_common(6) or '없음'}")
    print(f"  캐시 관련 헤더: {hdr_stats['cache'].most_common(6) or '없음'}")
    if payload_keys:
        print(f"  응답 JSON 키: top={payload_keys[0]}  data={payload_keys[1]}")
    for k, c in ptime.items():
        print(f"  응답 시각 필드 {k}: {c.most_common(4)}")

    # 6. 해석 안내
    weekend = et.weekday() >= 5
    print("\n── 해석 ──")
    ctrl, stl = summ.get("신선(대조군)"), summ.get("낡음의심")
    if weekend:
        print("  오늘은 주말이라 정상이라면 금요일 마감 값에서 변하지 않습니다.")
        if ctrl is None or stl is None:
            print("  → 대조군 또는 낡음의심 부류의 수집이 실패해 판정 불가")
        else:
            print(f"  대조군 OI 일치 {ctrl * 100:.0f}%  /  낡음의심 OI 일치 {stl * 100:.0f}%")
            if ctrl < 0.9:
                print("  → 대조군도 값이 바뀜: 비교 기준이 불안정 (iv 재계산 등). 수치를 그대로 참고만 하세요.")
            elif stl >= 0.95:
                print("  → 낡음의심 종목도 저장본과 같다: 호스트가 지금도 같은 낡은 값을 주고 있음 (호스트/캐시 쪽 문제).")
            elif stl <= 0.5:
                print("  → 낡음의심 종목은 지금 값이 저장본과 다르다: 호스트는 지금 새 값을 줌.")
                print("    저장본은 수집 당시 낡은 응답이었을 가능성이 큼 (그 시점의 문제).")
            else:
                print("  → 혼재: 일부만 갱신됨. 종목별 줄을 보고 판단.")
    else:
        print("  평일이라 대조군도 값이 바뀌는 것이 정상입니다.")
        print("  낡음의심 부류가 대조군보다 훨씬 덜 바뀌면 호스트가 낡은 값을 주는 것으로 볼 수 있습니다.")
    print("\n(저장 없음: oi_snapshots 는 읽기만 했습니다)")


if __name__ == "__main__":
    main()
