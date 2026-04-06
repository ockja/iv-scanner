"""
PCR Scanner v8 — 타이트한 조건 + pcr_trend + z-score 해석 + 과거 통계
생성일: 2026-03-28

=== 전략 조건 ===

[Standard] VIX 무관
  pcr_z_21      : -1.9 ~ -1.2
  otm_call_z_21 : +1.5 ~ +2.1
  dte           : 47 ~ 71일
  청산          : 30일 후
  근거: pcr≈-1.4|otm_z≈+1.8|dte≈54일 → 표본63건/새승률93.3%/수익+6.1%

[Mid] VIX 20~28
  pcr_z_21      : -1.1 ~ -0.3
  otm_call_z_21 : +0.5 ~ +2.5
  dte           : 45 ~ 70일
  otm_ratio     : 0.2 ~ 0.8  (필수)
  pcr_trend     : < -0.2     (필수)
  청산          : 30일 후
  근거: pcr≈-0.6|otm_z≈+0.8|dte≈56일+ratio+trend → 표본25건/새승률96.0%/수익+9.5%

[Premium] VIX > 28
  pcr_z_21      : -1.6 ~ -1.0
  otm_call_z_21 : -1.0 ~ +0.2
  dte           : 35 ~ 70일
  pcr_trend     : < -0.2     (필수)
  청산          : 30일 후
  근거: pcr≈-1.2|otm_z≈-0.8|dte≈49일+trend → 표본80건/새승률91.6%/수익+17.8%

=== pcr_trend ===
pcr_trend = pcr_z_7 - pcr_z_30
음수 = 단기가 장기보다 낮음 = 콜 거래량 단기 급증 추세
< -0.2 조건: Mid/Premium 필수

=== z-score 해석 ===
정규분포 기준 백분위 표시
예) pcr_z=-1.4 → 하위 8.1% (1000종목 중 81종목 수준)

=== 실행 모드 ===
1. 자동 (GitHub Actions): 해당 주 월~당일 누적
2. SCAN_DATE 지정: 해당 날짜 기준 한 달치 (21 거래일)
3. SCAN_DATE + WEEK_MODE=1: 해당 날짜 기준 해당 주 누적
"""

import os, io, gzip, csv, re, hmac, hashlib, time, sys, math
import requests, statistics
from datetime import datetime, timedelta, timezone
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from itertools import groupby

# ── 환경변수 ──────────────────────────────────────────────────────────────────
S3_ACCESS_KEY      = os.environ["S3_ACCESS_KEY"]
S3_SECRET_KEY      = os.environ["S3_SECRET_KEY"]
MASSIVE_API_KEY    = os.environ["MASSIVE_API_KEY"]
TELEGRAM_TOKEN     = os.environ["TELEGRAM_TOKEN"]
TELEGRAM_CHAT      = os.environ["TELEGRAM_CHAT_ID"]
SCAN_DATE_OVERRIDE = os.environ.get("SCAN_DATE", "").strip()
WEEK_MODE          = os.environ.get("WEEK_MODE", "").strip() == "1"

S3_BUCKET    = "flatfiles"
S3_HOST      = "files.massive.com"
MASSIVE_BASE = "https://api.massive.com"

# ── 전략 파라미터 ─────────────────────────────────────────────────────────────
STRATEGY = {
    "standard": {
        "label": "Standard", "emoji": "🟢",
        "pcr_z_lo": -1.9, "pcr_z_hi": -1.2,
        "otm_z_lo": +1.5, "otm_z_hi": +2.1,
        "dte_lo": 47,     "dte_hi": 71,
        "exit_days": 30,
        "require_trend": False,
        "require_ratio": False,
        # 과거 통계 (검증 데이터 기반)
        "stats": [
            {"desc": "pcr≈-1.4|otm_z≈+1.8|dte≈54일",
             "n": 63,  "monthly": 2.7, "win_rate": 93.3, "ret": 6.1},
            {"desc": "pcr≈-1.4|otm_z≈+1.8|dte≈59일",
             "n": 40,  "monthly": 1.7, "win_rate": 92.5, "ret": 6.3},
        ],
    },
    "mid": {
        "label": "Mid", "emoji": "🟡",
        "vix_lo": 20.0, "vix_hi": 28.0,
        "pcr_z_lo": -1.1, "pcr_z_hi": -0.3,
        "otm_z_lo": +0.5, "otm_z_hi": +2.5,
        "dte_lo": 45,     "dte_hi": 70,
        "otm_ratio_lo": 0.2, "otm_ratio_hi": 0.8,
        "exit_days": 30,
        "require_trend": True,
        "require_ratio": True,
        "stats": [
            {"desc": "pcr≈-0.6|otm_z≈+0.8|dte≈56일+ratio+trend",
             "n": 25, "monthly": 1.3, "win_rate": 96.0, "ret": 9.5},
            {"desc": "pcr≈-0.4|otm_z≈+0.8|dte≈56일+ratio+trend",
             "n": 26, "monthly": 1.4, "win_rate": 96.2, "ret": 9.0},
        ],
    },
    "premium": {
        "label": "Premium", "emoji": "🔴",
        "vix_lo": 28.0,
        "pcr_z_lo": -1.6, "pcr_z_hi": -1.0,
        "otm_z_lo": -1.0, "otm_z_hi": +0.2,
        "dte_lo": 35,     "dte_hi": 70,
        "exit_days": 30,
        "require_trend": True,
        "require_ratio": False,
        "stats": [
            {"desc": "pcr≈-1.2|otm_z≈-0.8|dte≈49일+trend",
             "n": 80, "monthly": 6.7, "win_rate": 91.6, "ret": 17.8},
            {"desc": "pcr≈-1.3|otm_z≈-0.5|dte≈49일+trend",
             "n": 39, "monthly": 3.3, "win_rate": 86.5, "ret": 17.4},
        ],
    },
}

# z-score 윈도우
LOOKBACK_7  = 7
LOOKBACK_21 = 21
LOOKBACK_30 = 30
MIN_PERIODS = max(3, LOOKBACK_21 // 2)  # = 10
Z_STD_MIN   = 0.01
PCR_TREND_THRESHOLD = -0.2

# ── 공휴일 ───────────────────────────────────────────────────────────────────
US_HOLIDAYS = {
    "2025-01-01","2025-01-20","2025-02-17","2025-04-18",
    "2025-05-26","2025-06-19","2025-07-04","2025-09-01",
    "2025-11-27","2025-12-25",
    "2026-01-01","2026-01-19","2026-02-16","2026-04-03",
    "2026-05-25","2026-06-19","2026-07-03","2026-09-07",
    "2026-11-26","2026-12-25",
    "2027-01-01","2027-01-18","2027-02-15","2027-04-02",
    "2027-05-31","2027-06-18","2027-07-05","2027-09-06",
    "2027-11-25","2027-12-24",
}


# ════════════════════════════════════════════════════════════════════════════
# 거래일 유틸
# ════════════════════════════════════════════════════════════════════════════

def is_trading_day(d):
    return d.weekday() < 5 and d.strftime("%Y-%m-%d") not in US_HOLIDAYS

def add_trading_days(date_str, n):
    d = datetime.strptime(date_str, "%Y-%m-%d")
    count = 0
    while count < n:
        d += timedelta(days=1)
        if is_trading_day(d):
            count += 1
    return d.strftime("%Y-%m-%d")

def get_prev_n_trading_days(date_str, n):
    days, d = [], datetime.strptime(date_str, "%Y-%m-%d") - timedelta(days=1)
    while len(days) < n:
        if is_trading_day(d):
            days.append(d.strftime("%Y-%m-%d"))
        d -= timedelta(days=1)
    return list(reversed(days))

def get_prev_n_trading_days_incl(date_str, n):
    days, d = [], datetime.strptime(date_str, "%Y-%m-%d")
    while len(days) < n:
        if is_trading_day(d):
            days.append(d.strftime("%Y-%m-%d"))
        d -= timedelta(days=1)
    return list(reversed(days))

def get_week_trading_days(date_str):
    d = datetime.strptime(date_str, "%Y-%m-%d")
    monday = d - timedelta(days=d.weekday())
    days, cur = [], monday
    while cur <= d:
        if is_trading_day(cur):
            days.append(cur.strftime("%Y-%m-%d"))
        cur += timedelta(days=1)
    return days

def get_scan_date():
    if SCAN_DATE_OVERRIDE:
        return SCAN_DATE_OVERRIDE
    d = datetime.now(timezone.utc) - timedelta(days=1)
    while not is_trading_day(d):
        d -= timedelta(days=1)
    return d.strftime("%Y-%m-%d")

def get_run_mode(scan_date):
    if SCAN_DATE_OVERRIDE:
        if WEEK_MODE:
            return "manual_week",  get_week_trading_days(scan_date)
        return "manual_month", get_prev_n_trading_days_incl(scan_date, 21)
    return "auto", get_week_trading_days(scan_date)


# ════════════════════════════════════════════════════════════════════════════
# S3 로더
# ════════════════════════════════════════════════════════════════════════════

def s3_get(s3_key):
    now        = datetime.now(timezone.utc)
    amz_date   = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    region, service = "us-east-1", "s3"

    canonical_uri     = f"/{S3_BUCKET}/{s3_key}"
    canonical_headers = f"host:{S3_HOST}\nx-amz-date:{amz_date}\n"
    signed_headers    = "host;x-amz-date"
    payload_hash      = hashlib.sha256(b"").hexdigest()

    canonical_request = "\n".join([
        "GET", canonical_uri, "", canonical_headers, signed_headers, payload_hash
    ])
    credential_scope = f"{date_stamp}/{region}/{service}/aws4_request"
    string_to_sign   = "\n".join([
        "AWS4-HMAC-SHA256", amz_date, credential_scope,
        hashlib.sha256(canonical_request.encode()).hexdigest()
    ])

    k = ("AWS4" + S3_SECRET_KEY).encode()
    for msg in [date_stamp, region, service, "aws4_request"]:
        k = hmac.new(k, msg.encode(), hashlib.sha256).digest()
    signature = hmac.new(k, string_to_sign.encode(), hashlib.sha256).hexdigest()

    auth = (
        f"AWS4-HMAC-SHA256 Credential={S3_ACCESS_KEY}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    resp = requests.get(
        f"https://{S3_HOST}/{S3_BUCKET}/{s3_key}",
        headers={"x-amz-date": amz_date, "Authorization": auth},
        timeout=120,
    )
    resp.raise_for_status()
    return resp.content

def load_day_data(date_str):
    y, m = date_str[:4], date_str[5:7]
    key  = f"us_options_opra/day_aggs_v1/{y}/{m}/{date_str}.csv.gz"
    try:
        raw = s3_get(key)
        with gzip.open(io.BytesIO(raw), "rt", encoding="utf-8") as f:
            return list(csv.DictReader(f))
    except Exception as e:
        hint = "\n  -> 파일 미준비: Massive는 장 마감 다음날 ET 11:00 이후 제공" if "403" in str(e) else ""
        print(f"  S3 실패 ({date_str}): {e}{hint}")
        return []

def load_days_parallel(dates):
    result = {}
    def _load(d): return d, load_day_data(d)
    with ThreadPoolExecutor(max_workers=8) as pool:
        for fut in as_completed({pool.submit(_load, d): d for d in dates}):
            d, rows = fut.result()
            result[d] = rows
    return result


# ════════════════════════════════════════════════════════════════════════════
# 옵션 집계
# 1단계: 종목 x 만기 조합
# 2단계: 종목별 합산
# ════════════════════════════════════════════════════════════════════════════

TICKER_RE = re.compile(r"^O:([A-Z\.]+)(\d{6})([CP])(\d{8})$")

def parse_option(raw, scan_date_str):
    m = TICKER_RE.match(raw)
    if not m:
        return None
    try:
        exp  = datetime.strptime("20" + m.group(2), "%Y%m%d")
        scan = datetime.strptime(scan_date_str, "%Y-%m-%d")
        dte  = (exp - scan).days
    except Exception:
        return None
    strike = int(m.group(4)) / 1000.0
    return m.group(1), m.group(3), strike, dte

def aggregate_day(rows, scan_date_str, dte_lo=35, dte_hi=71):
    # 1단계: 종목 x 만기
    combos = defaultdict(lambda: {"call_vol": 0, "put_vol": 0, "strike_vols": []})
    for row in rows:
        parsed = parse_option(row.get("ticker", ""), scan_date_str)
        if not parsed:
            continue
        underlying, opt_type, strike, dte = parsed
        if not (dte_lo <= dte <= dte_hi):
            continue
        try:
            vol = int(float(row.get("volume") or row.get("v") or 0))
        except Exception:
            vol = 0
        if vol <= 0:
            continue
        key = (underlying, dte)
        d   = combos[key]
        if opt_type == "C":
            d["call_vol"] += vol
            d["strike_vols"].append((strike, vol))
        else:
            d["put_vol"] += vol

    # 2단계: 종목별 합산
    ticker_agg = defaultdict(lambda: {
        "call_vol": 0, "put_vol": 0,
        "otm_call_vol": 0,
        "dte_sum": 0,  "dte_wt": 0,
    })
    for (underlying, dte), d in combos.items():
        cv = d["call_vol"]
        if cv <= 0:
            continue
        ta = ticker_agg[underlying]
        ta["call_vol"] += cv
        ta["put_vol"]  += d["put_vol"]
        ta["dte_sum"]  += dte * cv
        ta["dte_wt"]   += cv

        strikes = sorted(d["strike_vols"], key=lambda x: x[0])
        if strikes:
            mid = strikes[len(strikes) // 2][0]
            otm = sum(v for s, v in strikes if s > mid * 1.03)
        else:
            otm = 0
        ta["otm_call_vol"] += otm

    result = {}
    for ticker, t in ticker_agg.items():
        cv = t["call_vol"]
        if cv <= 0:
            continue
        pv      = t["put_vol"]
        avg_dte = round(t["dte_sum"] / t["dte_wt"]) if t["dte_wt"] > 0 else 0
        result[ticker] = {
            "call_vol":   cv,
            "put_vol":    pv,
            "pcr":        round(pv / cv, 4),
            "otm_ratio":  round(t["otm_call_vol"] / cv, 4),  # 비율 (0~1)
            "otm_pct":    round(t["otm_call_vol"] / cv * 100, 2),  # % 표시용
            "dte":        avg_dte,
        }
    return result


# ════════════════════════════════════════════════════════════════════════════
# Z-score (rolling, min_periods=10)
# ════════════════════════════════════════════════════════════════════════════

def calc_z(today_val, hist, window):
    recent = hist[-window:]
    min_p  = max(3, window // 2)
    if len(recent) < min_p:
        return None
    try:
        avg = sum(recent) / len(recent)
        std = statistics.stdev(recent) if len(recent) >= 2 else 0.0
        if std < Z_STD_MIN:
            return None
        return round((today_val - avg) / std, 2)
    except Exception:
        return None

def z_to_pct(z):
    """정규분포 CDF → 백분위 (하위 %)"""
    if z is None:
        return None
    # 근사 공식 (math.erfc 사용)
    return round((1 + math.erf(z / math.sqrt(2))) / 2 * 100, 1)

def z_interpretation(z, label=""):
    """
    z-score를 직관적으로 설명.
    예) pcr_z=-1.4 → '하위 8.1% (1000종목 중 약 81종목)'
    """
    if z is None:
        return ""
    pct  = z_to_pct(z)
    per1000 = round(pct * 10)
    if pct is None:
        return ""
    return f"하위{pct}% (1000종목 중 약 {per1000}종목)"


# ════════════════════════════════════════════════════════════════════════════
# VIX
# ════════════════════════════════════════════════════════════════════════════

_vix_cache = {}

def get_vix(date_str=None):
    key = date_str or "latest"
    if key in _vix_cache:
        return _vix_cache[key]
    try:
        resp = requests.get(
            "https://query1.finance.yahoo.com/v8/finance/chart/%5EVIX",
            params={"interval": "1d", "range": "10d"},
            headers={"User-Agent": "Mozilla/5.0"}, timeout=10,
        )
        resp.raise_for_status()
        closes = resp.json()["chart"]["result"][0]["indicators"]["quote"][0]["close"]
        vix = float([c for c in closes if c is not None][-1])
        _vix_cache[key] = vix
        return vix
    except Exception:
        _vix_cache[key] = None
        return None


# ════════════════════════════════════════════════════════════════════════════
# 전략 판정
# ════════════════════════════════════════════════════════════════════════════

def check_strategies(pcr_z, otm_z, dte, vix, pcr_trend, otm_ratio):
    matched = []

    # Standard
    p = STRATEGY["standard"]
    if (p["pcr_z_lo"] <= pcr_z <= p["pcr_z_hi"] and
        p["otm_z_lo"] <= otm_z <= p["otm_z_hi"] and
        p["dte_lo"]   <= dte   <= p["dte_hi"]):
        matched.append("standard")

    if vix is not None:
        # Mid
        p = STRATEGY["mid"]
        ratio_ok = (p["otm_ratio_lo"] <= otm_ratio <= p["otm_ratio_hi"])
        trend_ok = (pcr_trend is not None and pcr_trend < PCR_TREND_THRESHOLD)
        if (p["vix_lo"] <= vix < p["vix_hi"] and
            p["pcr_z_lo"] <= pcr_z <= p["pcr_z_hi"] and
            p["otm_z_lo"] <= otm_z <= p["otm_z_hi"] and
            p["dte_lo"]   <= dte   <= p["dte_hi"] and
            ratio_ok and trend_ok):
            matched.append("mid")

        # Premium
        p = STRATEGY["premium"]
        trend_ok = (pcr_trend is not None and pcr_trend < PCR_TREND_THRESHOLD)
        if (vix > p["vix_lo"] and
            p["pcr_z_lo"] <= pcr_z <= p["pcr_z_hi"] and
            p["otm_z_lo"] <= otm_z <= p["otm_z_hi"] and
            p["dte_lo"]   <= dte   <= p["dte_hi"] and
            trend_ok):
            matched.append("premium")

    return matched

def get_exit_days(strategies):
    for key in ("premium", "mid", "standard"):
        if key in strategies:
            return STRATEGY[key]["exit_days"]
    return 30


# ════════════════════════════════════════════════════════════════════════════
# 시그널 계산
# ════════════════════════════════════════════════════════════════════════════

def compute_signals_for_day(scan_date, today_agg,
                             pcr_hist, otm_hist, vix):
    signals = []

    for ticker, t in today_agg.items():
        ph = pcr_hist.get(ticker, [])
        oh = otm_hist.get(ticker, [])

        pcr_z_21 = calc_z(t["pcr"],      ph, LOOKBACK_21)
        pcr_z_7  = calc_z(t["pcr"],      ph, LOOKBACK_7)
        pcr_z_30 = calc_z(t["pcr"],      ph, LOOKBACK_30)
        otm_z_21 = calc_z(t["otm_pct"],  oh, LOOKBACK_21)

        if pcr_z_21 is None or otm_z_21 is None:
            continue

        # pcr_trend = pcr_z_7 - pcr_z_30
        pcr_trend = None
        if pcr_z_7 is not None and pcr_z_30 is not None:
            pcr_trend = round(pcr_z_7 - pcr_z_30, 3)

        strategies = check_strategies(
            pcr_z_21, otm_z_21, t["dte"], vix,
            pcr_trend, t["otm_ratio"]
        )
        if not strategies:
            continue

        exit_days  = get_exit_days(strategies)
        entry_date = add_trading_days(scan_date, 1)
        exit_date  = add_trading_days(entry_date, exit_days)

        signals.append({
            "signal_date": scan_date,
            "ticker":      ticker,
            "strategies":  strategies,
            "pcr_z":       pcr_z_21,
            "otm_z":       otm_z_21,
            "pcr_trend":   pcr_trend,
            "pcr":         t["pcr"],
            "otm_ratio":   t["otm_ratio"],
            "otm_pct":     t["otm_pct"],
            "call_vol":    t["call_vol"],
            "dte":         t["dte"],
            "vix":         vix,
            "entry_date":  entry_date,
            "exit_date":   exit_date,
            "exit_days":   exit_days,
        })

    return signals


# ════════════════════════════════════════════════════════════════════════════
# 텔레그램
# ════════════════════════════════════════════════════════════════════════════

def send_telegram(msg):
    try:
        requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            json={"chat_id": TELEGRAM_CHAT, "text": msg, "parse_mode": "HTML"},
            timeout=10,
        )
        time.sleep(0.3)
    except Exception as e:
        print(f"Telegram 오류: {e}")

def fmt_strat(strategies):
    order = ["premium", "mid", "standard"]
    return " ".join(
        f"{STRATEGY[k]['emoji']}{STRATEGY[k]['label']}"
        for k in order if k in strategies
    )

def fmt_vix(vix):
    if vix is None: return "n/a"
    s = f"{vix:.1f}"
    if vix > 28:  return s + " 🔴"
    if vix >= 20: return s + " ⚡"
    return s

def fmt_trend(pcr_trend):
    if pcr_trend is None: return "n/a"
    arrow = "↓" if pcr_trend < -0.2 else ("↑" if pcr_trend > 0.2 else "→")
    return f"{pcr_trend:+.3f} {arrow}"

def fmt_stats(strategies):
    """해당 전략의 과거 통계 요약 (가장 유사한 조합 기준)"""
    lines = []
    for key in ("premium", "mid", "standard"):
        if key not in strategies:
            continue
        p = STRATEGY[key]
        for s in p["stats"][:1]:  # 대표 조합 1개만
            lines.append(
                f"  📊 {s['desc']}\n"
                f"  표본{s['n']}건 | 월평균{s['monthly']}건 | "
                f"새승률{s['win_rate']}% | 기대수익+{s['ret']}%"
            )
    return "\n".join(lines) if lines else ""

def format_signal(sig):
    pcr_interp = z_interpretation(sig["pcr_z"])
    otm_interp = z_interpretation(sig["otm_z"])

    stats_block = fmt_stats(sig["strategies"])
    stats_line  = f"\n\n<b>과거 유사 조합</b>\n{stats_block}" if stats_block else ""

    trend_line = ""
    if sig.get("pcr_trend") is not None:
        trend_line = f"\npcr_trend: {fmt_trend(sig['pcr_trend'])}"

    return (
        f"{'─'*28}\n"
        f"📌 <b>{sig['ticker']}</b>  {fmt_strat(sig['strategies'])}\n"
        f"신호일: {sig['signal_date']}\n"
        f"\n"
        f"PCR_Z: <b>{sig['pcr_z']:+.2f}</b>  ({pcr_interp})\n"
        f"OTM_Z: <b>{sig['otm_z']:+.2f}</b>  ({otm_interp})\n"
        f"PCR: {sig['pcr']}  OTM%: {sig['otm_pct']}%  OTM비율: {sig['otm_ratio']:.2f}"
        f"{trend_line}\n"
        f"CallVol: {sig['call_vol']:,}  DTE: {sig['dte']}일\n"
        f"VIX: {fmt_vix(sig['vix'])}\n"
        f"\n"
        f"진입: {sig['entry_date']}\n"
        f"청산: {sig['exit_date']} ({sig['exit_days']}일 후)"
        f"{stats_line}\n"
    )

def send_header(scan_date, all_signals, target_days, vix, mode):
    period = f"{target_days[0]} ~ {target_days[-1]}" if target_days else scan_date
    mode_label = {
        "auto":         "⚙️ 자동실행 (이번주 누적)",
        "manual_week":  "🔍 수동-주간 누적",
        "manual_month": "🔍 수동-한달치",
    }.get(mode, "")

    cnt = {k: sum(1 for s in all_signals if k in s["strategies"])
           for k in ("standard", "mid", "premium")}

    send_telegram(
        f"📡 <b>PCR Scanner v8</b>\n"
        f"{mode_label}\n"
        f"📅 기간: {period}\n"
        f"VIX: {fmt_vix(vix)}\n"
        f"\n"
        f"총 시그널: <b>{len(all_signals)}건</b>\n"
        f"  🟢Standard: {cnt['standard']}건\n"
        f"  🟡Mid: {cnt['mid']}건\n"
        f"  🔴Premium: {cnt['premium']}건\n"
        f"\n"
        f"<b>전략 조건</b>\n"
        f"🟢Standard : PCR_Z[-1.9~-1.2] OTM_Z[+1.5~+2.1] DTE[47~71] 청산30일\n"
        f"🟡Mid      : VIX20~28 PCR_Z[-1.1~-0.3] OTM_Z[+0.5~+2.5] DTE[45~70] ratio[0.2~0.8] trend↓\n"
        f"🔴Premium  : VIX>28   PCR_Z[-1.6~-1.0] OTM_Z[-1.0~+0.2] DTE[35~70] trend↓"
    )

def send_signals(all_signals, scan_date):
    def sort_key(s):
        prio = 2 if "premium" in s["strategies"] else (1 if "mid" in s["strategies"] else 0)
        return (s["signal_date"], -prio, s["pcr_z"])

    for date, grp in groupby(sorted(all_signals, key=sort_key), key=lambda s: s["signal_date"]):
        day_sigs = list(grp)
        is_today = (date == scan_date)
        send_telegram(
            f"📅 <b>{date}</b>{'  ← 오늘' if is_today else ''}  ({len(day_sigs)}건)"
        )
        for sig in day_sigs:
            send_telegram(format_signal(sig))


# ════════════════════════════════════════════════════════════════════════════
# 메인
# ════════════════════════════════════════════════════════════════════════════

def main():
    scan_date         = get_scan_date()
    mode, target_days = get_run_mode(scan_date)

    now_kst = datetime.now(timezone.utc) + timedelta(hours=9)
    print(f"=== PCR Scanner v8 ===")
    print(f"실행: {now_kst.strftime('%Y-%m-%d %H:%M:%S')} KST")
    print(f"스캔 기준일: {scan_date}  모드: {mode}")
    print(f"스캔 기간:   {target_days[0]} ~ {target_days[-1]}  ({len(target_days)}일)")

    vix = get_vix(scan_date)
    print(f"VIX: {vix}")

    # ── S3 로드 ─────────────────────────────────────────────────────────────
    # pcr_trend 계산에 30일 window 필요 → 히스토리 LOOKBACK_30+5일
    history_days  = get_prev_n_trading_days(target_days[0], LOOKBACK_30 + 5)
    all_load_days = list(dict.fromkeys(history_days + target_days))
    print(f"S3 로드: 히스토리 {len(history_days)}일 + 스캔 {len(target_days)}일 = {len(all_load_days)}일")
    day_rows = load_days_parallel(all_load_days)
    print("S3 완료")

    # ── scan_date 데이터 확인 ──────────────────────────────────────────────
    if not day_rows.get(scan_date):
        send_telegram(
            f"❌ {scan_date} S3 데이터 없음\n"
            f"Massive 파일은 장 마감 다음날 ET 11:00 이후 제공됩니다."
        )
        print(f"ERROR: {scan_date} 데이터 없음")
        sys.exit(1)

    # ── 히스토리 누적 ────────────────────────────────────────────────────────
    # DTE 범위: 전략 중 가장 넓은 범위 (35~71) 기준으로 집계
    DTE_LO_GLOBAL = 35
    DTE_HI_GLOBAL = 71

    pcr_hist = defaultdict(list)
    otm_hist = defaultdict(list)

    for day in history_days:
        rows = day_rows.get(day, [])
        if not rows:
            continue
        agg = aggregate_day(rows, day, dte_lo=DTE_LO_GLOBAL, dte_hi=DTE_HI_GLOBAL)
        for ticker, t in agg.items():
            pcr_hist[ticker].append(t["pcr"])
            otm_hist[ticker].append(t["otm_pct"])

    # ── 스캔 ─────────────────────────────────────────────────────────────────
    all_signals = []

    for day in target_days:
        rows = day_rows.get(day, [])
        if not rows:
            print(f"  [{day}] 데이터 없음, 스킵")
            continue

        day_vix = vix if day == scan_date else get_vix(day)
        agg     = aggregate_day(rows, day, dte_lo=DTE_LO_GLOBAL, dte_hi=DTE_HI_GLOBAL)
        sigs    = compute_signals_for_day(day, agg, pcr_hist, otm_hist, day_vix)

        print(f"  [{day}] VIX={day_vix}  시그널={len(sigs)}건")
        all_signals.extend(sigs)

        for ticker, t in agg.items():
            pcr_hist[ticker].append(t["pcr"])
            otm_hist[ticker].append(t["otm_pct"])

    # ── 텔레그램 발송 ─────────────────────────────────────────────────────────
    send_header(scan_date, all_signals, target_days, vix, mode)

    if not all_signals:
        send_telegram("📭 해당 기간 시그널 없음")
    else:
        send_signals(all_signals, scan_date)

    print(f"\n완료: 총 {len(all_signals)}건")


if __name__ == "__main__":
    main()
