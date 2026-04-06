"""
IV Rank Scanner — 전략 A~D
VIX 레짐별 IV 이상치 종목 스캔 후 Telegram 발송

데이터 소스:
  - Massive Chain Snapshot API : 오늘 IV + greeks (15분 딜레이, Starter 플랜)
      GET /v3/snapshot/options/{underlying}?apiKey=KEY
  - Massive S3 day_aggs (21일) : 콜 거래량 히스토리 (z-score용)
  - iv_history.json (git 적재): 누적 252일 avg_iv_long → iv_rank
  - Yahoo Finance              : 주가(close/rvol/ma) + VIX 히스토리

전략:
  A: VIX < 15  (안정장)
  B: VIX 15~20 (중간 변동성)
  C: VIX 20~25 (고변동성)
  D: VIX ≥ 25  (위기/급등, 보조)

생성일: 2026-04-06
"""

import os, io, gzip, csv, re, hmac, hashlib, time, sys, math, json, statistics
import requests
from datetime import datetime, timedelta, timezone
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed


# ════════════════════════════════════════════════════════════════════════════
# 환경변수 (GitHub Secrets)
# ════════════════════════════════════════════════════════════════════════════

S3_ACCESS_KEY      = os.environ["S3_ACCESS_KEY"]
S3_SECRET_KEY      = os.environ["S3_SECRET_KEY"]
MASSIVE_API_KEY    = os.environ["MASSIVE_API_KEY"]
TELEGRAM_TOKEN     = os.environ["TELEGRAM_TOKEN"]
TELEGRAM_CHAT      = os.environ["TELEGRAM_CHAT_ID"]
SCAN_DATE_OVERRIDE = os.environ.get("SCAN_DATE", "").strip()

S3_BUCKET    = "flatfiles"
S3_HOST      = "files.massive.com"
MASSIVE_BASE = "https://api.massive.com"

SCRIPT_DIR       = os.path.dirname(os.path.abspath(__file__))
UNIVERSE_FILE    = os.path.join(SCRIPT_DIR, "universe.txt")
POSITIONS_FILE   = os.path.join(SCRIPT_DIR, "positions.json")
IV_HISTORY_FILE  = os.path.join(SCRIPT_DIR, "iv_history.json")


# ════════════════════════════════════════════════════════════════════════════
# 전략 상수
# ════════════════════════════════════════════════════════════════════════════

WARNING_THRESHOLDS = {
    'A': {'warning': [-0.068, -0.065, -0.104, -0.117],
          'alarm':   [-0.090, -0.102, -0.144, -0.165]},
    'B': {'warning': [-0.085, -0.115, -0.150, -0.162],
          'alarm':   [-0.113, -0.168, -0.206, -0.230]},
    'C': {'warning': [-0.067, -0.090, -0.098, -0.108],
          'alarm':   [-0.109, -0.126, -0.136, -0.160]},
    'D': {'warning': [-0.081, -0.093, -0.106, -0.101],
          'alarm':   [-0.122, -0.145, -0.165, -0.149]},
}

STRATEGY_META = {
    'A': {'emoji': '🟢', 'label': 'VIX<15 안정장',
          'wr_opt': 79.5, 'ev_opt': 16.7, 'wr_neu': 60,  'ev_neu': 10},
    'B': {'emoji': '🟡', 'label': 'VIX 15~20',
          'wr_opt': 88.2, 'ev_opt': 26.5, 'wr_neu': 44,  'ev_neu': 3},
    'C': {'emoji': '🟠', 'label': 'VIX 20~25',
          'wr_opt': 96.4, 'ev_opt': 30.1, 'wr_neu': 56,  'ev_neu': 9},
    'D': {'emoji': '🔴', 'label': 'VIX≥25 위기 ⚠️보조',
          'wr_opt': 95.3, 'ev_opt': 30.0, 'wr_neu': 54,  'ev_neu': 8},
}

IV_HISTORY_MAXLEN = 252   # iv_rank 계산용 최대 보관 일수


# ════════════════════════════════════════════════════════════════════════════
# 공휴일 & 거래일 유틸
# ════════════════════════════════════════════════════════════════════════════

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


def get_prev_n_trading_days_incl(date_str, n):
    """date_str 당일 포함 과거 n 거래일 (오름차순)"""
    days, d = [], datetime.strptime(date_str, "%Y-%m-%d")
    while len(days) < n:
        if is_trading_day(d):
            days.append(d.strftime("%Y-%m-%d"))
        d -= timedelta(days=1)
    return list(reversed(days))


def count_trading_days(from_date_str, to_date_str):
    """from(미포함) ~ to(포함) 사이 거래일 수"""
    d   = datetime.strptime(from_date_str, "%Y-%m-%d")
    end = datetime.strptime(to_date_str,   "%Y-%m-%d")
    count = 0
    while d < end:
        d += timedelta(days=1)
        if is_trading_day(d):
            count += 1
    return count


def get_scan_date():
    if SCAN_DATE_OVERRIDE:
        return SCAN_DATE_OVERRIDE
    # UTC 21:15 실행 → 당일 미국 장 마감 15분 후
    d = datetime.now(timezone.utc)
    if not is_trading_day(d):
        d -= timedelta(days=1)
        while not is_trading_day(d):
            d -= timedelta(days=1)
    return d.strftime("%Y-%m-%d")


# ════════════════════════════════════════════════════════════════════════════
# S3 유틸 (AWS Signature V4 — githun_reference.py에서 복사)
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


def load_s3_csv_gz(s3_key):
    try:
        raw = s3_get(s3_key)
        with gzip.open(io.BytesIO(raw), "rt", encoding="utf-8") as f:
            return list(csv.DictReader(f))
    except Exception as e:
        hint = " (파일 미준비 — ET 11:00 이후 제공)" if "403" in str(e) or "404" in str(e) else ""
        print(f"  S3 실패 ({s3_key}): {e}{hint}")
        return []


# ════════════════════════════════════════════════════════════════════════════
# S3 콜 거래량 로더 (day_aggs → call_vol만 추출)
# ════════════════════════════════════════════════════════════════════════════

TICKER_RE = re.compile(r"^O:([A-Z\.]+)(\d{6})([CP])(\d{8})$")


def parse_option_ticker(raw, scan_date_str):
    m = TICKER_RE.match(raw)
    if not m:
        return None
    try:
        exp  = datetime.strptime("20" + m.group(2), "%Y%m%d")
        scan = datetime.strptime(scan_date_str, "%Y-%m-%d")
        dte  = (exp - scan).days
    except Exception:
        return None
    return m.group(1), m.group(3), dte   # underlying, opt_type, dte


def load_call_volume_day(date_str, universe_set):
    """S3 day_aggs에서 해당 날짜 콜 거래량만 종목별로 추출."""
    y, m   = date_str[:4], date_str[5:7]
    key    = f"us_options_opra/day_aggs_v1/{y}/{m}/{date_str}.csv.gz"
    rows   = load_s3_csv_gz(key)
    result = defaultdict(int)

    for row in rows:
        parsed = parse_option_ticker(row.get("ticker", ""), date_str)
        if not parsed:
            continue
        underlying, opt_type, dte = parsed
        if underlying not in universe_set or opt_type != 'C':
            continue
        try:
            vol = int(float(row.get("volume") or row.get("v") or 0))
        except (ValueError, TypeError):
            vol = 0
        if vol > 0:
            result[underlying] += vol

    return dict(result)


def load_call_volume_parallel(dates, universe_set):
    """최근 21일 콜 거래량 병렬 로드."""
    result = {}

    def _load(d):
        return d, load_call_volume_day(d, universe_set)

    with ThreadPoolExecutor(max_workers=8) as pool:
        futs = {pool.submit(_load, d): d for d in dates}
        for fut in as_completed(futs):
            d, data = fut.result()
            result[d] = data
    return result


# ════════════════════════════════════════════════════════════════════════════
# Massive Chain Snapshot API — 오늘 IV + greeks
# GET /v3/snapshot/options/{underlying}?apiKey=KEY
# ════════════════════════════════════════════════════════════════════════════

def fetch_chain_snapshot(symbol, scan_date, retries=3):
    """
    종목의 전체 옵션 체인 스냅샷을 Massive API에서 조회.
    DTE 21일 이상 컨트랙트만 요청 (avg_iv 계산 범위).

    반환: {
        'avg_iv_w6'     : float | None,   # DTE 36~42 평균 IV
        'avg_iv_long'   : float | None,   # DTE 21~60 평균 IV
        'avg_iv_xlong'  : float | None,   # DTE 90+ 평균 IV
        'theta_iv_ratio': float | None,   # mean(theta)/mean(IV), DTE 21~60
    }
    """
    scan_dt  = datetime.strptime(scan_date, "%Y-%m-%d")
    exp_min  = (scan_dt + timedelta(days=21)).strftime("%Y-%m-%d")

    # 첫 요청 파라미터
    base_params = {
        "apiKey":               MASSIVE_API_KEY,
        "limit":                250,
        "sort":                 "ticker",
        "order":                "asc",
        "expiration_date.gte":  exp_min,
    }

    iv_w6, iv_long, iv_xlong = [], [], []
    theta_long   = []
    total_call_vol = 0

    url    = f"{MASSIVE_BASE}/v3/snapshot/options/{symbol}"
    params = base_params

    while url:
        for attempt in range(retries):
            try:
                resp = requests.get(url, params=params, timeout=30)
                if resp.status_code == 429:
                    time.sleep(2 ** attempt)
                    continue
                resp.raise_for_status()
                data = resp.json()
                break
            except Exception as e:
                if attempt == retries - 1:
                    print(f"  Massive API 실패 ({symbol}): {e}")
                    return {'avg_iv_w6': None, 'avg_iv_long': None,
                            'avg_iv_xlong': None, 'theta_iv_ratio': None}
                time.sleep(1)

        for result in data.get("results", []):
            details = result.get("details", {})
            exp_str = details.get("expiration_date", "")
            if not exp_str:
                continue
            try:
                exp_dt = datetime.strptime(exp_str, "%Y-%m-%d")
                dte    = (exp_dt - scan_dt).days
            except Exception:
                continue

            iv     = result.get("implied_volatility")
            greeks = result.get("greeks") or {}
            theta  = greeks.get("theta")

            # 오늘 콜 거래량 집계 (DTE 제한 없음)
            contract_type = details.get("contract_type", "").lower()
            if contract_type == "call":
                day_vol = (result.get("day") or {}).get("volume") or 0
                total_call_vol += int(day_vol)

            if not iv or iv <= 0:
                continue

            if 36 <= dte <= 42:
                iv_w6.append(iv)
            if 21 <= dte <= 60:
                iv_long.append(iv)
                if theta is not None:
                    theta_long.append(theta)
            if dte >= 90:
                iv_xlong.append(iv)

        # 페이지네이션 — next_url에는 cursor만 포함되고 apiKey는 없으므로 직접 추가
        next_url = data.get("next_url")
        if next_url:
            sep    = "&" if "?" in next_url else "?"
            url    = f"{next_url}{sep}apiKey={MASSIVE_API_KEY}"
            params = None
        else:
            break

        time.sleep(0.05)           # 레이트 리밋 여유

    avg_iv_long    = sum(iv_long)  / len(iv_long)  if iv_long  else None
    avg_theta      = sum(theta_long) / len(theta_long) if theta_long else None
    theta_iv_ratio = (avg_theta / avg_iv_long) if (avg_theta is not None and avg_iv_long) else None

    return {
        'avg_iv_w6':      sum(iv_w6)    / len(iv_w6)    if iv_w6    else None,
        'avg_iv_long':    avg_iv_long,
        'avg_iv_xlong':   sum(iv_xlong) / len(iv_xlong) if iv_xlong else None,
        'theta_iv_ratio': theta_iv_ratio,
        'total_call_vol': total_call_vol,
    }


def fetch_all_snapshots_parallel(universe, scan_date, max_workers=10):
    """유니버스 전 종목 Chain Snapshot 병렬 조회."""
    result = {}

    def _fetch(sym):
        return sym, fetch_chain_snapshot(sym, scan_date)

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futs = {pool.submit(_fetch, sym): sym for sym in universe}
        for fut in as_completed(futs):
            sym, data = fut.result()
            result[sym] = data

    return result


# ════════════════════════════════════════════════════════════════════════════
# IV 히스토리 (iv_history.json — git에 적재, iv_rank 계산용)
# ════════════════════════════════════════════════════════════════════════════

def load_iv_history():
    """iv_history.json 로드. {symbol: [iv_day1, ..., iv_dayN]} (오름차순)"""
    if not os.path.exists(IV_HISTORY_FILE):
        return {}
    with open(IV_HISTORY_FILE, "r") as f:
        return json.load(f)


def save_iv_history(history):
    """iv_history.json 저장. 각 종목 최대 252일 유지. _meta 키는 그대로 보존."""
    trimmed = {}
    for sym, vals in history.items():
        if sym == '_meta':
            trimmed[sym] = vals
        else:
            trimmed[sym] = vals[-IV_HISTORY_MAXLEN:]
    with open(IV_HISTORY_FILE, "w") as f:
        json.dump(trimmed, f, separators=(',', ':'))


def update_iv_history(history, today_snapshots, scan_date):
    """
    오늘 avg_iv_long 값을 히스토리에 추가.
    당일 재실행(cron 실패 후 재시도) 시에는 마지막 값을 덮어쓴다.
    """
    last_scan_date = history.get('_meta', {}).get('last_scan_date', '')
    same_day = (last_scan_date == scan_date)

    for sym, snap in today_snapshots.items():
        iv = snap.get('avg_iv_long')
        if iv is not None:
            lst = history.setdefault(sym, [])
            if same_day and lst:
                lst[-1] = iv        # 당일 재실행: 마지막 값 덮어쓰기
            else:
                lst.append(iv)      # 새 거래일: 추가

    history['_meta'] = {'last_scan_date': scan_date}
    return history


# ════════════════════════════════════════════════════════════════════════════
# 주가 데이터 (Yahoo Finance)
# ════════════════════════════════════════════════════════════════════════════

def fetch_stock_history(symbol, lookback_days=65):
    """종목 일별 종가 히스토리. 반환: [(date_str, close), ...] 오름차순"""
    try:
        resp = requests.get(
            f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}",
            params={"interval": "1d", "range": "6mo"},
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=15,
        )
        resp.raise_for_status()
        data   = resp.json()["chart"]["result"][0]
        closes = data["indicators"]["quote"][0]["close"]
        tss    = data["timestamp"]

        pairs = []
        for ts, c in zip(tss, closes):
            if c is None:
                continue
            date_str = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
            pairs.append((date_str, float(c)))

        return pairs[-lookback_days:]
    except Exception as e:
        print(f"  Yahoo 주가 실패 ({symbol}): {e}")
        return []


def calc_price_features(history):
    """
    history: [(date_str, close), ...] 오름차순
    반환: {close, rvol20, ma20_ratio, ma60_ratio, _price_dict} 또는 None
    """
    if len(history) < 21:
        return None

    prices = [c for _, c in history]
    close  = prices[-1]

    # rvol20
    log_rets = [math.log(prices[i] / prices[i-1])
                for i in range(max(1, len(prices)-20), len(prices))]
    rvol20 = statistics.stdev(log_rets) * math.sqrt(252) if len(log_rets) >= 2 else None

    ma20_ratio = (close / (sum(prices[-20:]) / 20) - 1) if len(prices) >= 20 else None
    ma60_ratio = (close / (sum(prices[-60:]) / 60) - 1) if len(prices) >= 60 else None

    return {
        'close':       close,
        'rvol20':      rvol20,
        'ma20_ratio':  ma20_ratio,
        'ma60_ratio':  ma60_ratio,
        '_price_dict': {date: price for date, price in history},
    }


def fetch_stock_prices_parallel(universe):
    result = {}

    def _fetch(sym):
        hist = fetch_stock_history(sym, lookback_days=65)
        return sym, calc_price_features(hist)

    with ThreadPoolExecutor(max_workers=16) as pool:
        futs = {pool.submit(_fetch, sym): sym for sym in universe}
        for fut in as_completed(futs):
            sym, feat = fut.result()
            if feat:
                result[sym] = feat
    return result


# ════════════════════════════════════════════════════════════════════════════
# VIX (Yahoo Finance)
# ════════════════════════════════════════════════════════════════════════════

def fetch_vix_history(days=22):
    try:
        resp = requests.get(
            "https://query1.finance.yahoo.com/v8/finance/chart/%5EVIX",
            params={"interval": "1d", "range": "3mo"},
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=10,
        )
        resp.raise_for_status()
        closes = resp.json()["chart"]["result"][0]["indicators"]["quote"][0]["close"]
        return [c for c in closes if c is not None][-days:]
    except Exception as e:
        print(f"  VIX 로드 실패: {e}")
        return []


def calc_vix_z21(vix_history):
    recent = vix_history[-21:]
    if len(recent) < 5:
        return None
    vix_mean = statistics.mean(recent)
    vix_std  = statistics.stdev(recent) if len(recent) >= 2 else 0.0
    if vix_std < 0.01:
        return 0.0
    return (recent[-1] - vix_mean) / vix_std


# ════════════════════════════════════════════════════════════════════════════
# 피처 계산
# ════════════════════════════════════════════════════════════════════════════

def calc_iv_rank(iv_today, iv_history_list):
    """
    iv_history_list: 당일 포함 최근 252일의 avg_iv_long 목록
    반환: iv_rank (0~100%)
    """
    if len(iv_history_list) < 30 or iv_today is None:
        return None
    iv_min = min(iv_history_list)
    iv_max = max(iv_history_list)
    if iv_max - iv_min < 0.001:
        return 50.0
    return max(0.0, min(100.0, (iv_today - iv_min) / (iv_max - iv_min) * 100))


def calc_call_vol_z21(call_vol_window_21):
    """call_vol_window_21: 당일 포함 최근 21일 콜 거래량 목록"""
    if len(call_vol_window_21) < 5:
        return None
    mean_val = statistics.mean(call_vol_window_21)
    std_val  = statistics.stdev(call_vol_window_21) if len(call_vol_window_21) >= 2 else 0.0
    if std_val < 0.1:
        return 0.0
    return (call_vol_window_21[-1] - mean_val) / std_val


def add_cs_ranks(all_features):
    """횡단면 순위(백분위) 계산 — 당일 유니버스 전 종목 기준."""
    rank_targets = [
        'rvol20', 'avg_iv_w6', 'avg_iv_long', 'avg_iv_xlong',
        'theta_iv_ratio', 'ma20_ratio', 'total_call_vol_z21', 'iv_rank',
    ]
    for feat in rank_targets:
        vals = [(sym, d[feat]) for sym, d in all_features.items()
                if d.get(feat) is not None]
        if not vals:
            continue
        vals_sorted = sorted(vals, key=lambda x: x[1])
        n = len(vals_sorted)
        for rank_idx, (sym, _) in enumerate(vals_sorted):
            all_features[sym][f'rank_{feat}'] = (rank_idx + 1) / n
    return all_features


# ════════════════════════════════════════════════════════════════════════════
# 전략 신호 (SCANNER_SPEC.md Section 4)
# ════════════════════════════════════════════════════════════════════════════

def signal_A(row, mkt_ma60):
    return (
        row.get('vix', 99) < 15 and
        row.get('rank_rvol20',      0) >= 0.87 and
        row.get('rank_avg_iv_w6',   0) >= 0.75 and
        row.get('rank_iv_rank',     1) <= 0.10 and
        row.get('rank_avg_iv_long', 0) >= 0.88
    )


def signal_B(row, mkt_ma60, vix_z21):
    return (
        15 <= row.get('vix', 0) < 20 and
        row.get('rank_avg_iv_long', 0) >= 0.89 and
        row.get('rank_ma20_ratio',  1) <= 0.12 and
        vix_z21 is not None and vix_z21 < 0 and
        mkt_ma60 >= 0.02
    )


def signal_C(row, mkt_ma60):
    return (
        20 <= row.get('vix', 0) < 25 and
        row.get('rank_avg_iv_xlong',   0) >= 0.77 and
        row.get('rank_theta_iv_ratio', 0) >= 0.92 and
        mkt_ma60 >= 0.02
    )


def signal_D(row):
    return (
        row.get('vix', 0) >= 25 and
        row.get('rank_rvol20',             0) >= 0.80 and
        row.get('rank_total_call_vol_z21', 1) <= 0.16
    )


# ════════════════════════════════════════════════════════════════════════════
# 경고선 모니터링
# ════════════════════════════════════════════════════════════════════════════

def check_position_alert(entry_date, strategy, current_ret, today):
    td = count_trading_days(entry_date, today)
    thresholds  = WARNING_THRESHOLDS[strategy]
    checkpoints = [(5, 0), (10, 1), (15, 2), (21, 3)]
    for cp_day, idx in checkpoints:
        if td == cp_day:
            if current_ret <= thresholds['alarm'][idx]:
                return td, 'ALARM'
            elif current_ret <= thresholds['warning'][idx]:
                return td, 'WARNING'
    return td, 'OK'


# ════════════════════════════════════════════════════════════════════════════
# positions.json
# ════════════════════════════════════════════════════════════════════════════

def load_positions():
    if not os.path.exists(POSITIONS_FILE):
        return []
    with open(POSITIONS_FILE, "r") as f:
        return json.load(f)


def save_positions(positions):
    with open(POSITIONS_FILE, "w") as f:
        json.dump(positions, f, indent=2, ensure_ascii=False)


def add_signals_to_positions(signals_by_strategy, entry_date, exit_date):
    positions = load_positions()
    existing  = {(p['symbol'], p['entry_date']) for p in positions}
    added = 0
    for strat, sigs in signals_by_strategy.items():
        for sym, _ in sigs:
            if (sym, entry_date) not in existing:
                positions.append({
                    "symbol":     sym,
                    "strategy":   strat,
                    "entry_date": entry_date,
                    "exit_date":  exit_date,
                })
                existing.add((sym, entry_date))
                added += 1
    if added:
        save_positions(positions)
        print(f"  positions.json 업데이트: {added}건 추가")


# ════════════════════════════════════════════════════════════════════════════
# Telegram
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


def _fmt_vix(vix):
    if vix is None:
        return "n/a"
    if vix < 15:   return f"{vix:.1f} (안정장)"
    if vix < 20:   return f"{vix:.1f} (VIX15~20)"
    if vix < 25:   return f"{vix:.1f} ⚡ (VIX20~25)"
    return f"{vix:.1f} 🔴 (VIX≥25)"


def format_signal_message(scan_date, signals_by_strategy, vix, vix_z21, mkt_ma60):
    entry_date = add_trading_days(scan_date, 1)
    exit_date  = add_trading_days(entry_date, 30)

    if not signals_by_strategy:
        return (
            f"📡 [IV 스캐너] {scan_date}\n"
            f"신호 없음\n"
            f"VIX: {_fmt_vix(vix)} | mkt_ma60: {mkt_ma60:+.3f}"
        )

    lines = [f"📡 [IV 스캐너] {scan_date} 신호\n"]

    for strat in ['A', 'B', 'C', 'D']:
        if strat not in signals_by_strategy:
            continue
        meta = STRATEGY_META[strat]
        lines.append(f"{meta['emoji']} 전략 {strat} ({meta['label']})")

        for sym, row in signals_by_strategy[strat]:
            parts = []
            if row.get('rvol20')      is not None: parts.append(f"rvol={row['rvol20']:.2f}")
            if row.get('avg_iv_long') is not None: parts.append(f"iv_long={row['avg_iv_long']:.2f}")
            if row.get('iv_rank')     is not None: parts.append(f"iv_rank={row['iv_rank']:.1f}%")
            if strat == 'B':
                if row.get('ma20_ratio') is not None: parts.append(f"ma20={row['ma20_ratio']:+.2f}")
                if vix_z21               is not None: parts.append(f"vix_z21={vix_z21:.2f}")
            lines.append(f"  {sym}  {' | '.join(parts)}")

        lines.append(
            f"  기대: WR ~{meta['wr_opt']}% | EV ~+{meta['ev_opt']}% (낙관) "
            f"/ WR ~{meta['wr_neu']}% | EV ~+{meta['ev_neu']}% (중립)"
        )
        lines.append(f"  보유: 30거래일 → {exit_date} 청산 예정\n")

    mkt_ok = "✅" if mkt_ma60 >= 0.02 else "❌"
    vz     = f"{vix_z21:.2f}" if vix_z21 is not None else "n/a"
    lines.append(f"⚠️ 시장 필터 (mkt_ma60): {mkt_ma60:+.3f} {mkt_ok}")
    lines.append(f"📊 VIX: {_fmt_vix(vix)} | vix_z21: {vz}")

    return "\n".join(lines)


def format_warning_message(pos, td, current_ret, alert_level):
    strat  = pos['strategy']
    cp_map = {5: 0, 10: 1, 15: 2, 21: 3}
    idx    = cp_map.get(td)
    thr    = WARNING_THRESHOLDS[strat]

    if idx is not None:
        thresh_line = (f"td+{td} 기준: {thr['warning'][idx]*100:.1f}% 경고 "
                       f"/ {thr['alarm'][idx]*100:.1f}% 위험")
    else:
        thresh_line = ""

    remain      = max(0, 30 - td)
    level_emoji = "🔴" if alert_level == 'ALARM' else "⚠️"
    level_label = "위험선 이탈 (P5)" if alert_level == 'ALARM' else "경고선 이탈 (P10)"
    time_note   = "기준 강화 적용" if remain <= 10 else "회복 시간 충분"

    return "\n".join([
        f"{level_emoji} [{alert_level}] {pos['symbol']} — 전략 {strat}",
        f"진입: {pos['entry_date']} | 오늘: td+{td} | 현재 수익률: {current_ret*100:.1f}%",
        "",
        f"{level_emoji} {level_label} ({thresh_line})",
        f"현재 {current_ret*100:.1f}%는 {'위험선(P5)' if alert_level=='ALARM' else '경고선(P10)'} 이탈",
        "",
        "[사람이 확인할 것]",
        "1. 오늘 S&P500 등락률: ___% (시장 전체 탓인가?)",
        f"2. {pos['symbol']} 종목 뉴스 있나? (악재 여부)",
        "3. 현재 IV 수준 진입 당시 대비 변화?",
        f"4. 잔여기간 {remain}거래일 — {time_note}",
        "",
        "자동청산 없음. 직접 판단 후 조치.",
    ])


# ════════════════════════════════════════════════════════════════════════════
# 유니버스
# ════════════════════════════════════════════════════════════════════════════

def load_universe():
    if not os.path.exists(UNIVERSE_FILE):
        print(f"WARNING: universe.txt 없음 ({UNIVERSE_FILE})")
        return []
    with open(UNIVERSE_FILE, "r") as f:
        return [
            line.strip().upper()
            for line in f
            if line.strip() and not line.startswith('#')
        ]


# ════════════════════════════════════════════════════════════════════════════
# 메인
# ════════════════════════════════════════════════════════════════════════════

def main():
    scan_date = get_scan_date()
    print(f"=== IV Scanner ===")
    print(f"스캔 기준일: {scan_date}")

    # ── 유니버스 로드
    universe = load_universe()
    if not universe:
        send_telegram(f"❌ [IV 스캐너] {scan_date}\nuniverse.txt 비어있음. 스캔 스킵.")
        sys.exit(0)
    universe_set = set(universe)
    print(f"유니버스: {len(universe)}종목")

    # ── VIX 로드
    print("VIX 로드 중...")
    vix_history = fetch_vix_history(days=22)
    if len(vix_history) < 5:
        send_telegram(f"❌ [IV 스캐너] {scan_date}\nVIX 데이터 로드 실패")
        sys.exit(1)
    vix_today = vix_history[-1]
    vix_z21   = calc_vix_z21(vix_history)
    print(f"VIX: {vix_today:.2f} | vix_z21: {f'{vix_z21:.2f}' if vix_z21 is not None else 'n/a'}")

    # ── 주가 로드 (병렬)
    print("주가 로드 중...")
    price_features = fetch_stock_prices_parallel(universe)
    print(f"주가 완료: {len(price_features)}/{len(universe)}종목")

    # ── IV 히스토리 로드 (iv_rank용 누적 데이터)
    print("IV 히스토리 로드 중...")
    iv_history = load_iv_history()
    print(f"IV 히스토리: {len(iv_history)}종목 적재됨")

    # ── Massive API: 오늘 IV + greeks (병렬)
    print("Massive API 스냅샷 조회 중 (Chain Snapshot, 15분 딜레이)...")
    today_snapshots = fetch_all_snapshots_parallel(universe, scan_date, max_workers=10)
    snap_ok = sum(1 for s in today_snapshots.values() if s.get('avg_iv_long') is not None)
    print(f"스냅샷 완료: {snap_ok}/{len(universe)}종목 IV 수신")

    if snap_ok < max(1, len(universe) * 0.5):
        send_telegram(
            f"❌ [IV 스캐너] {scan_date}\n"
            f"IV 데이터 부족 ({snap_ok}/{len(universe)}종목)\n"
            f"Massive API 오류 또는 장 마감 직후 지연 가능성. 재시도 중..."
        )
        sys.exit(1)

    # ── IV 히스토리 업데이트 (오늘 avg_iv_long 추가)
    iv_history = update_iv_history(iv_history, today_snapshots, scan_date)
    save_iv_history(iv_history)
    print("IV 히스토리 저장 완료 (iv_history.json)")

    # ── S3 day_aggs: 콜 거래량 히스토리 로드 (당일 제외 과거 20일)
    # 당일 S3 파일은 다음날 ET 11:00 이후 제공 → 오늘은 Chain Snapshot 값으로 대체
    print("S3 콜 거래량 히스토리 로드 중 (과거 20거래일, 당일 제외)...")
    prev_20_days = get_prev_n_trading_days_incl(scan_date, 21)[:-1]  # 당일 제외
    call_vol_by_day = load_call_volume_parallel(prev_20_days, universe_set)
    print(f"콜 거래량 로드 완료: {sum(1 for d in call_vol_by_day.values() if d)}일 성공")

    # 종목별 21일 call_vol 리스트 구성 (과거 20일 S3 + 오늘 Chain Snapshot)
    call_vol_hist_per_sym = defaultdict(list)
    for day in prev_20_days:
        day_data = call_vol_by_day.get(day, {})
        for sym in universe:
            call_vol_hist_per_sym[sym].append(day_data.get(sym, 0) or 0)
    # 오늘 콜 거래량: Chain Snapshot 결과에서 추출
    for sym in universe:
        snap = today_snapshots.get(sym, {})
        call_vol_hist_per_sym[sym].append(snap.get('total_call_vol', 0) or 0)

    # ── 전 종목 피처 합산
    print("피처 계산 중...")
    all_features = {}

    for sym in universe:
        pf   = price_features.get(sym)
        snap = today_snapshots.get(sym, {})

        if not pf or not snap.get('avg_iv_long'):
            continue

        # iv_rank
        iv_hist = iv_history.get(sym, [])
        iv_rank = calc_iv_rank(snap['avg_iv_long'], iv_hist)

        # call_vol z-score (21일)
        cv_list      = call_vol_hist_per_sym[sym]
        call_vol_z21 = calc_call_vol_z21(cv_list)

        all_features[sym] = {
            'close':              pf['close'],
            'rvol20':             pf['rvol20'],
            'ma20_ratio':         pf['ma20_ratio'],
            'ma60_ratio':         pf['ma60_ratio'],
            'avg_iv_w6':          snap.get('avg_iv_w6'),
            'avg_iv_long':        snap['avg_iv_long'],
            'avg_iv_xlong':       snap.get('avg_iv_xlong'),
            'theta_iv_ratio':     snap.get('theta_iv_ratio'),
            'total_call_vol_z21': call_vol_z21,
            'iv_rank':            iv_rank,
            'vix':                vix_today,
            'vix_z21':            vix_z21,
        }

    print(f"피처 완료: {len(all_features)}종목")

    if len(all_features) < max(1, len(universe) * 0.5):
        send_telegram(
            f"⚠️ [IV 스캐너] {scan_date}\n"
            f"유니버스 절반 이상 데이터 부족 ({len(all_features)}/{len(universe)}). 스캔 스킵."
        )
        sys.exit(1)

    # ── 횡단면 순위
    add_cs_ranks(all_features)

    # 시장 필터 (유니버스 중앙값)
    ma60_vals = [d['ma60_ratio'] for d in all_features.values() if d.get('ma60_ratio') is not None]
    mkt_ma60  = statistics.median(ma60_vals) if ma60_vals else 0.0
    print(f"mkt_ma60: {mkt_ma60:+.4f}")

    # ── 전략 신호 판정
    signals_by_strategy = {}
    for sym, row in all_features.items():
        for strat, fn in [
            ('A', lambda r: signal_A(r, mkt_ma60)),
            ('B', lambda r: signal_B(r, mkt_ma60, vix_z21)),
            ('C', lambda r: signal_C(r, mkt_ma60)),
            ('D', lambda r: signal_D(r)),
        ]:
            if fn(row):
                signals_by_strategy.setdefault(strat, []).append((sym, row))

    total_sigs = sum(len(v) for v in signals_by_strategy.values())
    print(f"신호: {total_sigs}건 "
          f"(A:{len(signals_by_strategy.get('A', []))} "
          f"B:{len(signals_by_strategy.get('B', []))} "
          f"C:{len(signals_by_strategy.get('C', []))} "
          f"D:{len(signals_by_strategy.get('D', []))})")

    # ── positions.json 자동 추가
    if signals_by_strategy:
        entry_date = add_trading_days(scan_date, 1)
        exit_date  = add_trading_days(entry_date, 30)
        add_signals_to_positions(signals_by_strategy, entry_date, exit_date)

    # ── Telegram: 신호 발송
    msg = format_signal_message(scan_date, signals_by_strategy, vix_today, vix_z21, mkt_ma60)
    send_telegram(msg)

    # ── 경고선 모니터링 (보유 포지션)
    positions       = load_positions()
    price_dict_cache = {}

    for pos in positions:
        sym        = pos['symbol']
        entry_date = pos['entry_date']
        strat      = pos['strategy']
        exit_date  = pos.get('exit_date', '')

        if exit_date and exit_date < scan_date:
            continue
        if strat not in WARNING_THRESHOLDS:
            continue

        pf = price_features.get(sym)
        if not pf:
            continue

        if sym not in price_dict_cache:
            price_dict_cache[sym] = pf.get('_price_dict', {})

        entry_price   = price_dict_cache[sym].get(entry_date)
        current_price = pf['close']

        if not entry_price:
            print(f"  진입 종가 없음 ({sym} {entry_date}), 스킵")
            continue

        current_ret      = current_price / entry_price - 1
        td, alert        = check_position_alert(entry_date, strat, current_ret, scan_date)

        if alert in ('WARNING', 'ALARM'):
            warn_msg = format_warning_message(pos, td, current_ret, alert)
            send_telegram(warn_msg)
            print(f"  경고: {sym} td+{td} {alert} ({current_ret*100:.1f}%)")

    print("=== 완료 ===")


if __name__ == "__main__":
    main()
