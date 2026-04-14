"""
IV 히스토리 초기화 스크립트 (일회성 실행)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
S3 day_aggs (close 컬럼) + Black-Scholes로
과거 252 거래일의 avg_iv_long (DTE 21~60 평균 IV)를 역산해
iv_history.json을 생성한다.

이 파일을 git에 커밋해두면 iv_scanner.py가 즉시 iv_rank를 계산할 수 있다.

실행 방법:
  cd iv_scanner/
  S3_ACCESS_KEY=... S3_SECRET_KEY=... python init_iv_history.py

소요 시간: 약 15~40분 (252일 × S3 파일 로드 + BS 계산)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
"""

import os, io, gzip, csv, re, hmac, hashlib, math, json, time, threading
import requests
from datetime import datetime, timedelta, timezone
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed

# ── 환경변수
S3_ACCESS_KEY = os.environ["S3_ACCESS_KEY"]
S3_SECRET_KEY = os.environ["S3_SECRET_KEY"]

S3_BUCKET = "flatfiles"
S3_HOST   = "files.massive.com"

SCRIPT_DIR      = os.path.dirname(os.path.abspath(__file__))
UNIVERSE_FILE   = os.path.join(SCRIPT_DIR, "universe.txt")
IV_HISTORY_FILE = os.path.join(SCRIPT_DIR, "iv_history.json")

# IV 계산 파라미터
RISK_FREE_RATE = 0.045   # 무위험이자율 근사값 (4.5%)
DTE_MIN        = 21      # avg_iv_long 하한 DTE
DTE_MAX        = 60      # avg_iv_long 상한 DTE
MIN_VOLUME     = 1       # 최소 거래량 (가격 신뢰성)
MIN_PRICE      = 0.05    # 최소 옵션 종가 ($)
STRIKE_RATIO   = (0.6, 1.8)  # 허용 K/S 범위 (딥 ITM/OTM 제외)
HISTORY_DAYS   = 480     # 구성할 히스토리 길이


# ════════════════════════════════════════════════════════════════
# 공휴일 & 거래일 유틸
# ════════════════════════════════════════════════════════════════

US_HOLIDAYS = {
    "2024-01-01","2024-01-15","2024-02-19","2024-03-29",
    "2024-05-27","2024-06-19","2024-07-04","2024-09-02",
    "2024-11-28","2024-12-25",
    "2025-01-01","2025-01-20","2025-02-17","2025-04-18",
    "2025-05-26","2025-06-19","2025-07-04","2025-09-01",
    "2025-11-27","2025-12-25",
    "2026-01-01","2026-01-19","2026-02-16","2026-04-03",
    "2026-05-25","2026-06-19","2026-07-03","2026-09-07",
    "2026-11-26","2026-12-25",
}


def is_trading_day(d):
    return d.weekday() < 5 and d.strftime("%Y-%m-%d") not in US_HOLIDAYS


def get_prev_n_trading_days_incl(date_str, n):
    days, d = [], datetime.strptime(date_str, "%Y-%m-%d")
    while len(days) < n:
        if is_trading_day(d):
            days.append(d.strftime("%Y-%m-%d"))
        d -= timedelta(days=1)
    return list(reversed(days))


def today_str():
    d = datetime.now(timezone.utc)
    while not is_trading_day(d):
        d -= timedelta(days=1)
    return d.strftime("%Y-%m-%d")


# ════════════════════════════════════════════════════════════════
# S3 로더
# ════════════════════════════════════════════════════════════════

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


def load_day_aggs(date_str):
    y, m = date_str[:4], date_str[5:7]
    key  = f"us_options_opra/day_aggs_v1/{y}/{m}/{date_str}.csv.gz"
    try:
        raw = s3_get(key)
        with gzip.open(io.BytesIO(raw), "rt", encoding="utf-8") as f:
            return list(csv.DictReader(f))
    except Exception as e:
        print(f"  S3 실패 ({date_str}): {e}")
        return []


# ════════════════════════════════════════════════════════════════
# 옵션 파서
# ════════════════════════════════════════════════════════════════

TICKER_RE = re.compile(r"^O:([A-Z\.]+)(\d{6})([CP])(\d{8})$")


def parse_option(raw, scan_date_str):
    """반환: (underlying, opt_type, strike, dte) 또는 None"""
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


# ════════════════════════════════════════════════════════════════
# Black-Scholes IV 역산 (순수 Python, scipy 불필요)
# ════════════════════════════════════════════════════════════════

def _norm_cdf(x):
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _norm_pdf(x):
    return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)


def _bs_call(S, K, T, r, sigma):
    if T < 1e-9:
        return max(0.0, S - K)
    d1 = (math.log(S / K) + (r + 0.5 * sigma ** 2) * T) / (sigma * math.sqrt(T))
    d2 = d1 - sigma * math.sqrt(T)
    return S * _norm_cdf(d1) - K * math.exp(-r * T) * _norm_cdf(d2)


def _bs_put(S, K, T, r, sigma):
    # 풋-콜 패리티
    return _bs_call(S, K, T, r, sigma) - S + K * math.exp(-r * T)


def _bs_vega(S, K, T, r, sigma):
    """vega = dC/d(sigma). 콜과 풋 동일."""
    if T < 1e-9 or sigma < 1e-9:
        return 0.0
    d1 = (math.log(S / K) + (r + 0.5 * sigma ** 2) * T) / (sigma * math.sqrt(T))
    return S * math.sqrt(T) * _norm_pdf(d1)


def calc_iv(opt_price, S, K, T, opt_type='C', r=RISK_FREE_RATE,
            tol=1e-5, max_iter=50):
    """
    Newton-Raphson으로 내재변동성(IV) 역산.

    opt_price : 옵션 종가 ($)
    S         : 기초자산 가격 ($)
    K         : 행사가격 ($)
    T         : 만기까지 연수 (dte / 365)
    opt_type  : 'C' or 'P'
    반환      : IV (소수, 예: 0.35 = 35%) 또는 None (수렴 실패)
    """
    if T < 1e-6 or S <= 0 or K <= 0 or opt_price < MIN_PRICE:
        return None

    price_fn = _bs_call if opt_type == 'C' else _bs_put

    # 내재가치 체크 (가격이 내재가치보다 낮으면 계산 불가)
    intrinsic = max(0.0, S - K) if opt_type == 'C' else max(0.0, K - S)
    if opt_price < intrinsic * 0.95:
        return None

    # 초기 추정값 (Brenner & Subrahmanyam 근사)
    sigma = max(0.05, min(math.sqrt(2 * math.pi / T) * opt_price / S, 5.0))

    for _ in range(max_iter):
        try:
            price = price_fn(S, K, T, r, sigma)
            vega  = _bs_vega(S, K, T, r, sigma)
        except (ValueError, ZeroDivisionError):
            return None

        if vega < 1e-10:
            break

        delta = (price - opt_price) / vega
        sigma_new = sigma - delta

        if sigma_new <= 0.001:
            sigma_new = sigma * 0.5

        if abs(sigma_new - sigma) < tol:
            sigma = sigma_new
            break

        sigma = sigma_new

    return sigma if 0.01 <= sigma <= 5.0 else None


# ════════════════════════════════════════════════════════════════
# 주가 히스토리 (Yahoo Finance, 2년치)
# ════════════════════════════════════════════════════════════════

def fetch_price_history_all(universe):
    """
    {symbol: {date_str: close_price}} 반환.
    Yahoo Finance range='2y' → 약 504 거래일.
    """
    result = {}

    def _fetch(sym):
        try:
            resp = requests.get(
                f"https://query1.finance.yahoo.com/v8/finance/chart/{sym}",
                params={"interval": "1d", "range": "2y"},
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=15,
            )
            resp.raise_for_status()
            data   = resp.json()["chart"]["result"][0]
            closes = data["indicators"]["quote"][0]["close"]
            tss    = data["timestamp"]
            price_dict = {}
            for ts, c in zip(tss, closes):
                if c is not None:
                    ds = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
                    price_dict[ds] = float(c)
            return sym, price_dict
        except Exception as e:
            print(f"  Yahoo 실패 ({sym}): {e}")
            return sym, {}

    print(f"  주가 히스토리 로드 중 ({len(universe)}종목)...", flush=True)
    done = 0
    with ThreadPoolExecutor(max_workers=20) as pool:
        futs = {pool.submit(_fetch, sym): sym for sym in universe}
        for fut in as_completed(futs):
            sym, pd = fut.result()
            if pd:
                result[sym] = pd
            done += 1
            if done % 50 == 0 or done == len(universe):
                print(f"    주가: {done}/{len(universe)}종목", flush=True)

    print(f"  주가 로드 완료: {len(result)}/{len(universe)}종목", flush=True)
    return result


# ════════════════════════════════════════════════════════════════
# 하루치 avg_iv_long 계산
# ════════════════════════════════════════════════════════════════

def compute_avg_iv_long_for_day(date_str, rows, universe_set, price_histories):
    """
    S3 day_aggs rows에서 universe 종목의 avg_iv_long(DTE 21~60)을 계산.

    반환: {symbol: avg_iv_long}
    """
    scan_dt = datetime.strptime(date_str, "%Y-%m-%d")
    iv_buckets = defaultdict(list)

    for row in rows:
        ticker_raw = row.get("ticker", "")
        parsed = parse_option(ticker_raw, date_str)
        if not parsed:
            continue

        underlying, opt_type, strike, dte = parsed

        if underlying not in universe_set:
            continue
        if not (DTE_MIN <= dte <= DTE_MAX):
            continue

        # 거래량 필터
        try:
            vol = float(row.get("volume") or row.get("v") or 0)
        except (ValueError, TypeError):
            vol = 0
        if vol < MIN_VOLUME:
            continue

        # 옵션 종가
        try:
            opt_close = float(row.get("close") or row.get("c") or 0)
        except (ValueError, TypeError):
            opt_close = 0
        if opt_close < MIN_PRICE:
            continue

        # 기초자산 가격
        ph = price_histories.get(underlying, {})
        S  = ph.get(date_str)
        if not S or S <= 0:
            continue

        # 극단 행사가 제외
        ratio = strike / S
        if not (STRIKE_RATIO[0] <= ratio <= STRIKE_RATIO[1]):
            continue

        # Black-Scholes IV 역산
        T  = dte / 365.0
        iv = calc_iv(opt_close, S, strike, T, opt_type)
        if iv is not None:
            iv_buckets[underlying].append(iv)

    # 종목별 평균 IV
    result = {}
    for sym, ivs in iv_buckets.items():
        if len(ivs) >= 3:   # 최소 3개 컨트랙트 이상일 때만 신뢰
            result[sym] = sum(ivs) / len(ivs)

    return result


# ════════════════════════════════════════════════════════════════
# 유니버스 로드
# ════════════════════════════════════════════════════════════════

def load_universe():
    if not os.path.exists(UNIVERSE_FILE):
        print(f"ERROR: universe.txt 없음 ({UNIVERSE_FILE})")
        return []
    with open(UNIVERSE_FILE, "r") as f:
        return [
            line.strip().upper()
            for line in f
            if line.strip() and not line.startswith('#')
        ]


# ════════════════════════════════════════════════════════════════
# 메인
# ════════════════════════════════════════════════════════════════

def main():
    print("=" * 60)
    print("IV 히스토리 초기화 스크립트")
    print("=" * 60)

    # 유니버스
    universe = load_universe()
    if not universe:
        print("ERROR: universe.txt 비어있음. 종목을 먼저 추가하세요.")
        return
    universe_set = set(universe)
    print(f"유니버스: {len(universe)}종목")

    # 기존 히스토리 로드 (있으면 이어쓰기)
    if os.path.exists(IV_HISTORY_FILE):
        with open(IV_HISTORY_FILE, "r") as f:
            iv_history = json.load(f)
        print(f"기존 iv_history.json 로드: {len(iv_history)}종목")
    else:
        iv_history = {}
        print("iv_history.json 없음 → 새로 생성")

    # 대상 날짜 결정 (오늘 포함 과거 252 거래일)
    base_date  = today_str()
    all_days   = get_prev_n_trading_days_incl(base_date, HISTORY_DAYS)
    print(f"대상 기간: {all_days[0]} ~ {all_days[-1]} ({len(all_days)}거래일)")

    # 이미 계산된 날짜 스킵 — date-keyed 포맷 기준
    # 신규 종목(iv_history에 아예 없는 티커) 확인
    new_tickers     = [sym for sym in universe if sym not in iv_history]
    new_tickers_set = set(new_tickers)

    existing_dates = set()
    if iv_history:
        for v in iv_history.values():
            if isinstance(v, dict):
                existing_dates.update(v.keys())

    # 날짜별 처리 대상 집합 결정:
    #   기존 날짜 + 신규 종목 있음 → 신규 종목만 계산 (기존 데이터 재활용)
    #   신규 날짜               → 전체 유니버스 계산
    missing_dates = [d for d in all_days if d not in existing_dates]

    if not new_tickers and not missing_dates:
        print(f"이미 {HISTORY_DAYS}일치 히스토리 완성. 스킵.")
        return

    if new_tickers:
        print(f"  신규 종목 {len(new_tickers)}개 감지:")
        print(f"    {new_tickers[:10]}{'...' if len(new_tickers) > 10 else ''}")
        print(f"  기존 날짜 {len(existing_dates)}일: 신규 종목만 계산 (속도 최적화)")
    if missing_dates:
        print(f"  신규 날짜 {len(missing_dates)}일: 전체 유니버스 계산")

    # 날짜 → 처리할 티커 집합 매핑
    # existing date + new tickers → new_tickers_set
    # missing date               → universe_set
    date_target: dict = {}
    for d in all_days:
        if d in existing_dates:
            if new_tickers_set:
                date_target[d] = new_tickers_set   # 신규 종목만
        else:
            date_target[d] = universe_set           # 전체

    days_to_process = list(date_target.keys())
    if not days_to_process:
        print("처리할 날짜 없음. 완료.")
        return

    # 주가 조회 & S3 다운로드 동시 시작
    # → S3 다운로드는 주가 없어도 되고, IV 계산 직전에만 주가가 있으면 됨
    _price_histories = {}
    _price_ready     = threading.Event()

    def _fetch_prices_bg():
        _price_histories.update(fetch_price_history_all(universe))
        _price_ready.set()

    price_thread = threading.Thread(target=_fetch_prices_bg, daemon=True)
    price_thread.start()
    print("\n[1/3] 주가 히스토리 로드 시작 (백그라운드)...")

    # S3 day_aggs 병렬 로드 + IV 계산
    print(f"[2/3] S3 day_aggs 로드 & IV 역산 ({len(days_to_process)}일) — 주가 조회와 병렬 진행...")
    print(f"      (기존날짜 {len(existing_dates) if new_tickers else 0}일은 신규종목{len(new_tickers)}개만 처리)")

    daily_iv = {}    # {date_str: {symbol: avg_iv_long}}

    def _process_day(date_str):
        rows = load_day_aggs(date_str)
        if not rows:
            return date_str, {}
        # 주가 준비될 때까지 대기 (최대 10분)
        _price_ready.wait(timeout=600)
        target_set = date_target[date_str]
        iv_map = compute_avg_iv_long_for_day(date_str, rows, target_set, _price_histories)
        return date_str, iv_map

    def _flush_to_json(batch_iv):
        """처리된 날짜를 iv_history에 반영하고 즉시 json 저장."""
        for date_str in sorted(batch_iv.keys()):
            iv_map = batch_iv[date_str]
            for sym in universe:
                iv_val = iv_map.get(sym)
                if iv_val is None:
                    continue
                if sym not in iv_history:
                    iv_history[sym] = {}
                if isinstance(iv_history[sym], list):
                    iv_history[sym] = {}
                iv_history[sym][date_str] = round(iv_val, 6)
        with open(IV_HISTORY_FILE, "w") as f:
            json.dump(iv_history, f, separators=(',', ':'))

    SAVE_INTERVAL = 50   # 50일마다 중간 저장
    completed  = 0
    batch_iv   = {}

    with ThreadPoolExecutor(max_workers=12) as pool:
        futs = {pool.submit(_process_day, d): d for d in days_to_process}
        for fut in as_completed(futs):
            date_str, iv_map = fut.result()
            daily_iv[date_str] = iv_map
            batch_iv[date_str] = iv_map
            completed += 1

            if completed % 10 == 0 or completed == len(days_to_process):
                syms_ok = sum(1 for m in daily_iv.values() if m)
                print(f"  진행: {completed}/{len(days_to_process)}일 완료 "
                      f"({syms_ok}일 IV 수신)", flush=True)

            # 50일마다 중간 저장 (중단 시 복구 가능)
            if completed % SAVE_INTERVAL == 0 or completed == len(days_to_process):
                _flush_to_json(batch_iv)
                batch_iv = {}
                print(f"  💾 중간 저장 완료 ({completed}일)", flush=True)

    # iv_history 구성 완료 — 마지막 trim
    print("\n[3/3] iv_history.json 최종 정리 중...")

    # 종목별 HISTORY_DAYS 초과 시 오래된 날짜 제거
    for sym in list(iv_history.keys()):
        entry = iv_history[sym]
        if isinstance(entry, dict) and len(entry) > HISTORY_DAYS:
            keep = sorted(entry.keys())[-HISTORY_DAYS:]
            iv_history[sym] = {d: entry[d] for d in keep}

    # 최종 저장
    with open(IV_HISTORY_FILE, "w") as f:
        json.dump(iv_history, f, separators=(',', ':'))

    # 결과 요약
    complete_syms  = sum(1 for v in iv_history.values() if isinstance(v, dict) and len(v) >= HISTORY_DAYS)
    partial_syms   = sum(1 for v in iv_history.values() if isinstance(v, dict) and 0 < len(v) < HISTORY_DAYS)
    missing_syms   = len(universe) - complete_syms - partial_syms

    print(f"\n완료! iv_history.json 저장됨")
    print(f"  완전 ({HISTORY_DAYS}일): {complete_syms}종목")
    print(f"  부분 (<{HISTORY_DAYS}일): {partial_syms}종목")
    print(f"  데이터 없음:         {missing_syms}종목")
    print()
    print("다음 단계:")
    print("  git add iv_scanner/iv_history.json")
    print("  git commit -m 'chore: init IV history'")
    print("  git push")
    print()
    print("iv_rank가 30일 이상 적재된 종목부터 전략 A 신호 발생 가능.")


if __name__ == "__main__":
    main()
