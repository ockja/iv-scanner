"""
collect_oi_cloud.py — GitHub Actions용 CBOE OI 수집기 (S3 없음)

collect_oi.py 에서 S3 의존성만 제거한 버전.
oi_snapshots/YYYY-MM-DD.csv.gz 로컬 저장만 수행.
"""

import os, io, gzip, csv, re, time, sys
import urllib.request, urllib.error, json
from datetime import datetime, timedelta, timezone
from collections import defaultdict, Counter
from concurrent.futures import ThreadPoolExecutor, as_completed

# ── 환경변수
COLLECT_DATE = os.environ.get("COLLECT_DATE", "").strip()

CBOE_URL = "https://cdn.cboe.com/api/global/delayed_quotes/options/{ticker}.json"
HEADERS  = {"User-Agent": "Mozilla/5.0"}

# ── 속도 설정
REQUEST_DELAY  = 0.6
MAX_WORKERS    = 1
RETRY_WAIT_429 = 20
MAX_RETRY      = 5

OCC_RE = re.compile(r"^([A-Z][A-Z0-9 .]{0,5}?)(\d{6})([CP])(\d{8})$")

US_HOLIDAYS = {
    # 2025 (출처: NYSE https://www.nyse.com/markets/hours-calendars)
    "2025-01-01",  # New Year's Day
    "2025-01-20",  # MLK Day
    "2025-02-17",  # Presidents' Day
    "2025-04-18",  # Good Friday
    "2025-05-26",  # Memorial Day
    "2025-06-19",  # Juneteenth
    "2025-07-04",  # Independence Day
    "2025-09-01",  # Labor Day
    "2025-11-27",  # Thanksgiving Day
    "2025-12-25",  # Christmas Day
    # 2026 (출처: NYSE https://www.nyse.com/markets/hours-calendars)
    "2026-01-01",  # New Year's Day
    "2026-01-19",  # MLK Day
    "2026-02-16",  # Presidents' Day
    "2026-04-03",  # Good Friday
    "2026-05-25",  # Memorial Day
    "2026-06-19",  # Juneteenth
    "2026-07-03",  # Independence Day observed (7/4 토요일)
    "2026-09-07",  # Labor Day
    "2026-11-26",  # Thanksgiving Day
    "2026-12-25",  # Christmas Day
    # 2027 (출처: NYSE https://www.nyse.com/markets/hours-calendars)
    "2027-01-01",  # New Year's Day
    "2027-01-18",  # MLK Day
    "2027-02-15",  # Presidents' Day
    "2027-03-26",  # Good Friday
    "2027-05-31",  # Memorial Day
    "2027-06-18",  # Juneteenth observed (6/19 토요일)
    "2027-07-05",  # Independence Day observed (7/4 일요일)
    "2027-09-06",  # Labor Day
    "2027-11-25",  # Thanksgiving Day
    "2027-12-24",  # Christmas Day observed (12/25 토요일)
}


def is_trading_day(d):
    return d.weekday() < 5 and d.strftime("%Y-%m-%d") not in US_HOLIDAYS

def now_et():
    utc_now = datetime.now(timezone.utc)
    month = utc_now.month
    offset = -4 if 3 <= month <= 10 else -5
    return utc_now + timedelta(hours=offset)

def get_collect_date():
    if COLLECT_DATE:
        return COLLECT_DATE
    et = now_et()
    d  = et
    market_close = et.replace(hour=16, minute=15, second=0, microsecond=0)
    if is_trading_day(d) and et < market_close:
        d -= timedelta(days=1)
    while not is_trading_day(d):
        d -= timedelta(days=1)
    return d.strftime("%Y-%m-%d")

def market_close_guard(collect_date):
    et       = now_et()
    today_et = et.strftime("%Y-%m-%d")
    if collect_date != today_et:
        return
    market_close = et.replace(hour=16, minute=15, second=0, microsecond=0)
    if et < market_close:
        print(f"  ❌ 장 미마감: 현재 {et.strftime('%H:%M')} ET — 16:15 ET 이후 재실행")
        sys.exit(1)


def load_universe():
    path = os.path.join(os.path.dirname(__file__), "universe.txt")
    if not os.path.exists(path):
        print("  ❌ universe.txt 없음")
        sys.exit(1)
    with open(path) as f:
        tickers = [l.strip().upper() for l in f if l.strip() and not l.startswith("#")]
    print(f"  유니버스: {len(tickers)}개")
    return tickers


def cboe_ticker_candidates(ticker):
    candidates = [ticker]
    if "." in ticker:
        candidates.append(ticker.replace(".", ""))
    return candidates


def fetch_cboe_url(url, ticker, retry=0):
    try:
        req = urllib.request.Request(url, headers=HEADERS)
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read()), None
    except urllib.error.HTTPError as e:
        if e.code == 429:
            if retry < MAX_RETRY:
                wait = RETRY_WAIT_429 * (retry + 1)
                print(f"    [{ticker}] 429 — {wait}s 대기 ({retry+1}/{MAX_RETRY})")
                time.sleep(wait)
                return fetch_cboe_url(url, ticker, retry + 1)
            return None, "HTTP 429"
        if e.code == 503 and retry < MAX_RETRY:
            time.sleep(5)
            return fetch_cboe_url(url, ticker, retry + 1)
        return None, f"HTTP {e.code}"
    except urllib.error.URLError as e:
        if retry < MAX_RETRY:
            time.sleep(2)
            return fetch_cboe_url(url, ticker, retry + 1)
        return None, f"URLError: {e.reason}"
    except Exception as e:
        if retry < MAX_RETRY:
            time.sleep(2)
            return fetch_cboe_url(url, ticker, retry + 1)
        return None, str(e)


def fetch_cboe(ticker):
    last_err = None
    for candidate in cboe_ticker_candidates(ticker):
        url = CBOE_URL.format(ticker=candidate)
        data, err = fetch_cboe_url(url, candidate)
        if data is not None:
            return data, candidate, None
        last_err = err
    return None, ticker, last_err


def parse_occ(contract_str):
    s = contract_str.strip().replace(" ", "")
    m = OCC_RE.match(s)
    if not m:
        return None
    symbol = m.group(1).strip()
    try:
        expiry = datetime.strptime("20" + m.group(2), "%Y%m%d").strftime("%Y-%m-%d")
    except ValueError:
        return None
    return symbol, expiry, m.group(3), int(m.group(4)) / 1000.0


def parse_cboe(ticker, data, collect_date):
    if not data:
        return []
    try:
        opts = data["data"]["options"]
    except (KeyError, TypeError):
        return []
    rows = []
    for o in opts:
        parsed = parse_occ(o.get("option", ""))
        if not parsed:
            continue
        sym, expiry, opt_type, strike = parsed
        if sym.replace(".", "") != ticker.replace(".", ""):
            continue

        def _f(key):
            v = o.get(key)
            try:
                return float(v) if v is not None else None
            except (ValueError, TypeError):
                return None

        vol = _f("volume")
        oi  = _f("open_interest")
        if (not vol or vol == 0) and (not oi or oi == 0):
            continue
        rows.append({
            "date":          collect_date,
            "symbol":        sym,
            "contract":      o.get("option", "").strip(),
            "expiry":        expiry,
            "strike":        strike,
            "type":          opt_type,
            "volume":        int(vol) if vol else 0,
            "open_interest": int(oi)  if oi  else 0,
            "iv":            _f("iv"),
            "delta":         _f("delta"),
            "gamma":         _f("gamma"),
            "theta":         _f("theta"),
            "vega":          _f("vega"),
        })
    return rows


FIELDNAMES = ["date","symbol","contract","expiry","strike","type",
              "volume","open_interest","iv","delta","gamma","theta","vega"]

def rows_to_csvgz(rows):
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=FIELDNAMES)
    writer.writeheader()
    writer.writerows(rows)
    return gzip.compress(buf.getvalue().encode("utf-8"))

def load_csvgz(path):
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return list(csv.DictReader(f))

def append_csvgz(path, new_rows):
    existing = load_csvgz(path)
    all_rows = existing + new_rows
    body = rows_to_csvgz(all_rows)
    with open(path, "wb") as f:
        f.write(body)
    return all_rows

def save_failures(path, failures):
    with open(path, "w") as f:
        json.dump(failures, f, indent=2)

def load_failures(path):
    with open(path) as f:
        return json.load(f)


def run_collect(tickers, collect_date):
    all_rows = []
    ok_count = 0
    failures = {}
    lock     = __import__("threading").Lock()

    def collect_one(ticker):
        t0 = time.monotonic()
        data, working, err = fetch_cboe(ticker)
        elapsed = time.monotonic() - t0
        remaining = max(0.0, REQUEST_DELAY - elapsed)
        if remaining > 0:
            time.sleep(remaining)
        if data is None:
            return ticker, [], err
        rows = parse_cboe(working, data, collect_date)
        if not rows:
            return ticker, [], "no_options"
        return ticker, rows, None

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(collect_one, t): t for t in tickers}
        done = 0
        for fut in as_completed(futures):
            ticker, rows, err = fut.result()
            done += 1
            with lock:
                if rows:
                    all_rows.extend(rows)
                    ok_count += 1
                else:
                    failures[ticker] = err or "unknown"
            if done % 100 == 0 or done == len(tickers):
                print(f"  진행: {done}/{len(tickers)}  성공={ok_count}  실패={len(failures)}  행={len(all_rows):,}")

    return all_rows, failures


def main():
    collect_date = get_collect_date()
    now_kst = datetime.now(timezone.utc) + timedelta(hours=9)

    print(f"=== collect_oi_cloud.py ===")
    print(f"실행: {now_kst.strftime('%Y-%m-%d %H:%M:%S')} KST  /  ET: {now_et().strftime('%H:%M')}")
    print(f"수집 날짜: {collect_date}")

    market_close_guard(collect_date)

    save_dir   = os.path.join(os.path.dirname(__file__), "oi_snapshots")
    os.makedirs(save_dir, exist_ok=True)
    local_path = os.path.join(save_dir, f"{collect_date}.csv.gz")
    fail_path  = os.path.join(save_dir, f"{collect_date}.failed.json")

    # 재시도 모드
    if os.path.exists(local_path) and os.path.exists(fail_path):
        prev_failures = load_failures(fail_path)
        retry_tickers = list(prev_failures.keys())
        print(f"  🔄 재시도 모드: {len(retry_tickers)}개")
        new_rows, new_failures = run_collect(retry_tickers, collect_date)
        if new_rows:
            append_csvgz(local_path, new_rows)
        if new_failures:
            save_failures(fail_path, new_failures)
        else:
            os.remove(fail_path)
        return

    # 이미 완전 수집됨
    if os.path.exists(local_path) and not os.path.exists(fail_path):
        size_kb = os.path.getsize(local_path) / 1024
        print(f"  ⏭️  이미 완전 수집됨: {size_kb:.1f} KB — 스킵")
        sys.exit(0)

    # 최초 수집
    tickers = load_universe()
    print(f"요청간격: {REQUEST_DELAY}s  병렬: {MAX_WORKERS}\n")

    all_rows, failures = run_collect(tickers, collect_date)

    if not all_rows:
        reason_counts = Counter(failures.values())
        print("\n실패 원인 요약:")
        for reason, cnt in reason_counts.most_common():
            samples = [t for t, r in failures.items() if r == reason]
            print(f"  [{reason}] {cnt}개: {', '.join(samples[:10])}")
        print("수집 데이터 없음. 종료.")
        sys.exit(1)

    body = rows_to_csvgz(all_rows)
    with open(local_path, "wb") as f:
        f.write(body)
    size_kb = len(body) / 1024
    print(f"\n  ✅ 저장 완료: {local_path}  ({size_kb:.1f} KB)")
    print(f"  성공: {len(tickers)-len(failures)}종목  실패: {len(failures)}종목  총: {len(all_rows):,}행")

    if failures:
        save_failures(fail_path, failures)
        reason_counts = Counter(failures.values())
        print(f"\n실패 원인:")
        for reason, cnt in reason_counts.most_common():
            samples = [t for t, r in failures.items() if r == reason]
            print(f"  [{reason}] {cnt}개: {', '.join(samples[:10])}")


if __name__ == "__main__":
    main()
