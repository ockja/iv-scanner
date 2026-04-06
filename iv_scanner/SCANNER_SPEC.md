# IV Rank 스캐너 구현 스펙 — Claude Code용

> 이 문서는 Claude Code가 읽고 스캐너를 구현하기 위한 전체 명세서다.
> 기존 PCR 스캐너(`githun.py` + `dailyscan_yml.py`)의 인프라(S3 접근, GitHub Actions, Telegram)를
> 그대로 재활용하고, 전략 로직만 교체한다.

---

## 0. 참고 파일

| 파일 | 용도 |
|------|------|
| `githun.py` | S3 로드 패턴, Massive API 키 처리, Telegram 발송, 거래일 유틸 — **그대로 복사해서 재활용** |
| `dailyscan_yml.py` | GitHub Actions YML 구조 — **cron/secrets/retry 구조 그대로 복사** |

**Massive API 상세 엔드포인트**: `githun.py`에서 `MASSIVE_BASE = "https://api.massive.com"` 확인됨.
IV, 주가, Greeks(theta) 등 개별 종목 데이터 엔드포인트는 **https://docs.massive.com 에서 직접 조회**하여 구현할 것.
필요한 데이터 목록은 아래 섹션 2에 명시.

---

## 1. 시스템 구조

```
[GitHub Actions — 매 거래일 장 마감 후]
    ↓ (cron: UTC 21:10 = 미국 ET 17:10, 장 마감 40분 후)
[iv_scanner.py]
    ├── VIX 당일 종가 로드
    ├── 유니버스 전 종목 데이터 로드 (Massive S3 or API)
    ├── 피처 계산 (횡단면 순위 포함)
    ├── 4개 전략 필터 적용
    ├── 경고선 모니터링 (보유 중 포지션)
    └── Telegram 발송
```

### GitHub Actions YML

`dailyscan_yml.py` 구조를 복사하되 아래만 변경:
- `cron`: `'10 21 * * 2-6'` (UTC 21:10 = ET 17:10, 화~토)
- `run`: `python iv_scanner.py`
- secrets 동일: `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `MASSIVE_API_KEY`, `TELEGRAM_TOKEN`, `TELEGRAM_CHAT_ID`
- retry 로직 동일 (6회, 10분 간격)

---

## 2. 필요한 데이터 (Massive API에서 획득)

매 실행 시 **당일 기준**으로 아래 데이터를 유니버스 전 종목에 대해 로드:

### 2-1. 종목별 일별 데이터 (당일)

| 변수명 | 설명 | 계산 방법 |
|--------|------|-----------|
| `close` | 당일 종가 | Massive 주가 API |
| `rvol20` | 20일 실현변동성 (연율화) | `std(log(close/close_prev), 20일) × sqrt(252)` |
| `ma20_ratio` | 20일 이평 대비 현재가 비율 | `close / mean(close, 20일) - 1` |
| `ma60_ratio` | 60일 이평 대비 현재가 비율 | `close / mean(close, 60일) - 1` |
| `avg_iv_w6` | DTE 36~42일 옵션 평균 IV | Massive options API, DTE 필터링 후 평균 |
| `avg_iv_long` | DTE 21~60일 옵션 평균 IV | Massive options API, DTE 필터링 후 평균 |
| `avg_iv_xlong` | DTE 90일+ 옵션 평균 IV | Massive options API, DTE 필터링 후 평균 |
| `theta_iv_ratio` | theta/IV 비율 | `mean(theta, DTE 21~60) / mean(IV, DTE 21~60)` |
| `total_call_vol_z21` | 콜 거래량 21일 z-score | `(call_vol_today - mean(call_vol, 21일)) / std(call_vol, 21일)` |
| `iv_rank` | IV Rank (52주 기준, %) | `(IV_today - IV_52w_min) / (IV_52w_max - IV_52w_min) × 100` |
| `vix` | VIX 당일 종가 | Massive API 또는 CBOE 공개 데이터 |
| `vix_z21` | VIX 21일 z-score | `(vix_today - mean(vix, 21일)) / std(vix, 21일)` |

### 2-2. 과거 데이터 요구량

- 주가: 최소 **65거래일** (ma60 계산용)
- 콜 거래량: 최소 **21거래일** (z-score 계산용)
- IV: 최소 **252거래일** (iv_rank 52주 기준)
- VIX: 최소 **21거래일** (vix_z21 계산용)

### 2-3. 유니버스

현재: 103종목 (`universe.txt`에 심볼 목록 관리)
향후: S&P500 + NASDAQ100 확장 예정 (동일 로직 그대로 적용 가능)

---

## 3. 피처 계산 — 핵심 주의사항

### 횡단면 순위 (Cross-Sectional Rank)

전략 필터의 임계값은 **당일 유니버스 전 종목을 기준으로 한 백분위 순위**다.
절대값이 아니라 순위를 써야 한다.

```python
import pandas as pd

def add_cs_ranks(df):
    """df: 당일 전 종목 행, 각 컬럼에 피처 절대값"""
    df['rank_rvol20']          = df['rvol20'].rank(pct=True)
    df['rank_avg_iv_w6']       = df['avg_iv_w6'].rank(pct=True)
    df['rank_avg_iv_long']     = df['avg_iv_long'].rank(pct=True)
    df['rank_avg_iv_xlong']    = df['avg_iv_xlong'].rank(pct=True)
    df['rank_theta_iv_ratio']  = df['theta_iv_ratio'].rank(pct=True)
    df['rank_ma20_ratio']      = df['ma20_ratio'].rank(pct=True)
    df['rank_total_call_vol_z21'] = df['total_call_vol_z21'].rank(pct=True)
    df['rank_iv_rank']         = df['iv_rank'].rank(pct=True)
    return df
```

### 시장 필터 (mkt_ma60)

```python
mkt_ma60 = df['ma60_ratio'].median()  # 유니버스 전 종목 중앙값
```

### VIX z-score

```python
# vix_history: 최근 21일 VIX 종가 리스트 (당일 포함)
vix_mean = statistics.mean(vix_history)
vix_std  = statistics.stdev(vix_history)
vix_z21  = (vix_today - vix_mean) / vix_std if vix_std > 0.01 else 0.0
```

---

## 4. 전략 정의 (A~D)

### WIN 기준
- **30거래일 후 수익률 ≥ +5%** = WIN

---

### 전략 A — VIX < 15 (안정장)

```python
def signal_A(row, mkt_ma60):
    return (
        row['vix'] < 15 and
        row['rank_rvol20']      >= 0.87 and   # 상위 13%
        row['rank_avg_iv_w6']   >= 0.75 and   # 상위 25%
        row['rank_iv_rank']     <= 0.10 and   # 하위 10% (iv_rank 낮은 것)
        row['rank_avg_iv_long'] >= 0.88        # 상위 12%
        # 시장 필터 없음 (VIX<15 자체가 강세장)
    )
```

**기대 성과**

| 시나리오 | 승률(WR) | 기대수익(EV) |
|---------|---------|------------|
| 낙관 (VAL 기준) | **79.5%** | **+16.7%** |
| 중립 (전기간 가중) | ~60% | ~+10% |
| 보수 (TRAIN 기준) | 55.7% | +8.5% |

연간 신호: ~23건(103종목) / ~124건(S&P500+NAS100)

---

### 전략 B — VIX 15~20 (중간 변동성)

```python
def signal_B(row, mkt_ma60, vix_z21):
    return (
        15 <= row['vix'] < 20 and
        row['rank_avg_iv_long'] >= 0.89 and   # 상위 11%
        row['rank_ma20_ratio']  <= 0.12 and   # 하위 12% (가격 눌림)
        vix_z21 < 0 and                        # VIX 하락 추세
        mkt_ma60 >= 0.02                       # 시장이 60일 이평 대비 +2% 이상
    )
```

**기대 성과**

| 시나리오 | 승률(WR) | 기대수익(EV) |
|---------|---------|------------|
| 낙관 (VAL 기준) | **88.2%** | **+26.5%** |
| 중립 (전기간 가중) | ~44% | ~+3% |
| 보수 (TRAIN 기준) | 37.8% | -0.1% |

> ⚠️ TRAIN WR이 낮은 이유: 2022년 약세장(WR 1.4%)이 학습 데이터에 포함됨.
> mkt_ma60 ≥ 0.02 필터가 구조적 약세장을 부분 차단.
> 현실 예측 기준은 낙관~중립 사이를 사용.

연간 신호: ~20건(103종목) / ~106건(S&P500+NAS100)

---

### 전략 C — VIX 20~25 (고변동성)

```python
def signal_C(row, mkt_ma60):
    return (
        20 <= row['vix'] < 25 and
        row['rank_avg_iv_xlong']   >= 0.77 and  # 상위 23% (90일+ IV)
        row['rank_theta_iv_ratio'] >= 0.92 and  # 상위 8% (theta 효율)
        mkt_ma60 >= 0.02                         # 시장 필터
    )
```

> theta_iv_ratio는 음수 (theta는 항상 음수). rank 상위 8% = "덜 음수인 것" = theta 대비 IV가 효율적인 종목.

**기대 성과**

| 시나리오 | 승률(WR) | 기대수익(EV) |
|---------|---------|------------|
| 낙관 (VAL 기준) | **96.4%** | **+30.1%** |
| 중립 (전기간 가중) | ~56% | ~+9% |
| 보수 (TRAIN 기준) | 53.0% | +7.4% |

연간 신호: ~13건(103종목) / ~69건(S&P500+NAS100)

---

### 전략 D — VIX ≥ 25 (위기/급등) ⚠️ 보조 전략

```python
def signal_D(row):
    return (
        row['vix'] >= 25 and
        row['rank_rvol20']             >= 0.80 and  # 상위 20%
        row['rank_total_call_vol_z21'] <= 0.16       # 하위 16% (콜 거래량 조용)
        # 시장 필터 없음 — VIX≥25는 위기 자체. mkt 필터 추가 시 신호 전부 소멸
    )
```

**기대 성과**

| 시나리오 | 승률(WR) | 기대수익(EV) |
|---------|---------|------------|
| 낙관 (HO 2025 기준) | **95.3%** | **+30.0%** |
| 중립 (전기간 가중) | ~54% | ~+8% |
| 보수 (TRAIN 기준) | 52.2% | +7.2% |

> ⚠️ Bonferroni 통계 미통과 — 이벤트 의존형 전략. 평상시 신호 거의 없음.
> VIX≥25 위기 시에 보조 참고용으로만 사용. 단독 메인 전략으로 쓰지 말 것.

연간 신호: 이벤트 의존 (관세충격·COVID급 위기 시 집중 발생)

---

## 5. 경고선 모니터링 (보유 포지션 대상)

신호 발생일 기준으로 5/10/15/21 거래일 후 체크포인트에서 수익률을 확인한다.
**자동 청산은 하지 않는다.** 아래 선 이탈 시 Telegram 경고 알림만 발송.

```python
WARNING_THRESHOLDS = {
    # [td+5, td+10, td+15, td+21]
    'A': {'warning': [-0.068, -0.065, -0.104, -0.117],
          'alarm':   [-0.090, -0.102, -0.144, -0.165]},
    'B': {'warning': [-0.085, -0.115, -0.150, -0.162],
          'alarm':   [-0.113, -0.168, -0.206, -0.230]},
    'C': {'warning': [-0.067, -0.090, -0.098, -0.108],
          'alarm':   [-0.109, -0.126, -0.136, -0.160]},
    'D': {'warning': [-0.081, -0.093, -0.106, -0.101],
          'alarm':   [-0.122, -0.145, -0.165, -0.149]},
}
# warning = P10 (하위 10%), alarm = P5 (하위 5%)
# 경고: "추가 주의 필요" / 위험: "사람이 직접 검토"
```

### 체크포인트 도달 판단

```python
def check_position(entry_date, strategy, current_ret, today):
    """
    entry_date: 신호 발생일 (거래일 기준)
    strategy: 'A', 'B', 'C', 'D'
    current_ret: 오늘 종가 기준 수익률 (소수, 예: -0.09 = -9%)
    today: 오늘 날짜
    """
    td = count_trading_days(entry_date, today)  # 경과 거래일 수
    thresholds = WARNING_THRESHOLDS[strategy]

    # 체크포인트별 확인
    checkpoints = [(5, 0), (10, 1), (15, 2), (21, 3)]
    for cp_day, idx in checkpoints:
        if td == cp_day:
            if current_ret <= thresholds['alarm'][idx]:
                return 'ALARM'    # 위험선 이탈
            elif current_ret <= thresholds['warning'][idx]:
                return 'WARNING'  # 경고선 이탈
    return 'OK'
```

---

## 6. 사람이 검토해야 할 기준 (경고/위험 알림 수신 시)

경고선 알림은 **자동 청산 트리거가 아니다.** 아래 순서로 판단:

### Step 1 — 하락 원인 파악 (가장 중요)

| 원인 | 판단 |
|------|------|
| 시장 전체 하락 (S&P500도 비슷하게 하락) | **보유 유지** — 전략 thesis (종목별 IV 이상치) 여전히 살아있음 |
| 종목 고유 악재 (실적 쇼크, 소송, 회계 이슈, CEO 교체) | **청산 검토** — thesis 붕괴 |
| 섹터 전체 하락 (금리 충격 등) | 시장 원인과 동일하게 보유 유지 |

### Step 2 — 현재 IV 수준 확인

| 상황 | 판단 |
|------|------|
| 진입 당시 대비 IV 여전히 높음 | **보유** — 옵션시장이 회복 가능성을 여전히 반영 |
| IV 급락 (IV crush 발생) | **청산 검토** — 이상치가 사라짐, thesis 소멸 |

### Step 3 — 잔여 기간 고려

| 체크포인트 | 남은 보유기간 | 기준 |
|-----------|------------|------|
| td+5 경고 | 25거래일 남음 | 회복 시간 충분 → 높은 기준 적용. Step 1+2 둘 다 해당해야 청산 |
| td+10 경고 | 20거래일 남음 | 마찬가지 보유 우선 |
| td+15 경고 | 15거래일 남음 | Step 1 또는 Step 2 하나라도 해당하면 청산 고려 |
| td+21 위험 | 9거래일 남음 | 위험선 이탈 자체가 청산 신호에 가까움 |

### 핵심 원칙

> **"시장이 같이 빠진 건 보유 이유, 종목 자체가 망가진 건 청산 이유."**
> 이 전략들의 알파는 "일시적 dip에서 IV 이상치 종목 매수"에서 나온다.
> 시장이 빠져도 종목 thesis가 유효하면 회복 기대가 맞다.
> 과거 데이터에서 자동 청산이 항상 EV를 낮춘 이유가 이것이다.

---

## 7. Telegram 메시지 포맷

### 신규 신호 발생 시

```
📡 [IV 스캐너] 2026-04-07 신호

🟢 전략 A (VIX<15 안정장)
  AAPL  rvol=0.41 | iv_long=0.48 | iv_rank=6.2%
  기대: WR ~80% | EV ~+17% (낙관) / WR ~60% | EV ~+10% (중립)
  보유: 30거래일 → 2026-05-20 청산 예정

🟡 전략 B (VIX 15~20)
  NVDA  iv_long=0.52 | ma20=-0.04 | vix_z21=-0.3
  기대: WR ~88% | EV ~+27% (낙관) / WR ~44% | EV ~+3% (중립)
  보유: 30거래일 → 2026-05-20 청산 예정

⚠️ 시장 필터 (mkt_ma60): +0.034 ✅
📊 VIX: 16.8 | vix_z21: -0.41
```

### 신호 없을 때

```
📡 [IV 스캐너] 2026-04-07
신호 없음
VIX: 16.8 (VIX15~20 레짐) | mkt_ma60: +0.034
```

### 경고선 알림 (보유 포지션)

```
⚠️ [경고] AAPL — 전략 A
진입: 2026-03-01 | 오늘: td+27 | 현재 수익률: -9.2%

🔴 위험선 이탈 (td+21 기준: -11.7% 경고 / -16.5% 위험)
현재 -9.2%는 경고선(P10) 이탈

[사람이 확인할 것]
1. 오늘 S&P500 등락률: ___% (시장 전체 탓인가?)
2. AAPL 종목 뉴스 있나? (악재 여부)
3. 현재 IV 수준 진입 당시 대비 변화?
4. 잔여기간 3거래일 — 기준 강화 적용

자동청산 없음. 직접 판단 후 조치.
```

---

## 8. 구현 시 주의사항

### 룩어헤드 바이어스 방지

- 모든 피처는 **당일 장 마감 후** 계산 (당일 종가 포함 가능)
- vix_z21 계산 시 **당일 VIX 포함한** 과거 21일 사용 (rolling, 당일 포함)
- iv_rank: 52주(252거래일) 과거 IV 중 당일 IV의 위치 → 당일 포함 가능

### 횡단면 순위 계산 타이밍

- 반드시 **당일 유니버스 전 종목 기준**으로 순위 계산
- 특정 종목의 데이터가 없으면 그 종목은 당일 스캔에서 제외 (신호 없음 처리)
- 유니버스 절반 이상 데이터 없으면 스캔 전체 스킵 + 알림

### 절대값 참고 임계값 (횡단면 순위 계산이 불가한 경우 fallback)

| 피처 | 임계값 | 전략 |
|------|--------|------|
| rvol20 ≥ 0.386 | Q87 참고값 | A |
| avg_iv_w6 ≥ 0.380 | Q75 참고값 | A |
| iv_rank ≤ 7.7% | Q10 참고값 | A |
| avg_iv_long ≥ 0.464 | Q88 참고값 | A |
| avg_iv_long ≥ 0.473 | Q89 참고값 | B |
| ma20_ratio ≤ -0.039 | Q12 참고값 | B |
| avg_iv_xlong ≥ 0.320 | Q77 참고값 | C |
| theta_iv_ratio ≥ -0.031 | Q92 참고값 | C |
| rvol20 ≥ 0.333 | Q80 참고값 | D |
| total_call_vol_z21 ≤ -0.773 | Q16 참고값 | D |

> ⚠️ 절대값 임계값은 2015~2025, 103종목 유니버스 기준. 유니버스 확장 시 달라질 수 있으니 가능하면 항상 횡단면 순위 계산을 우선 사용.

---

## 9. 파일 구조 (권장)

```
iv_scanner/
├── iv_scanner.py        # 메인 스캐너 (이 스펙을 구현)
├── iv_scanner.yml       # GitHub Actions (dailyscan_yml.py 참고)
├── universe.txt         # 스캔 대상 종목 심볼 목록
├── positions.json       # 현재 보유 포지션 (진입일, 전략, 심볼)
└── README.md
```

### positions.json 예시

```json
[
  {
    "symbol": "AAPL",
    "strategy": "A",
    "entry_date": "2026-03-01",
    "exit_date": "2026-04-14"
  },
  {
    "symbol": "NVDA",
    "strategy": "B",
    "entry_date": "2026-03-15",
    "exit_date": "2026-04-28"
  }
]
```

스캐너는 매 실행 시 positions.json을 읽어 경고선 체크를 수행한다.
신규 신호 발생 시 자동으로 positions.json에 추가하거나, 수동으로 추가해도 된다.

---

## 10. 검증된 성과 요약

| 전략 | TRAIN WR | VAL WR | HOLDOUT WR | 연간 신호 |
|------|---------|--------|-----------|---------|
| A (VIX<15) | 55.7% | 79.5% | 100%* | ~23건 |
| B (VIX15~20) | 37.8%† | 88.2% | 87.5% | ~20건 |
| C (VIX20~25) | 53.0% | 96.4% | 88.9% | ~13건 |
| D (VIX≥25) ⚠️ | 52.2% | 85.7% | 95.3% | 이벤트 의존 |

- WIN = 30거래일 후 수익률 ≥ +5%
- *A HOLDOUT: n=4 (표본 부족, 참고만)
- †B TRAIN: 2022 약세장 포함 (구조적으로 낮음, 현재 시장은 낙관~중립 기준 적용)
- ⚠️D: Bonferroni 통계 미통과, 위기 이벤트 보조용

**Bonferroni 누적 테스트**: 38,096회 / 임계값 p < 1.312e-06
A, B, C는 모두 Bonferroni 통과. D는 미통과.

---

*문서 작성일: 2026-04-06 | 데이터 기간: 2015~2025-10 | 유니버스: 103종목*
