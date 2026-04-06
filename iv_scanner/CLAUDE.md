# Claude Code 전용 가이드 — IV Scanner 구현

## 네가 할 일

`iv_scanner.py` 와 `iv_scanner.yml` 파일을 새로 만드는 것이 전부다.

---

## 읽어야 할 파일 (이 폴더 안에만 있음)

| 파일 | 용도 |
|------|------|
| `SCANNER_SPEC.md` | **메인 스펙. 여기서 시작해라.** 전략 로직, 필터 조건, Telegram 포맷, 경고선 전부 포함 |
| `githun_reference.py` | S3 접근 코드, Massive API 키 처리, Telegram 발송, 거래일 유틸 — 그대로 복사해서 재활용 |
| `yml_reference.py` | GitHub Actions YML 구조 — cron/secrets/retry 구조 참고 |

---

## 절대 읽지 말아야 할 것

- **상위 폴더(`../`)로 올라가지 마라.** parquet, pkl, csv 분석 파일들이 수백 개 있고 스캐너 구현과 무관하다.
- `data/` 폴더 — 원시 데이터, 불필요
- `*.parquet`, `*.pkl`, `*.csv` — 분석 결과물, 불필요

---

## 만들어야 할 파일

```
iv_scanner/
├── iv_scanner.py     ← 메인 스캐너 (새로 작성)
├── iv_scanner.yml    ← GitHub Actions (새로 작성)
└── universe.txt      ← 스캔 대상 종목 심볼 (새로 작성, 일단 빈 파일)
```

`positions.json`은 사용자가 직접 관리하므로 만들지 않아도 된다.

---

## 구현 순서

1. `SCANNER_SPEC.md` 읽기
2. `githun_reference.py`에서 재활용할 코드 파악 (S3, Telegram, 거래일 유틸)
3. Massive API 엔드포인트 조회: https://docs.massive.com (IV, 주가, Greeks 데이터)
4. `iv_scanner.py` 작성
5. `iv_scanner.yml` 작성 (`yml_reference.py` 구조 참고, cron은 `'10 21 * * 2-6'`으로 변경)
6. `universe.txt` 빈 파일 생성

---

## 환경변수 (GitHub Secrets, 기존과 동일)

```
S3_ACCESS_KEY
S3_SECRET_KEY
MASSIVE_API_KEY
TELEGRAM_TOKEN
TELEGRAM_CHAT_ID
SCAN_DATE       (선택, 수동 실행 시)
```
