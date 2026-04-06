name: PCR Scanner v6

on:
  schedule:
    # 매일 UTC 15:05 실행 = 한국시간 00:05 (화~토)
    # → S3 파일은 미국장 마감(한국 오전 5시) + 19시간 = 한국 자정 0:00 준비 완료
    # → 파일 미준비 시 10분 간격으로 최대 6회 재시도 (최대 한국시간 01:05까지)
    # → 시그널 수신 후 진행 중인 미국장에서 바로 매수 가능 (장 마감까지 ~4시간)
    - cron: '5 12 * * 2-6'
  workflow_dispatch:
    inputs:
      scan_date:
        description: '스캔 날짜 (YYYY-MM-DD). 비워두면 자동으로 전 거래일 사용'
        required: false
        default: ''

jobs:
  scan:
    runs-on: ubuntu-latest
    timeout-minutes: 90

    steps:
      - name: Checkout
        uses: actions/checkout@v4

      - name: Set up Python
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'

      - name: Install dependencies
        run: pip install requests scipy

      - name: Run PCR Scanner (with S3 retry)
        env:
          S3_ACCESS_KEY:    ${{ secrets.S3_ACCESS_KEY }}
          S3_SECRET_KEY:    ${{ secrets.S3_SECRET_KEY }}
          MASSIVE_API_KEY:  ${{ secrets.MASSIVE_API_KEY }}
          TELEGRAM_TOKEN:   ${{ secrets.TELEGRAM_TOKEN }}
          TELEGRAM_CHAT_ID: ${{ secrets.TELEGRAM_CHAT_ID }}
          SCAN_DATE:        ${{ github.event.inputs.scan_date }}
        run: |
          MAX_RETRIES=6
          INTERVAL=600
          for i in $(seq 1 $MAX_RETRIES); do
            echo "=== 시도 $i / $MAX_RETRIES ==="
            python scanner.py
            EXIT_CODE=$?
            if [ $EXIT_CODE -eq 0 ]; then
              echo "✅ 스캔 성공"
              exit 0
            fi
            if [ $i -lt $MAX_RETRIES ]; then
              echo "⏳ S3 미준비 또는 오류. ${INTERVAL}초 후 재시도..."
              sleep $INTERVAL
            fi
          done
          echo "❌ 최대 재시도 횟수 초과"
          exit 1
