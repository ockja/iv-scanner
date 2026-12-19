"""
apply_funnel_patch.py — pa_scan_gex_cloud.py에 '조건별 깔때기 진단'을 추가하는 패치

사용법 (저장소 루트에서):
    python apply_funnel_patch.py                      # 기본 경로 iv_scanner/pa_scan_gex_cloud.py
    python apply_funnel_patch.py 다른/경로/파일.py

동작:
  - 원본을 <파일>.bak 으로 백업
  - 각 수정 지점이 파일에서 정확히 1번만 매칭되는지 검사 (아니면 아무것도 쓰지 않고 중단)
  - 스캔 로직(필터 조건/임계값)은 건드리지 않고, 카운터와 출력만 추가
"""
import sys
from pathlib import Path

target = Path(sys.argv[1] if len(sys.argv) > 1 else "iv_scanner/pa_scan_gex_cloud.py")
src = target.read_text(encoding="utf-8")

EDITS = []

# 1) import
EDITS.append((
r'''import os, sys, time
''',
r'''import os, sys, time
from collections import Counter
'''))

# 2) 카운터 초기화 + 1단계 (OI 합계/실적 제외)
EDITS.append((
r'''    gex_rejected = []

    for sym, dc in calls_today.groupby("symbol"):
        total_c = float(dc["open_interest"].sum())
        if total_c < MIN_TOTAL_C or sym in EARNS:
            continue
''',
r'''    gex_rejected = []
    funnel = Counter()

    for sym, dc in calls_today.groupby("symbol"):
        funnel["0 전체종목"] += 1
        total_c = float(dc["open_interest"].sum())
        if total_c < MIN_TOTAL_C or sym in EARNS:
            continue
        funnel["1 콜OI합500이상·실적제외"] += 1
'''))

# 3) 가격 확보 / 행사가 수
EDITS.append((
r'''        if np.isnan(price) or price < MIN_PRICE:
            continue

        str_oi = dc.groupby("strike")["open_interest"].sum()
        if int((str_oi > 0).sum()) < MIN_N_STR:
            continue
''',
r'''        if np.isnan(price) or price < MIN_PRICE:
            continue
        funnel["2 가격확보·5달러이상"] += 1

        str_oi = dc.groupby("strike")["open_interest"].sum()
        if int((str_oi > 0).sum()) < MIN_N_STR:
            continue
        funnel["3 행사가3개이상"] += 1
'''))

# 4) vol_oi
EDITS.append((
r'''        if vol_oi_top1 >= VOL_OI_MAX:
            continue
''',
r'''        if vol_oi_top1 >= VOL_OI_MAX:
            continue
        funnel["4 vol_oi_top1 1미만"] += 1
'''))

# 5) iv30d 유효
EDITS.append((
r'''        if np.isnan(iv30d) or iv30d > 300:
            continue
''',
r'''        if np.isnan(iv30d) or iv30d > 300:
            continue
        funnel["5 iv30d유효"] += 1
'''))

# 6) PA base 조건: 단독/누적 통과 수 + NaN 수
EDITS.append((
r'''        if not pa_base:
            continue
''',
r'''        c_iv  = bool(iv30d >= IV30D_MIN)
        c_oi  = (not np.isnan(oi_chg)) and bool(oi_chg >= OI_CHG_MIN)
        c_ret = (not np.isnan(ret1d)) and bool(ret1d <= RET1D_MAX)
        c_otm = bool(wgt_otm <= WGT_OTM_BASE)
        funnel["i1 iv30d59이상(단독)"]    += int(c_iv)
        funnel["i2 oi_chg2%이상(단독)"]   += int(c_oi)
        funnel["i3 ret1d-2%이하(단독)"]   += int(c_ret)
        funnel["i4 wgt_otm5%이하(단독)"]  += int(c_otm)
        funnel["n1 oi_chg NaN"]           += int(np.isnan(oi_chg))
        funnel["n2 ret1d NaN"]            += int(np.isnan(ret1d))
        funnel["6a iv30d59이상"]          += int(c_iv)
        funnel["6b +oi_chg2%이상"]        += int(c_iv and c_oi)
        funnel["6c +ret1d-2%이하"]        += int(c_iv and c_oi and c_ret)
        funnel["6d +wgt_otm5%이하"]       += int(c_iv and c_oi and c_ret and c_otm)
        if not pa_base:
            continue
        funnel["7 PA base통과"] += 1
'''))

# 7) 클래스 분류 카운트
EDITS.append((
r'''        # GEX 계산
''',
r'''        funnel["8 " + cls] += 1

        # GEX 계산
'''))

# 8) 로그 출력 + funnel_lines 준비
EDITS.append((
r'''    print(f"    PA 통과: {len(pa_signals)}종목")
''',
r'''    funnel_lines = [f"  {k}: {v}" for k, v in sorted(funnel.items())]
    print("\n    ── 조건별 깔때기 (진단) ──")
    for _ln in funnel_lines:
        print("   " + _ln)
    print(f"    PA 통과: {len(pa_signals)}종목")
'''))

# 9) '없음' 텔레그램 메시지에 숫자 포함
EDITS.append((
r'''        msg = f"📊 PA+GEX 스캔 {SCAN_DATE}\n\n조건 충족 종목 없음"
''',
r'''        msg = (f"📊 PA+GEX 스캔 {SCAN_DATE}\n\n조건 충족 종목 없음\n"
               f"PA통과:{len(pa_signals)}  GEX탈락:{len(gex_rejected)}\n"
               + "\n".join(funnel_lines))
'''))

# ── 검증: 모두 정확히 1번 매칭되어야 함
for i, (old, _) in enumerate(EDITS, 1):
    n = src.count(old)
    if n != 1:
        print(f"❌ 수정 {i}번 지점이 {n}번 매칭됨 (1번이어야 함). 아무것도 쓰지 않고 중단합니다.")
        sys.exit(1)

# ── 적용
backup = target.with_suffix(target.suffix + ".bak")
backup.write_text(src, encoding="utf-8")
for old, new in EDITS:
    src = src.replace(old, new, 1)
target.write_text(src, encoding="utf-8")

try:
    compile(src, str(target), "exec")
except SyntaxError as e:
    target.write_text(backup.read_text(encoding="utf-8"), encoding="utf-8")
    print(f"❌ 패치 후 문법 오류({e}). 원본으로 복구했습니다.")
    sys.exit(1)

print(f"✅ {len(EDITS)}개 지점 패치 완료 → {target}  (백업: {backup})")
