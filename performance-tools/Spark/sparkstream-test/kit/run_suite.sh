#!/bin/bash
# ============================================================
#  一键跑全部"流模式支持"的查询，逐个采集 perf
#  用法: bash run_suite.sh [numEvents] [rate] [rateLimited] [streamTimeoutSec]
#  默认: bash run_suite.sh 5000000 100000 false 60
#  查询集: 0 1 2 3 8 16（快速集，q3/q8 已修复）
#          q5 热键聚合很慢(~5k/s)，建议单独跑: bash run_stream.sh 5 1000000 100000 false 60
#          q13 需 master 版 runner
# ============================================================
HERE=$(cd "$(dirname "$0")" && pwd)
NUM_EVENTS=${1:-5000000}
RATE=${2:-100000}
RATE_LIMITED=${3:-false}
STREAM_TIMEOUT=${4:-60}
QUERIES=${QUERIES:-"0 1 2 3 8 16"}

mkdir -p "$HERE/results"
STAMP=$(date +%Y%m%d-%H%M%S)
REPORT="$HERE/results/suite-report-$STAMP.txt"
echo "Nexmark 流模式套件  numEvents=$NUM_EVENTS rate=$RATE rateLimited=$RATE_LIMITED" | tee "$REPORT"
for q in $QUERIES; do
  echo "==================== q$q  $(date) ====================" | tee -a "$REPORT"
  bash "$HERE/run_stream.sh" "$q" "$NUM_EVENTS" "$RATE" "$RATE_LIMITED" "$STREAM_TIMEOUT" 2>&1 | tee -a "$REPORT"
done
echo "==================== 汇总 ====================" | tee -a "$REPORT"
echo "perf 文件:" | tee -a "$REPORT"
ls -1 "$HERE"/results/perf-stream-*.txt | tee -a "$REPORT"
echo "[INFO] 套件报告: $REPORT"