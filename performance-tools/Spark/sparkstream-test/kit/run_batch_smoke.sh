#!/bin/bash
# ============================================================
#  Nexmark 批模式冒烟（验证环境/通路，非流式性能测试）
#  用法: bash run_batch_smoke.sh [numEvents]
#  默认: numEvents=100000，查询集 0 1 2 3 8
#  说明: 只跑受支持的查询子集（透传/map/filter/状态join/窗口join），
#        避开 SMOKE 全套件里本 build 不支持的 q13(portability)/侧输入join 等。
#        流式性能测试请用 run_stream.sh。
# ============================================================
HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/env.sh"
source "$CLIENT_DIR/bigdata_env" >/dev/null 2>&1
source "$CLIENT_DIR/Spark/component_env" >/dev/null 2>&1

NUM_EVENTS=${1:-100000}
case "$NUM_EVENTS" in ''|*[!0-9]*) NUM_EVENTS=100000 ;; esac
QUERIES=${QUERIES:-"0 1 2 3 8"}

JAR="$HERE/nexmark-benchmark.jar"
[ -f "$JAR" ] || { echo "[ERROR] 找不到 jar: $JAR"; exit 1; }
if [ -n "$KRB_USER" ]; then
  klist -s 2>/dev/null || echo "$KRB_PASSWORD" | kinit "$KRB_USER@$KRB_REALM" || { echo "[ERROR] kinit 失败"; exit 1; }
fi
mkdir -p "$HERE/results"
TS=$(date +%Y%m%d-%H%M%S)
REPORT="$HERE/results/batch-smoke-$TS.txt"
echo "[INFO] 批模式冒烟 numEvents=$NUM_EVENTS 查询集=$QUERIES" | tee "$REPORT"

PASS=0; FAIL=0
for q in $QUERIES; do
  LOG="$HERE/results/batch-q${q}-$TS.log"
  PERF="$HERE/results/perf-batch-q${q}-$TS.txt"
  SUMMARY="$HERE/results/summary-batch-q${q}-$TS.txt"
  echo "==================== q$q  $(date) ====================" | tee -a "$REPORT"
  spark-submit \
    --master yarn --deploy-mode client \
    --name "nexmark-batch-q${q}" \
    --driver-memory "$DRIVER_MEM" \
    --num-executors "$NUM_EXECUTORS" --executor-cores "$EXECUTOR_CORES" --executor-memory "$EXECUTOR_MEM" \
    --conf spark.sql.shuffle.partitions="$SHUFFLE_PARTITIONS" \
    --conf spark.sql.exchange.reuse=false \
    --class org.apache.beam.sdk.nexmark.Main \
    "$JAR" \
    --runner=SparkStructuredStreamingRunner \
    --sparkMaster=yarn \
    --streaming=false \
    --query="$q" \
    --numEvents="$NUM_EVENTS" \
    --fanout=1 \
    --sinkType=COUNT_ONLY \
    --manageResources=false \
    --monitorJobs=true \
    --perfFilename="$PERF" \
    --summaryFilename="$SUMMARY" \
    > "$LOG" 2>&1
  RC=$?
  if [ "$RC" -eq 0 ] && [ -f "$PERF" ] && grep -aq 'eventsPerSec' "$PERF"; then
    echo "[PASS] q$q  $(grep -aoE '"eventsPerSec":[0-9.]+' "$PERF" | head -1)" | tee -a "$REPORT"
    PASS=$((PASS+1))
  else
    echo "[FAIL] q$q exit=$RC  日志: $LOG" | tee -a "$REPORT"
    FAIL=$((FAIL+1))
  fi
done
echo "==================== 汇总 ====================" | tee -a "$REPORT"
echo "PASS=$PASS FAIL=$FAIL  报告: $REPORT" | tee -a "$REPORT"
[ "$FAIL" -eq 0 ]