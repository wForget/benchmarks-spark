#!/usr/bin/env bash
set -euo pipefail

engine=${1:?Expected vanilla, celeborn or uniffle}
work_dir=$(mktemp -d "${RUNNER_TEMP:?}/shuffle.XXXXXX")
logs="$PWD/benchmark-results/logs"
heap_dumps="$RUNNER_TEMP/shuffle-heap-dumps"
recordings="$RUNNER_TEMP/shuffle-jfr"
mkdir -p "$logs" "$heap_dumps" "$recordings"
pids=()

# Match the memory tier and local disk fallback on both shuffle servers.
server_memory=1g
storage_ratio=0.5
celeborn_storage=MEMORY,HDD
uniffle_storage=MEMORY_LOCALFILE

cleanup() {
  # Let the worker deregister before stopping its master.
  local i
  for ((i = ${#pids[@]} - 1; i >= 0; i--)); do
    kill "${pids[i]}" 2>/dev/null || true
    wait "${pids[i]}" || true
  done
  rm -rf "$work_dir"
}
trap cleanup EXIT

install_release() {
  local release=$1 checksum=$2
  local archive="$RUNNER_TEMP/shuffle-archives/${release##*/}"
  mkdir -p "$RUNNER_TEMP/shuffle-archives"
  if [[ ! -f "$archive" ]]; then
    curl -fsSL --retry 3 "https://archive.apache.org/dist/$release" -o "$archive"
  fi
  echo "$checksum  $archive" | sha512sum -c -
  tar -xzf "$archive" --strip-components=1 -C "$work_dir"
}

jvm_options() {
  local name=$1 cpu_event=cpu
  printf '%s' "-XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=\"$heap_dumps/$name.hprof\""
  if [[ -n "${ASYNC_PROFILER_LIB:-}" ]]; then
    # On macOS the default CPU sampler already uses the wall-clock engine.
    if [[ "$OSTYPE" == darwin* ]]; then cpu_event=itimer; fi
    printf ' "-agentpath:%s=start,event=%s,interval=10ms,wall=50ms,file=%s/%s.jfr"' \
      "$ASYNC_PROFILER_LIB" "$cpu_event" "$recordings" "$name"
  fi
}

start_service() {
  local name=$1
  shift
  JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:+$JAVA_TOOL_OPTIONS }$(jvm_options "$name")" \
    "$@" >"$logs/$name.log" 2>&1 &
  pids+=("$!")
}

wait_for_registration() {
  local url=$1 filter=$2 i pid
  for ((i = 0; i < 60; i++)); do
    for pid in "${pids[@]}"; do
      kill -0 "$pid" 2>/dev/null || break 2
    done
    if curl -fs --max-time 2 "$url" | jq -e "$filter" >/dev/null; then
      return
    fi
    sleep 1
  done
  echo "No registered $engine worker at $url" >&2
  tail -n 40 "$logs/$engine"-*.log >&2
  exit 1
}

start_celeborn() {
  install_release celeborn/celeborn-0.6.3/apache-celeborn-0.6.3-bin.tgz \
    ba86c9799348a260bdd5c12a3dad3f5ca32236e609ee659aab8116b6445583605a755adac8271861b65b928fee630cd87151293e4b319df1561d7cb2e4f4e229
  export CELEBORN_NO_DAEMONIZE=1 CELEBORN_LOCAL_IP=127.0.0.1
  export CELEBORN_WORKER_MEMORY=$server_memory CELEBORN_WORKER_OFFHEAP_MEMORY=$server_memory
  cat >"$work_dir/conf/celeborn-defaults.conf" <<EOF
celeborn.master.host 127.0.0.1
celeborn.master.http.host 127.0.0.1
celeborn.worker.http.host 127.0.0.1
celeborn.storage.availableTypes $celeborn_storage
celeborn.worker.directMemoryRatioForMemoryFileStorage $storage_ratio
celeborn.worker.storage.dirs $work_dir/shuffle
celeborn.worker.storage.disk.reserve.size 1g
EOF
  start_service celeborn-master "$work_dir/sbin/start-master.sh"
  start_service celeborn-worker "$work_dir/sbin/start-worker.sh" celeborn://127.0.0.1:9097
  wait_for_registration http://127.0.0.1:9098/api/v1/workers 'any(.workers[]; .workerState == "Normal")'
}

start_uniffle() {
  install_release uniffle/0.10.0/apache-uniffle-0.10.0-bin.tar.gz \
    66efc728a0a2bddc53d4ebdf6c5af181baf974b180bb3d85129ff3b73a45508973f30ecaf0a86cd86ce2cc341c9bf48ae37b18c73d0aaefd58d2cf4263824dcf
  export RSS_IP=127.0.0.1
  cat >"$work_dir/conf/coordinator.conf" <<EOF
rss.rpc.server.port 19999
rss.rpc.executor.size 16
rss.jetty.http.port 19998
EOF
  cat >"$work_dir/conf/server.conf" <<EOF
rss.rpc.server.port 19997
rss.rpc.executor.size 16
rss.jetty.http.port 19996
rss.coordinator.quorum 127.0.0.1:19999
rss.storage.type $uniffle_storage
rss.server.buffer.capacity.ratio $storage_ratio
rss.storage.basePath $work_dir/shuffle
rss.server.heartbeat.delay 1000
EOF
  # The binary release expects Hadoop on the classpath. Use Spark's Hadoop client.
  mkdir "$work_dir/hadoop"
  ln -s "$SPARK_HOME"/jars/{hadoop-client-*,commons-logging-*,commons-io-*,commons-collections-*}.jar "$work_dir/hadoop/"
  start_service uniffle-coordinator java -Xmx1g --add-opens=java.base/java.lang=ALL-UNNAMED \
    -Dorg.apache.logging.log4j.level=INFO -cp "$work_dir/jars/coordinator/*:$work_dir/hadoop/*" \
    org.apache.uniffle.coordinator.CoordinatorServer --conf "$work_dir/conf/coordinator.conf"
  start_service uniffle-server java "-Xmx$server_memory" "-XX:MaxDirectMemorySize=$server_memory" \
    -Dorg.apache.logging.log4j.level=INFO -cp "$work_dir/jars/server/*:$work_dir/hadoop/*" \
    org.apache.uniffle.server.ShuffleServer --conf "$work_dir/conf/server.conf"
  wait_for_registration 'http://127.0.0.1:19998/api/server/nodes?status=ACTIVE' '.data | length > 0'
}

args=(--conf spark.serializer=org.apache.spark.serializer.KryoSerializer)
case "$engine" in
  vanilla) ;;
  celeborn)
    start_celeborn
    args+=(
      --driver-class-path "$work_dir"/spark/celeborn-client-spark-3-shaded_2.12-*.jar
      --conf spark.shuffle.manager=org.apache.spark.shuffle.celeborn.SparkShuffleManager
      --conf spark.sql.adaptive.localShuffleReader.enabled=false
      --conf spark.celeborn.master.endpoints=127.0.0.1:9097
      --conf "spark.celeborn.storage.availableTypes=$celeborn_storage"
      --conf spark.celeborn.client.push.replicate.enabled=false
      --conf spark.celeborn.client.spark.shuffle.fallback.policy=NEVER
    )
    ;;
  uniffle)
    start_uniffle
    args+=(
      --driver-class-path "$work_dir"/jars/client/spark3/rss-client-spark3-shaded-*.jar
      --conf spark.shuffle.manager=org.apache.spark.shuffle.RssShuffleManager
      --conf spark.rss.coordinator.quorum=127.0.0.1:19999
      --conf spark.rss.dynamicClientConf.enabled=false
      --conf "spark.rss.storage.type=$uniffle_storage"
    )
    ;;
  *) echo "Unknown shuffle engine: $engine" >&2; exit 1 ;;
esac

event_logs="$RUNNER_TEMP/shuffle-event-logs/$engine"
mkdir -p "$event_logs"
"$SPARK_HOME/bin/spark-submit" \
  --master 'local[4]' --driver-memory 8g \
  --driver-java-options "$(jvm_options "$engine-driver")" \
  --conf spark.log.level=WARN \
  --conf spark.eventLog.enabled=true \
  --conf "spark.eventLog.dir=file://$event_logs" \
  --conf spark.eventLog.compress=true \
  --conf spark.eventLog.compression.codec=zstd \
  --conf "spark.sql.warehouse.dir=$PWD/data/warehouse" \
  --conf "spark.hadoop.javax.jdo.option.ConnectionURL=jdbc:derby:;databaseName=$PWD/data/metastore;create=true" \
  "${args[@]}" \
  --class cn.wangz.spark.benchmarks.Main benchmarks-spark-native-*.jar \
  benchmark --type="$BENCHMARK" --scale="$SCALE" --output="benchmark-results/$engine"
test -s "benchmark-results/$engine/${BENCHMARK}_${SCALE}.json"
