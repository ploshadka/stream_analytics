#!/usr/bin/env bash
set -euo pipefail

# Скрипт для замера end-to-end throughput пайплайна (single-stream):
# - transport пишет события в Kafka topic `orderlog`
# - consumer читает и коммитит offsets (consumer-group `consumer`)
#
# Скрипт выводит таблицу по секундам:
#   ts end cur lag prod_s cons_s
# где:
# - end    = сумма LOG-END-OFFSET по всем партициям `orderlog` (сколько сообщений записано в Kafka)
# - cur    = сумма CURRENT-OFFSET группы `consumer` по `orderlog` (сколько закоммичено)
# - lag    = сумма lag по всем партициям (end - cur)
# - prod_s = прирост end за 1 секунду (скорость записи в Kafka, msg/s)
# - cons_s = прирост cur за 1 секунду (скорость commit offsets, msg/s)
#
# ВАЖНО: down -v удаляет volume Kafka => сбрасывает топики/offsets/прогресс.

cd "$(dirname "$0")"

# 1) Стартуем "с чистого листа"
docker compose down -v
docker compose up -d --build

# Даём Kafka/API/transport/consumer подняться и начать догон данных
sleep 12

# Функция: получить "сколько сообщений сейчас есть в топике orderlog"
# (сумма log-end-offset по всем партициям).
get_end() {
  docker compose exec -T kafka kafka-run-class org.apache.kafka.tools.GetOffsetShell \
    --bootstrap-server kafka:29092 --topic orderlog --time -1 \
  | awk -F: '{s+=$3} END{print s+0}'
}

# Функция: получить (CURRENT-OFFSET, LAG) для consumer-group consumer по топику orderlog.
# Если группы ещё нет, возвращаем "0 0".
get_cur_lag() {
  if docker compose exec -T kafka kafka-consumer-groups --bootstrap-server kafka:29092 --list \
    | tr -d '\r' | grep -qx consumer; then
    docker compose exec -T kafka kafka-consumer-groups --bootstrap-server kafka:29092 --describe --group consumer 2>/dev/null \
    | awk 'NR>1 && $2=="orderlog" {cur+=($4=="-"?0:$4); lag+=($6=="-"?0:$6)} END{printf "%d %d\n", cur+0, lag+0}'
  else
    echo "0 0"
  fi
}

# 2) Берём "нулевую точку" для расчёта delta/сек
prev_end=$(get_end)
read prev_cur _prev_lag < <(get_cur_lag)

echo "ts end cur lag prod_s cons_s"

prod_sum=0
cons_sum=0
prod_max=0
cons_max=0
n=0

# 3) Окно замера (секунд). Можно переопределить: SAMPLES=10 ./speed_msg_s.sh
samples="${SAMPLES:-10}"

for _i in $(seq 1 "$samples"); do
  sleep 1
  ts=$(date +%s)

  end=$(get_end)
  read cur lag < <(get_cur_lag)

  prod_s=$((end - prev_end))
  cons_s=$((cur - prev_cur))

  echo "$ts $end $cur $lag $prod_s $cons_s"

  prod_sum=$((prod_sum + prod_s))
  cons_sum=$((cons_sum + cons_s))
  [ "$prod_s" -gt "$prod_max" ] && prod_max=$prod_s
  [ "$cons_s" -gt "$cons_max" ] && cons_max=$cons_s
  n=$((n + 1))

  prev_end=$end
  prev_cur=$cur
done

echo "---"
awk -v ps="$prod_sum" -v cs="$cons_sum" -v n="$n" -v pmax="$prod_max" -v cmax="$cons_max" \
  'BEGIN{printf("avg_produce_msg_s=%.1f max_produce_msg_s=%d avg_consume_commit_msg_s=%.1f max_consume_commit_msg_s=%d samples=%d\n", ps/n, pmax, cs/n, cmax, n)}'
