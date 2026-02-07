# Stream Analytics

Набор сервисов:

- **`api`**: отдаёт данные ордерлога и online‑поток по HTTP (NDJSON).
- **`kafka-transport`**: читает `api` и пишет события в Kafka + ведёт progress.
- **`consumer`**: читает Kafka, поддерживает in-memory orderbook, считает best bid/ask и mid‑price и "пишет на экран".

Инфраструктура:

- **`kafka`**: брокер Kafka.
- **`kafka-init`**: создаёт топики.

## Запуск

### Чистый старт (сброс Kafka volume)

Внимание: `down -v` удалит volumes (топики/offsets/progress).

```bash
docker compose down -v
docker compose up -d --build
```

### Обычный старт

```bash
docker compose up -d --build
```

### Dev‑режим (API с auto‑reload)

```bash
docker compose -f docker-compose.yml -f docker-compose.dev.yml up -d --build
```

## API

1) **Проверка состояния**

```bash
curl -s "http://localhost:8000/health"
```

`/health` возвращает:

- `status`: `"ok"`
- `active_streams`: сколько сейчас активных подключений к `/online`
- `last_event_sent_at`: время последнего отправленного события


2) **Consumer считает метрики и печатает "экран"**

```bash
docker compose logs -f consumer
```

3) **Transport читает API и пишет в Kafka**

```bash
docker compose logs -f kafka-transport
```

## Логи (фильтры)

Основной "экран" - это логи `consumer` (шаг 2 выше). Ниже — быстрые фильтры.

### Только `consumer.tz`

`docker compose logs` добавляет префикс (`service | ...`), поэтому используем `--no-log-prefix`.

```bash
docker compose logs -f --no-log-prefix consumer \
  | jq -Rc 'fromjson? | select(.name=="consumer.tz")'
```

### Все ERROR‑логи

```bash
docker compose logs --no-log-prefix \
  | jq -Rc 'fromjson? | select(.level=="ERROR")'
```

## HTTP API

Подсказка по `curl`:

- `-s` — "тихий режим" (без прогресс‑бара и лишнего вывода).
- `-N` — печатать стрим без буферизации (важно для NDJSON/streaming).

### `GET /health`

```bash
curl -s "http://localhost:8000/health"
```

### `GET /symbols`

Список доступных символов (для multi‑stream). `kafka-transport` использует это при старте, чтобы не быть привязанным к одному тикеру.

```bash
curl -s "http://localhost:8000/symbols"
```

### `GET /orderlog`

Параметры:

- **`symbol`**: обязателен (например, `GAZP`). Если не указан — вернётся ошибка.
- **`from`**: позиция, с которой читать. Если не указан — читаем с начала файла.
- **`to`**: позиция "до" (опционально). Если `to` не указан — читаем до конца файла.
- **`format`**: `ndjson` (по умолчанию) или `json`.

Примеры:

```bash
curl -sN "http://localhost:8000/orderlog?symbol=GAZP&from=100000&to=200000"
```

### `GET /online`

Параметры:

- **`symbol`**: обязателен (например, `GAZP`).
- **`from`**: позиция, с которой начать online‑поток.
- **`keepalive`**:
    - `1` (по умолчанию) — соединение не закрывается, даже если новых данных нет
    - `0` — соединение закроется после конца данных

Примеры:

```bash
curl -sN "http://localhost:8000/online?symbol=GAZP&from=20000&keepalive=0" | head -n 10000
```

## Kafka

### Список топиков

```bash
docker compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --list
```

Топики приложения:

- `orderlog`
- `orderlog_progress`
- `orderlog_state`
- `orderlog_dlq`

Служебные топики Kafka (всегда присутствуют):

- `__consumer_offsets`
- `__transaction_state`

### Посмотреть несколько сообщений из `orderlog`

```bash
docker compose exec -T kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic orderlog \
  --from-beginning \
  --max-messages 3 \
  --timeout-ms 5000 \
  --property print.key=true
```

### Посмотреть DLQ (`orderlog_dlq`)

Если в `orderlog_dlq` нет сообщений, `kafka-console-consumer` завершится по `--timeout-ms` и может вывести `TimeoutException` — это ожидаемо и означает, что DLQ пустой.

```bash
docker compose exec -T kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic orderlog_dlq \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 1000 \
  --property print.key=true
```

### Посмотреть `orderlog_state` (снапшоты)

```bash
docker compose exec -T kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic orderlog_state \
  --from-beginning \
  --property print.key=true \
  --property key.separator=" | " \
  --max-messages 2
```

### Consumer group и лаг

```bash
docker compose exec -T kafka kafka-consumer-groups \
  --bootstrap-server kafka:29092 \
  --group consumer \
  --describe
```

Список групп:

```bash
docker compose exec -T kafka kafka-consumer-groups --bootstrap-server kafka:29092 --list
```

## Тесты

Тесты запускаются **по сервисам отдельно** (у каждого свои зависимости).

### Unit‑тесты (быстро, без зависимостей)

```bash
docker compose run --rm --no-deps api pytest -q
docker compose run --rm --no-deps kafka-transport pytest -q
docker compose run --rm --no-deps consumer pytest -q
```

### Интеграционные тесты consumer

Интеграционные тесты помечены `@pytest.mark.integration` и выполняются, только если задан `RUN_INTEGRATION=1`.

```bash
docker compose up -d --build api
docker compose run --rm --no-deps -e RUN_INTEGRATION=1 consumer pytest -q -m integration
```

Чтобы прогнать **все** тесты consumer (unit + integration) одним запуском:

```bash
docker compose up -d api
docker compose run --rm --no-deps -e RUN_INTEGRATION=1 consumer pytest -q
```

## Замер скорости сквозной пропускной способности пайплайна

По умолчанию выполняется **10 замеров** с шагом `sleep 1` (плюс время на команды и стартовый прогрев),
поэтому общее время выполнения обычно **больше 10 секунд**.

Скорости (между соседними замерами):

- `prod_s` — прирост `end` за шаг ⇒ скорость записи сообщений в Kafka (примерно msg/s).
- `cons_s` — прирост `cur` за шаг ⇒ скорость обработки и коммита offsets consumer‑группой (примерно msg/s).

В таблице:

- `end` — сколько сообщений **сейчас лежит** в Kafka в топике `orderlog` (сколько всего “успели записать”).
- `cur` — до какого места группа `consumer` **уже дошла** в `orderlog` (сколько “успели обработать и закоммитить”).
- `lag` — сколько сообщений ещё осталось догнать consumer: `end - cur`.

```bash
chmod +x speed_msg_s.sh
./speed_msg_s.sh
```

Скрипт делает `docker compose down -v` (сброс Kafka volume).

## Локальная установка (без Docker)

Проект в первую очередь рассчитан на запуск через Docker (у каждого сервиса свои зависимости). Если нужно запускать линтеры/тесты локально:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -U pip

python -m pip install -r requirements-dev.txt
python -m pip install -r api/requirements.txt -r consumer/requirements.txt -r kafka_transport/requirements.txt

export PYTHONPATH="$PWD"
```

После этого можно запускать unit‑тесты локально:

```bash
pytest -q api/tests
pytest -q kafka_transport/tests
pytest -q consumer/tests
```

## Стиль (линтер/форматтер/typing)

Команды запускаются локально (см. раздел “Локальная установка (без Docker)”).

```bash
ruff check .
ruff format .
mypy .
```


## Multi-stream и multi-schema

- **Multi-stream**: `api` отдаёт список доступных потоков через `GET /symbols` (по файлам `ORDERLOG_DIR/*.npz`).
  - `kafka-transport` при старте делает discovery и запускает по потоку на каждый `symbol`.

- **Multi-schema**: каждое событие содержит поле `schema`. 
  - В `consumer` есть реестр схем
    (`consumer/app/schema_registry.py`): по `schema` выбирается parser/processor; неизвестная `schema`
    уходит в DLQ.

## kafka-transport: восстановление после рестарта

- Читает `last_pos` из `orderlog_progress` (compacted‑топик прогресса);
- Делает догоняющий запрос `/orderlog` **батчем**: `from=last_pos`, `to=last_pos+batch_size`;
- В Kafka пишет только события с `pos > last_pos` (дубли на границе отсекаются), поэтому фактически обработка продолжается **со следующей позиции**;
- Затем подписывается на `/online` с `from=last_pos+batch_size`