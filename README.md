# raft

Распределённое хранилище одного общего JSON-объекта поверх протокола Raft.
Пять сервисов реплицируют состояние; один из них лидер, остальные слушают.
При падении лидера кластер сам выбирает нового. Работает пока живо большинство (≥3 из 5).

Реализовано с нуля на чистой стандартной библиотеке Python.

## Что сделано

- **5 нод** на localhost (порты 10000–10004), запускаются одной командой.
- **Leader election**: рандомизированный election timeout 2–4 с, heartbeat 0.5 с.
- **Репликация лога**: `append_entries` с проверкой prev_log_index/term, truncate при конфликтах.
- **Commit**: лидер двигает `commit_index` при репликации на большинство, с проверкой
  «коммитить можно только записи текущего term».
- **State machine**: общий JSON-объект, команды `set` / `del` / `replace`.
- **Persistent state**: `current_term`, `voted_for`, `commit_index`, лог на диск.
- **Restart-safe**: при перезапуске нода реплеит committed-лог в state.
- **Client API** через UDP: запрос на любую ноду, follower редиректит на лидера.
- **Чтения с лидера**: гарантия что клиент видит последний закоммиченный state.

## Запуск

```bash
# из корня репозитория
export PYTHONPATH=.

# 1. поднять кластер
python3 test/launch.py

# 2. в другом терминале клиент
python3 test/client.py set foo bar          # записать
python3 test/client.py set num 42
python3 test/client.py get foo              # прочитать конкретный ключ
python3 test/client.py get                  # прочитать весь JSON
python3 test/client.py del foo              # удалить ключ
```

Значение `set` парсится как JSON, если получается (числа, объекты, списки), иначе сохраняется как строка.

### Docker

```bash
docker build -t raft .
docker run --rm raft         
```

## Проверка отказоустойчивости

```bash
# 1. поднять кластер
python3 test/launch.py

# 2. сделать пару записей
python3 test/client.py set k1 v1
python3 test/client.py get               # видим leader и state

# 3. убить лидера
kill -9 <leader_pid>

# 4. через ~5 секунд кластер изберёт нового лидера
python3 test/client.py set after_failover ok
python3 test/client.py get               # новый leader, прежний state сохранён
```

Кластер переживает падение до 2 нод (из 5).

## Структура

```
raft/
  node.py       — Raft-нода + state machine
  log.py        — журнал записей на диске
  rpc.py        — UDP-обёртка
  config.py     — порты и пути
test/
  launch.py     — спавнит 5 нод через multiprocessing
  client.py     — CLI set / get / del
```
