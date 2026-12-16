# raft
NSU, Distributed systems, 2026: Consensus algorithm

now available: 
- Leader's election
- REST status collecting
- Log replication: nextIndex/matchIndex, commit rule, no-op on election, state machine (hash table)
- Client API (client_openapi.json): POST/GET /query, GET /log; linearizable reads (ReadIndex), 307 redirect to the leader
- CAS and key leases (openapi_lock.json): POST /cas, /lock, /release; writes return leader_log_index
- Experiment switches in /admin

## Fast start

    go run ./cmd -local 5

## Demo

    curl localhost:8001/cluster                    # сводка по всему кластеру: лидер, термы, состояния
    curl localhost:8001/status                     # статус одного узла
    curl -X POST localhost:8001/admin/pause        # уронить узел
    curl localhost:8002/cluster                    # статус кластера
    curl -X POST localhost:8001/admin/resume       # вернуть узел: он станет Follower

Prettifier: `curl -s localhost:8002/cluster | jq`.
Убить кворум (уронить 3 из 5 узлов) -> лидера не будет.

## Клиентское API (этап 4, `openapi_lock.json`)

Реплицируемая хэш-таблица: ключ — строка, значение — любой JSON (строка, число, массив, объект, null),
плюс CAS и аренда ключей. Запрос можно слать на **любой** узел: follower отвечает `307 Temporary Redirect`
на лидера (curl: флаг `-L`, Swagger и браузер переходят сами).

    curl -L -d '{"key":"x","value":1}' localhost:8001/query                       # 200 {"leader_log_index":2}
    curl -L 'localhost:8001/query?key=x'                                          # 200 {"key":"x","value":1}; нет ключа -> 404 not_found
    curl -L -d '{"key":"x","expected":1,"new":{"a":[1,2]}}' localhost:8001/cas    # 200; не совпало -> 412 mismatch; нет ключа -> 404
    curl -L -d '{"key":"job","owner_id":"t-1","ttl":30}' localhost:8001/lock      # захват / продление; занят -> 412 lease_held
    curl -L -d '{"key":"job","owner_id":"t-1"}' localhost:8001/release           # освобождение; токен больше не годится
    curl localhost:8001/log                                                       # put-команды из лога ЭТОГО узла, без no-op
    curl -d '{"key":"x"}' localhost:8001/query                                    # 422 в формате FastAPI

Ошибки — `{"error": "<код>"}`:

| Код | Когда |
|---|---|
| 404 `not_found` | GET /query, /cas: ключа нет (сохранённый `null` — это значение, 200) |
| 409 `entry_lost` | запись вытеснил новый лидер, команда не применена |
| 412 `mismatch` | /cas: значение не равно `expected`, ничего не изменено |
| 412 `lease_held` | /lock: ключ арендован другим владельцем |
| 412 `owner_retired` | /lock, /release: аренда этого токена истекла или освобождена |
| 412 `lease_changed` | /release: версия аренды изменилась, пока шёл запрос; ничего не освобождено |
| 503 `leader_unknown` | лидера нет (выборы) или узел на паузе: команда не принята |
| 503 `leader_not_ready` | /lock, /release: новый лидер ещё не применил запись своего терма |
| 503 `apply_timeout` | исход неизвестен: команда может ещё примениться; POST не повторять автоматически |

**CAS.** Сравнение и замена выполняются в state machine при применении команды, поэтому атомарны.
Сравнение JSON структурное: порядок полей объекта не важен, порядок массива важен, `true` не равно `1`,
`1` равно `1.0`, `expected: null` совпадает только с сохранённым `null`. Отсутствующий ключ CAS не создаёт.

**Аренда.** Имена аренд — отдельное пространство: аренда `x` и KV-ключ `x` не связаны.
Лидер кладёт в команду `/lock` и `/release` своё время (`now_ns`), и все реплики решают по нему одинаково.
Часы state machine — максимум из увиденных `now_ns`, назад не идут. Аренда кончается в `now + ttl`; клиент
начал отсчёт до отправки, поэтому его дедлайн не позже нашего. После срока ключ ещё `DefaultLeaseGrace` (0.25 с)
не отдаётся другому владельцу — запас на расхождение часов узлов; продлить в это время тоже нельзя.
`owner_id` — одноразовый токен: после освобождения или истечения он получает `owner_retired`.
`GET /leases` показывает аренды узла (отладка).

**Swagger UI:** `http://localhost:8001/docs` (на любом узле). Сверху в списке **Servers** выбирается узел, кнопка
**Try it out → Execute** отправляет запрос. Всё встроено в бинарник, интернет не нужен.

**Демонстрация с чужих устройств** (одна Wi-Fi сеть):

    go run ./cmd -local 3 -bind 0.0.0.0

В баннере появятся адреса вида `http://192.168.1.5:8001/docs`, их можно открыть с телефона или ноутбука одногруппника.
Подробнее и что делать, если не открывается: `docs/klientskoe-api.md`, раздел «Swagger и демонстрация».

Отладочные ручки: `GET /raft/log` (лог узла: index, term, type, command, committed, applied), `GET /kv` (вся таблица узла), `GET /leases` (аренды узла).

Подробно, как устроено (слои, ReadIndex, no-op, редирект на лидера): `docs/klientskoe-api.md`; CAS и аренды: `docs/cas-i-arenda.md`.

Правило коммита (§5.3, §5.4.2): лидер двигает commitIndex на N, если N есть у большинства
(matchIndex) и log[N].term == currentTerm. Новый лидер сразу дописывает пустую запись no-op (индекс 1 в новом
кластере): когда она закоммичена, закоммичено и всё, что было до неё.

> Сценарии ниже написаны на этапе 2. Из-за no-op индексы записей теперь на 1 больше, а запись прошлого
> терма коммитится сразу после выборов (с no-op), а не с первой клиентской командой.

## Эксперименты (/admin)

    curl localhost:8001/admin/experiments                                  # текущие выключатели
    curl -d '{"commit":"off"}'          localhost:8001/admin/experiments   # лидер не коммитит
    curl -d '{"commit":"local"}'        localhost:8001/admin/experiments   # НЕБЕЗОПАСНО: коммит без репликации
    curl -d '{"commit":"majority"}'     localhost:8001/admin/experiments   # обычный Raft
    curl -d '{"accept_entries":false}'  localhost:8002/admin/experiments   # follower принимает heartbeat, но не записи
    curl -d '{"apply":false}'           localhost:8002/admin/experiments   # follower не применяет коммит к KV
    curl -X POST 'localhost:8001/admin/block?peer=2'                       # разрезать канал 1<->2 (в обе стороны)
    curl -X POST 'localhost:8001/admin/unblock?peer=2'
    curl -X POST 'localhost:8001/admin/delay?peer=3&ms=5000'              # на ЛИДЕРЕ: записи узлу 3 доходят через 5 с
    curl -X POST 'localhost:8001/admin/delay?peer=3&ms=0'                 # убрать задержку

Сценарии на `-local 3` (L — лидер, A и B — followers):

1. Правило большинства. На A и B `accept_entries:false`, `SET w 4` на L даёт 504, не закоммичено.
   Включить приём на одном B: запись доезжает, у лидера 2 из 3, commit_index растёт.
2. Коммит без репликации. На L `commit:local`, затем `block?peer=A` и `block?peer=B`, `SET x old`
   (лидер сразу коммитит и применяет). A и B выбирают нового лидера, туда `SET x new`. После `unblock`
   старый лидер получает `!!! SAFETY VIOLATION: overwriting COMMITTED entry`, а `/kv` у него `x=old`,
   у остальных `x=new`. С `commit:majority` та же последовательность безопасна (сценарий 4).
3. Отстающий узел проигрывает выборы. На B `accept_entries:false`, несколько команд на L, затем
   `/admin/pause` на L. В логе A: `rejects node B: its log (...) is behind mine`, лидером становится A.
4. Перезапись некоммиченных записей (Figure 7). Как в п.2, но без `commit:local`: `SET x old` на
   изолированном лидере возвращает 504. После `unblock`: `log conflict at index 2 ... delete uncommitted
   entries`, у всех `x=new`.
5. Применение. На A `apply:false`: commit_index растёт, last_applied стоит. Вернуть `apply:true`: догоняет.

Изолированный узел без Pre-Vote накручивает терм, поэтому после unblock он один раз срывает текущего
лидера, но выиграть не может (лог отстаёт).

## Отдельные процессы (по терминалу на узел)

    go run ./cmd -id 2 -cluster "1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003"
    go run ./cmd -id 1 -cluster "1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003"
    go run ./cmd -id 3 -cluster "1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003"

## Исключить рандом

    go run ./cmd -local 5 -election-min 600ms -election-max 608ms

Лидера можно убить Ctrl+C, затем запустить заново.

## Флаги

    -heartbeat 25ms   -election-min 500ms   -election-max 1000ms   -verbose     (значения по умолчанию)
    (в статье: 150–300ms)

Heartbeat маленький, чтобы тесты клиента шли быстро: запись и чтение ~25–50 мс. Таймаут выборов
с запасом: пока узел разбирает значение в десятки мегабайт, heartbeat может опоздать, и короткий
таймаут вызвал бы лишние выборы. `apply_timeout` — через ~2 с. Для плохого Wi-Fi:
`-heartbeat 50ms -election-min 1s -election-max 2s`.

## Структура

Слои зависят только сверху вниз: transport -> service (клиентское API) -> raft (логика) -> storage / statemachine (данные); models и config общие.

    cmd/
      main.go                  — запуск: флаги -> кластер -> узлы -> ожидание Ctrl+C -> остановка
      init.go                  — mustParseFlags, mustInitCluster, mustInitApps, printBanner
    internal/
      config/config.go         — Config узла, Timing (таймауты), разбор -cluster / -local
      models/                  — чистые структуры данных: RPC, LogEntry, ответы /status и /cluster
      storage/memory.go        — слой данных: currentTerm, votedFor, log[] (только в памяти, без диска)
      statemachine/            — state machine (детерминированная, без локальных часов)
        command.go             — формат команд в логе: put, cas, lock, release
        kv.go                  — хэш-таблица key -> JSON, Apply, CAS
        jsoneq.go              — структурное сравнение JSON для CAS
        lease.go               — аренды: захват, продление, освобождение, отозванные токены
        result.go              — результаты применения (ok, not_found, mismatch, lease_held, ...)
      service/                 — клиентское API, про HTTP ничего не знает
        hashtable.go           — Put, CAS (через лог), Get (ReadIndex), Log; результат apply -> ошибка
        lease.go               — Lock, Release: время лидера в команде, проверка готовности лидера
        errors.go              — ErrNotFound, ErrMismatch, ErrLeaseHeld, ErrOwnerRetired, ErrLeaseChanged
      raft/                    — слой логики, про HTTP ничего не знает
        node.go                — Node, конструктор, переходы Follower/Leader, таймер выборов
        election.go            — выборы (§5.2)
        heartbeat.go           — цикл лидера (heartbeat = AppendEntries), CheckQuorum; клиент его не будит
        replication.go         — nextIndex/matchIndex, ответы AppendEntries, правило коммита
        apply.go               — Submit (запись команды, ожидание и результат Apply), Ready, применение к state machine
        read.go                — ReadIndex: линеаризуемое чтение без записи в лог
        rpc.go                 — обработка RequestVote / AppendEntries на получателе
        admin.go               — Pause / Resume, выключатели экспериментов, блокировка каналов
        status.go              — Status / ClusterStatus / Log
        deps.go                — интерфейсы Transport, Storage, StateMachine, которые нужны логике
        errors.go              — ошибки логики (узел на паузе, не лидер, ...)
      transport/httptransport/ — транспортный слой
        server.go              — HTTP-сервер узла
        handlers.go            — маршруты: Raft RPC, статус, отладка, /admin
        client_api.go          — POST/GET /query, /cas, /lock, /release, GET /log, коды ошибок, редирект 307
        validation.go          — проверка тела и параметров, ответ 422 в формате FastAPI
        docs.go                — Swagger UI (/docs), /openapi.json со всеми узлами, CORS
        apidocs/               — openapi.json и файлы Swagger UI (встраиваются через go:embed)
        respond.go             — JSON-ответы, 503 для паузы
        client.go              — HTTP-клиент к другим узлам (реализует raft.Transport)

![alt text](image.png)

### Сценарий 0. Обычная репликация

```bash
curl -d '{"key":"x","value":1}' localhost:8001/query   # 200 {"key":"x","value":1}: закоммичено и применено
curl 'localhost:8001/query?key=x'   # 200 {"key":"x","value":1}: линеаризуемое чтение
curl -d '{"key":"y","value":2}' localhost:8002/query   # 200: follower сам переслал запрос лидеру
curl localhost:8003/kv                     # {"x": 1}: follower применил то же
curl -s localhost:8001/status | jq .replication   # next_index / match_index по followers
```

### Сценарий 1. Без большинства коммита нет

```bash
curl -d '{"accept_entries":false}' localhost:8002/admin/experiments
curl -d '{"accept_entries":false}' localhost:8003/admin/experiments
curl -d '{"key":"w","value":4}' localhost:8001/query   # примерно через 2.3 с: 504, запись осталась в логе лидера
curl -d '{"accept_entries":true}'  localhost:8003/admin/experiments
curl -s localhost:8001/status | jq '{commit_index, replication}'
```

Что сказать: пока запись только у лидера (1 из 3), она не закоммичена. Как только 8003 её принял, её имеют 2 из 3, и commit\_index вырос. У 8002 match\_index отстаёт, но для коммита он не нужен.

### Сценарий 2. Перезапись некоммиченных записей (Figure 7)

```bash
curl -d '{"key":"x","value":1}' localhost:8001/query
curl -X POST 'localhost:8001/admin/block?peer=2'
curl -X POST 'localhost:8001/admin/block?peer=3'    # лидер изолирован
curl -d '{"key":"x","value":"old"}' localhost:8001/query          # 504: запись только у него
curl -s localhost:8002/cluster | jq .leader         # 8002 и 8003 выбрали нового лидера
curl -d '{"key":"x","value":"new"}' localhost:<новый лидер>/query
curl -X POST 'localhost:8001/admin/unblock?peer=2'
curl -X POST 'localhost:8001/admin/unblock?peer=3'
# подождать 2-3 секунды
curl localhost:8001/raft/log; curl localhost:8001/kv     # x = new везде
```

В логе старого лидера: `log conflict at index 2 (my term 1, leader's term 2) -> delete uncommitted entries 2..2`. Запись не была закоммичена, поэтому её потеря допустима: клиент и так получил 504, а не «OK».

### Сценарий 3. Коммит без репликации ломает безопасность

То же самое, что в сценарии 2, но перед `block` включи на лидере `curl -d '{"commit":"local"}' localhost:8001/admin/experiments`. Теперь `SET x old` сразу отвечает 200 OK: клиенту пообещали, что запись сохранена. После `unblock` в логе `!!! SAFETY VIOLATION: overwriting COMMITTED entry 2`, а `/kv` на 8001 показывает `x = old`, на остальных `x = new`. Реплики разошлись: именно для этого нужно правило большинства.

### Сценарий 4. Отстающий узел не может стать лидером

```bash
curl -d '{"accept_entries":false}' localhost:8003/admin/experiments
curl -d '{"key":"k1","value":1}' localhost:8001/query
curl -d '{"key":"k2","value":2}' localhost:8001/query
curl -X POST localhost:8001/admin/pause            # лидер «упал»
curl -s localhost:8002/cluster | jq .leader         # лидером стал 2
```

В логе узла 2: `rejects node 3: its log (last index 0, term 0) is behind mine (last index 2, term 1)`. Узел 3 выдвигается, но его лог беднее, и голоса ему не дают (§5.4.1). Поэтому закоммиченные k1, k2 не потеряются.

### Сценарий 5. Коммит и применение разные вещи

```bash
curl -d '{"apply":false}' localhost:8002/admin/experiments
curl -d '{"key":"a","value":5}' localhost:8001/query
curl -s localhost:8002/status | jq '{commit_index, last_applied}'   # commit вырос, applied нет
curl localhost:8002/kv                                               # без a
curl -d '{"apply":true}' localhost:8002/admin/experiments            # догнал
```

Также работает старое: pause/resume и потеря кворума (на `-local 5` поставить на паузу 3 узла: лидера нет, `/cluster` пишет `no quorum`).


**Задержка до одного узла** (новая ручка, вызывать на **лидере**): `curl -X POST 'localhost:8001/admin/delay?peer=3&ms=5000'`. Записи до узла 3 доходят через 5 с, а пустые heartbeat идут вовремя, поэтому узел 3 не начинает выборы. Убрать: `ms=0`. В логе лидера: `experiment: entries 1..1 to node 3 are delayed by 5s`.
2. **Медленный heartbeat для всего кластера**: `go run ./cmd -local 3 -heartbeat 2s -election-min 5s -election-max 6s`. Лидер коммитит и применяет сразу, а followers узнают о коммите только из следующего heartbeat, то есть до 2 с позже. Удобно, если преподаватель хочет увидеть, что «закоммичено» и «применено на follower» случаются в разное время.

### Случай 1. Один узел уже видит изменение, другой ещё нет

```bash
curl -X POST 'localhost:8001/admin/delay?peer=3&ms=5000'
curl -d '{"key":"x","value":1}' localhost:8001/query          # сразу 200 OK: хватило узлов 1 и 2
curl localhost:8002/kv                           # {"x":"1"}
curl localhost:8003/kv                           # {}  ещё пусто
curl -s localhost:8001/status | jq .replication  # у узла 3 match_index 0
# через 5 секунд
curl localhost:8003/kv                           # {"x":"1"}
```

клиенту не нужно ждать всех, достаточно большинства (2 из 3). Медленный узел догоняет позже и получает ровно те же записи в том же порядке. Пока он отстаёт, читать с него можно, но данные там старые; поэтому чтение у нас идёт через лидера (`GET x` как команда).

### Случай 2. Follower упал до коммита

```bash
curl -X POST localhost:8003/admin/pause
curl -d '{"key":"a","value":1}' localhost:8001/query          # 200 OK
curl -d '{"key":"b","value":2}' localhost:8001/query          # 200 OK
curl -s localhost:8001/status | jq .replication  # узел 3: next_index 1, match_index 0
curl -X POST localhost:8003/admin/resume
curl localhost:8003/kv                           # через полсекунды {"a":"1","b":"2"}
```

падение одного узла из трёх не мешает коммиту. Лидер помнит, что узлу 3 нужно слать с индекса 1 (`next_index`), и после возвращения досылает всё пропущенное одним AppendEntries.

### Случай 3. Лидер разослал запись, но упал до коммита

Это случай «коммит не завершился». Чтобы поймать момент между репликацией и коммитом, запрещаем лидеру коммитить.

```bash
curl -d '{"commit":"off"}' localhost:8001/admin/experiments
curl -d '{"key":"a","value":1}' localhost:8001/query          # примерно через 2.3 с: 504, запись осталась в логе лидера
curl -s localhost:8002/raft/log | jq .entries         # запись есть на всех, committed: false
curl -X POST localhost:8001/admin/pause          # лидер упал
# через 2-3 секунды новый лидер, например 2
curl -s localhost:8002/raft/log | jq .entries         # [1, term 1, SET a 1, committed: false]
curl -d '{"key":"b","value":2}' localhost:8002/query          # 200 OK
curl -s localhost:8002/raft/log | jq .entries         # обе записи committed: true
```

запись есть у большинства, поэтому новый лидер обязательно её имеет и не потеряет. Но сам он её не коммитит: это запись прошлого терма (§5.4.2, Figure 8). Она коммитится косвенно, когда закоммитится первая запись нового терма (`SET b 2`). Клиент получил 504, то есть «не знаю, сохранилось ли»; если он повторит команду, она выполнится дважды. От этого защищают id запросов клиента (§8), у нас их нет.

### Случай 4. Лидер закоммитил и упал, followers не успели об этом узнать

```bash
curl -d '{"key":"a","value":1}' localhost:8001/query && curl -X POST localhost:8001/admin/pause
curl -s localhost:8002/status | jq '{commit_index, log_length}'   # commit_index 0, log_length 1
curl localhost:8002/kv                                            # {} ещё не применено
# через 2-3 секунды новый лидер, например 3
curl -d '{"key":"b","value":2}' localhost:8003/query
curl localhost:8002/kv                                            # {"a":"1","b":"2"}
```

клиенту уже ответили OK, а followers ещё считают запись незакоммиченной (они узнают commitIndex только из следующего heartbeat, а лидер упал раньше). Обещание клиенту не нарушено: запись лежит на большинстве, новый лидер её имеет и закоммитит вместе с первой своей записью.

### Случай 5. Упало большинство

```bash
curl -d '{"key":"a","value":1}' localhost:8001/query          # 200 OK
curl -X POST localhost:8002/admin/pause
curl -X POST localhost:8003/admin/pause
curl -d '{"key":"b","value":2}' localhost:8001/query          # примерно через 2.3 с: 504, запись осталась в логе лидера
curl -s localhost:8001/status | jq .state        # через ~1 с Candidate: CheckQuorum снял лидера
curl -X POST localhost:8002/admin/resume
curl -X POST localhost:8003/admin/resume
# через 3-4 секунды
curl -s localhost:8001/cluster | jq .leader      # снова 1: у него самый свежий лог
curl -s localhost:8001/raft/log | jq .entries         # SET b 2 есть у всех, но committed: false
```

без большинства ничего не коммитится, клиент получает 504. Лидер сам уходит в Follower, потому что не слышит большинство (CheckQuorum), и без кворума выборы не заканчиваются. После возвращения узлов лидером становится узел с самым свежим логом (другим он не даст голос), и `SET b 2` доезжает до всех, но коммитится только со следующей командой (как в случае 3). В трёх моих прогонах лидером каждый раз снова становился узел 1.

### Случай 6. Узел с задержкой не может стать лидером

```bash
curl -X POST 'localhost:8001/admin/delay?peer=3&ms=30000'
curl -d '{"key":"k1","value":1}' localhost:8001/query
curl -d '{"key":"k2","value":2}' localhost:8001/query
curl -X POST localhost:8001/admin/pause          # лидер упал, у узла 3 лог пустой
# через 2-3 секунды
curl -s localhost:8002/cluster | jq .leader      # 2, а не 3
```

в логе узла 2 видно `rejects node 3: its log (...) is behind mine`. Эта строка появляется, только если узел 3 успел выдвинуться первым (в моих 4 прогонах дважды); иначе узел 2 просто побеждает сразу. Узел 3 может выдвинуться, но голос ему не дадут, потому что его лог беднее (§5.4.1). Так закоммиченные k1 и k2 не теряются.

Ещё три случая уже описаны в разделе 5: перезапись незакоммиченного у изолированного лидера (сценарий 2, Figure 7), коммит без репликации ломает реплики (сценарий 3) и разница между commit и apply (сценарий 5).