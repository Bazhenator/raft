# raft
NSU, Distributed systems, 2026: Consensus algorithm

now available: 
- Leader's election
- REST status collecting
- Log replication: client commands, nextIndex/matchIndex, commit rule, state machine (KV)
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

## Репликация лога

Команды для state machine (простое KV): `SET key value`, `GET key`, `DEL key`.

    curl -d 'SET x 1' localhost:8001/command     # на лидере: 200 {"index","term","committed":true,"result"}
                                                 # на follower: 409 {"leader_id","leader_addr"}
                                                 # не закоммитилось за 2 с: 202 {"committed":false}
    curl localhost:8001/log                      # лог узла: index, term, command, committed, applied
    curl localhost:8001/kv                       # содержимое state machine
    curl localhost:8001/status                   # + last_applied, last_log_term, у лидера replication (next/match)

Правило коммита (§5.3, §5.4.2): лидер двигает commitIndex на N, если N есть у большинства
(matchIndex) и log[N].term == currentTerm. Записи прошлых термов коммитятся только косвенно,
вместе с новой записью текущего терма (no-op при избрании не добавляется).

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

1. Правило большинства. На A и B `accept_entries:false`, `SET w 4` на L даёт 202, не закоммичено.
   Включить приём на одном B: запись доезжает, у лидера 2 из 3, commit_index растёт.
2. Коммит без репликации. На L `commit:local`, затем `block?peer=A` и `block?peer=B`, `SET x old`
   (лидер сразу коммитит и применяет). A и B выбирают нового лидера, туда `SET x new`. После `unblock`
   старый лидер получает `!!! SAFETY VIOLATION: overwriting COMMITTED entry`, а `/kv` у него `x=old`,
   у остальных `x=new`. С `commit:majority` та же последовательность безопасна (сценарий 4).
3. Отстающий узел проигрывает выборы. На B `accept_entries:false`, несколько команд на L, затем
   `/admin/pause` на L. В логе A: `rejects node B: its log (...) is behind mine`, лидером становится A.
4. Перезапись некоммиченных записей (Figure 7). Как в п.2, но без `commit:local`: `SET x old` на
   изолированном лидере возвращает 202. После `unblock`: `log conflict at index 2 ... delete uncommitted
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

    -heartbeat 150ms   -election-min 600ms   -election-max 1200ms   -verbose
    (в статье: 150–300ms)

## Структура

Слои зависят только сверху вниз: transport -> raft (логика) -> storage (данные); models и config общие.

    cmd/
      main.go                  — запуск: флаги -> кластер -> узлы -> ожидание Ctrl+C -> остановка
      init.go                  — mustParseFlags, mustInitCluster, mustInitApps, printBanner
    internal/
      config/config.go         — Config узла, Timing (таймауты), разбор -cluster / -local
      models/                  — чистые структуры данных: RPC, LogEntry, ответы /status и /cluster
      storage/memory.go        — слой данных: currentTerm, votedFor, log[] (только в памяти, без диска)
      statemachine/kv.go       — state machine: KV, к которому применяются закоммиченные команды
      raft/                    — слой логики, про HTTP ничего не знает
        node.go                — Node, конструктор, переходы Follower/Leader, таймер выборов
        election.go            — выборы (§5.2)
        heartbeat.go           — цикл лидера (heartbeat = AppendEntries), CheckQuorum; клиент его не будит
        replication.go         — nextIndex/matchIndex, ответы AppendEntries, правило коммита
        apply.go               — POST /command (Submit), применение к state machine
        rpc.go                 — обработка RequestVote / AppendEntries на получателе
        admin.go               — Pause / Resume, выключатели экспериментов, блокировка каналов
        status.go              — Status / ClusterStatus / Log
        deps.go                — интерфейсы Transport, Storage, StateMachine, которые нужны логике
        errors.go              — ошибки логики (узел на паузе, не лидер, ...)
      transport/httptransport/ — транспортный слой
        server.go              — HTTP-сервер узла
        handlers.go            — маршруты: HTTP <-> вызовы логики
        respond.go             — JSON-ответы, 503 для паузы
        client.go              — HTTP-клиент к другим узлам (реализует raft.Transport)

![alt text](image.png)

### Сценарий 0. Обычная репликация

```bash
curl -d 'SET x 1' localhost:8001/command   # 200, committed: true, result: OK
curl -d 'GET x'   localhost:8001/command   # 200, result: 1
curl -d 'SET y 2' localhost:8002/command   # 409: not a leader, leader_id: 1
curl localhost:8003/kv                     # {"x": "1"}: follower применил то же
curl -s localhost:8001/status | jq .replication   # next_index / match_index по followers
```

### Сценарий 1. Без большинства коммита нет

```bash
curl -d '{"accept_entries":false}' localhost:8002/admin/experiments
curl -d '{"accept_entries":false}' localhost:8003/admin/experiments
curl -d 'SET w 4' localhost:8001/command   # через 2 с: 202, committed: false
curl -d '{"accept_entries":true}'  localhost:8003/admin/experiments
curl -s localhost:8001/status | jq '{commit_index, replication}'
```

Что сказать: пока запись только у лидера (1 из 3), она не закоммичена. Как только 8003 её принял, её имеют 2 из 3, и commit\_index вырос. У 8002 match\_index отстаёт, но для коммита он не нужен.

### Сценарий 2. Перезапись некоммиченных записей (Figure 7)

```bash
curl -d 'SET x 1' localhost:8001/command
curl -X POST 'localhost:8001/admin/block?peer=2'
curl -X POST 'localhost:8001/admin/block?peer=3'    # лидер изолирован
curl -d 'SET x old' localhost:8001/command          # 202: запись только у него
curl -s localhost:8002/cluster | jq .leader         # 8002 и 8003 выбрали нового лидера
curl -d 'SET x new' localhost:<новый лидер>/command
curl -X POST 'localhost:8001/admin/unblock?peer=2'
curl -X POST 'localhost:8001/admin/unblock?peer=3'
# подождать 2-3 секунды
curl localhost:8001/log; curl localhost:8001/kv     # x = new везде
```

В логе старого лидера: `log conflict at index 2 (my term 1, leader's term 2) -> delete uncommitted entries 2..2`. Запись не была закоммичена, поэтому её потеря допустима: клиент и так получил 202, а не «OK».

### Сценарий 3. Коммит без репликации ломает безопасность

То же самое, что в сценарии 2, но перед `block` включи на лидере `curl -d '{"commit":"local"}' localhost:8001/admin/experiments`. Теперь `SET x old` сразу отвечает 200 OK: клиенту пообещали, что запись сохранена. После `unblock` в логе `!!! SAFETY VIOLATION: overwriting COMMITTED entry 2`, а `/kv` на 8001 показывает `x = old`, на остальных `x = new`. Реплики разошлись: именно для этого нужно правило большинства.

### Сценарий 4. Отстающий узел не может стать лидером

```bash
curl -d '{"accept_entries":false}' localhost:8003/admin/experiments
curl -d 'SET k1 1' localhost:8001/command
curl -d 'SET k2 2' localhost:8001/command
curl -X POST localhost:8001/admin/pause            # лидер «упал»
curl -s localhost:8002/cluster | jq .leader         # лидером стал 2
```

В логе узла 2: `rejects node 3: its log (last index 0, term 0) is behind mine (last index 2, term 1)`. Узел 3 выдвигается, но его лог беднее, и голоса ему не дают (§5.4.1). Поэтому закоммиченные k1, k2 не потеряются.

### Сценарий 5. Коммит и применение разные вещи

```bash
curl -d '{"apply":false}' localhost:8002/admin/experiments
curl -d 'SET a 5' localhost:8001/command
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
curl -d 'SET x 1' localhost:8001/command          # сразу 200 OK: хватило узлов 1 и 2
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
curl -d 'SET a 1' localhost:8001/command          # 200 OK
curl -d 'SET b 2' localhost:8001/command          # 200 OK
curl -s localhost:8001/status | jq .replication  # узел 3: next_index 1, match_index 0
curl -X POST localhost:8003/admin/resume
curl localhost:8003/kv                           # через полсекунды {"a":"1","b":"2"}
```

падение одного узла из трёх не мешает коммиту. Лидер помнит, что узлу 3 нужно слать с индекса 1 (`next_index`), и после возвращения досылает всё пропущенное одним AppendEntries.

### Случай 3. Лидер разослал запись, но упал до коммита

Это случай «коммит не завершился». Чтобы поймать момент между репликацией и коммитом, запрещаем лидеру коммитить.

```bash
curl -d '{"commit":"off"}' localhost:8001/admin/experiments
curl -d 'SET a 1' localhost:8001/command          # 202: committed false
curl -s localhost:8002/log | jq .entries         # запись есть на всех, committed: false
curl -X POST localhost:8001/admin/pause          # лидер упал
# через 2-3 секунды новый лидер, например 2
curl -s localhost:8002/log | jq .entries         # [1, term 1, SET a 1, committed: false]
curl -d 'SET b 2' localhost:8002/command          # 200 OK
curl -s localhost:8002/log | jq .entries         # обе записи committed: true
```

запись есть у большинства, поэтому новый лидер обязательно её имеет и не потеряет. Но сам он её не коммитит: это запись прошлого терма (§5.4.2, Figure 8). Она коммитится косвенно, когда закоммитится первая запись нового терма (`SET b 2`). Клиент получил 202, то есть «не знаю, сохранилось ли»; если он повторит команду, она выполнится дважды. От этого защищают id запросов клиента (§8), у нас их нет.

### Случай 4. Лидер закоммитил и упал, followers не успели об этом узнать

```bash
curl -d 'SET a 1' localhost:8001/command && curl -X POST localhost:8001/admin/pause
curl -s localhost:8002/status | jq '{commit_index, log_length}'   # commit_index 0, log_length 1
curl localhost:8002/kv                                            # {} ещё не применено
# через 2-3 секунды новый лидер, например 3
curl -d 'SET b 2' localhost:8003/command
curl localhost:8002/kv                                            # {"a":"1","b":"2"}
```

клиенту уже ответили OK, а followers ещё считают запись незакоммиченной (они узнают commitIndex только из следующего heartbeat, а лидер упал раньше). Обещание клиенту не нарушено: запись лежит на большинстве, новый лидер её имеет и закоммитит вместе с первой своей записью.

### Случай 5. Упало большинство

```bash
curl -d 'SET a 1' localhost:8001/command          # 200 OK
curl -X POST localhost:8002/admin/pause
curl -X POST localhost:8003/admin/pause
curl -d 'SET b 2' localhost:8001/command          # через 2 с: 202, committed false
curl -s localhost:8001/status | jq .state        # через ~1 с Candidate: CheckQuorum снял лидера
curl -X POST localhost:8002/admin/resume
curl -X POST localhost:8003/admin/resume
# через 3-4 секунды
curl -s localhost:8001/cluster | jq .leader      # снова 1: у него самый свежий лог
curl -s localhost:8001/log | jq .entries         # SET b 2 есть у всех, но committed: false
```

без большинства ничего не коммитится, клиент получает 202. Лидер сам уходит в Follower, потому что не слышит большинство (CheckQuorum), и без кворума выборы не заканчиваются. После возвращения узлов лидером становится узел с самым свежим логом (другим он не даст голос), и `SET b 2` доезжает до всех, но коммитится только со следующей командой (как в случае 3). В трёх моих прогонах лидером каждый раз снова становился узел 1.

### Случай 6. Узел с задержкой не может стать лидером

```bash
curl -X POST 'localhost:8001/admin/delay?peer=3&ms=30000'
curl -d 'SET k1 1' localhost:8001/command
curl -d 'SET k2 2' localhost:8001/command
curl -X POST localhost:8001/admin/pause          # лидер упал, у узла 3 лог пустой
# через 2-3 секунды
curl -s localhost:8002/cluster | jq .leader      # 2, а не 3
```

в логе узла 2 видно `rejects node 3: its log (...) is behind mine`. Эта строка появляется, только если узел 3 успел выдвинуться первым (в моих 4 прогонах дважды); иначе узел 2 просто побеждает сразу. Узел 3 может выдвинуться, но голос ему не дадут, потому что его лог беднее (§5.4.1). Так закоммиченные k1 и k2 не теряются.

Ещё три случая уже описаны в разделе 5: перезапись незакоммиченного у изолированного лидера (сценарий 2, Figure 7), коммит без репликации ломает реплики (сценарий 3) и разница между commit и apply (сценарий 5).