# raft
NSU, Distributed systems, 2026: Consensus algorithm

now available: 
- Leader's election
- REST status collecting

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

## Файлы

- msgs.go      — структуры RPC и статуса
- cluster.go   — состояние узла, выборы, heartbeat, обработчики RequestVote/AppendEntries
- server.go    — HTTP-маршруты: /raft/*, /status, /cluster, /admin/*
- main.go      — флаги, запуск кластера
