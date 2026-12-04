# TaskFlow — Checkpoint 3 (Application Integration)

Трекер задач с HTTP API. Каждая задача — это пункт трекера с описанием, а **обработка задачи** — анализ этого описания (слова, символы, ключевые слова). Анализ выполняет **пул воркеров** в фоне, HTTP-обработчики только ставят задачи в очередь.
Данные хранятся в памяти. Нужен Go 1.22 или новее, сторонних библиотек нет. Все команды запускаются из папки, где лежит `go.mod`.

## 1. Сборка и запуск

```bash
go run ./cmd/server
```

Сервер слушает `:8080`. Остановка — **Ctrl+C**: сервер завершается штатно (см. раздел 5).

| Флаг | По умолчанию | Что задаёт |
|---|---|---|
| `-addr` | `:8080` | адрес HTTP-сервера |
| `-workers` | `3` | число воркеров (минимум 2) |
| `-queue` | `10` | вместимость очереди |
| `-task-timeout` | `5s` | сколько времени даётся на анализ одной задачи |
| `-shutdown-timeout` | `10s` | сколько ждать задачи при остановке |
| `-delay` | `0` | **только для демонстрации**: задержка перед анализом, чтобы увидеть очередь, таймаут и остановку вживую |

Собрать бинарник: `go build -o taskflow-server ./cmd/server`.

Консольная версия из Checkpoint 1–2 тоже работает: `go run ./cmd/taskflow -demo`.

## 2. HTTP API

| Метод и путь | Что делает | Успех |
|---|---|---|
| `POST /tasks` | создаёт задачу и ставит её в очередь на анализ | `202 Accepted` |
| `GET /tasks/{id}` | текущий статус задачи и результат, если он готов | `200 OK` |
| `GET /tasks?status=done` | список задач, фильтр `status` необязателен | `200 OK` |
| `GET /stats` | сколько задач в каждом статусе, состояние очереди | `200 OK` |

### POST /tasks

Поля запроса: `title` (обязательно), `description` (что анализировать), `priority` (`low` / `medium` / `high`, по умолчанию `medium`), `tags`, `deadline` (RFC 3339, например `2026-12-31T23:59:00+05:00`).

```bash
curl -i -X POST localhost:8080/tasks -H 'Content-Type: application/json' \
  -d '{"title":"Сдать CP3","priority":"high","tags":["go"],"description":"Повторить HTTP API, контексты и graceful shutdown. Повторить тесты."}'
```
```
HTTP/1.1 202 Accepted
Content-Type: application/json
Location: /tasks/1

{"id":1,"title":"Сдать CP3","description":"Повторить HTTP API, контексты и graceful shutdown. Повторить тесты.","status":"queued","priority":"high","tags":["go"],"created_at":"2026-12-04T17:33:22.970311131+05:00","updated_at":"2026-12-04T17:33:22.970316418+05:00"}
```

Ответ приходит сразу: статус `queued`, анализ ещё не выполнен.

### GET /tasks/{id}

```bash
curl localhost:8080/tasks/1
```
```json
{"id":1,"title":"Сдать CP3","description":"Повторить HTTP API, контексты и graceful shutdown. Повторить тесты.","status":"done","priority":"high","tags":["go"],"created_at":"2026-12-04T17:33:22.970311131+05:00","updated_at":"2026-12-04T17:33:22.9704156+05:00","worker":1,"result":{"words":9,"characters":67,"unique_words":8,"keywords":["повторить","graceful","http"]}}
```

`result` есть только у задачи в статусе `done`. У задачи в статусе `failed` вместо него поле `error`:

```json
{"id":2,"title":"Позвонить в деканат","status":"failed","priority":"medium","created_at":"...","updated_at":"...","worker":2,"error":"description has no words to analyze"}
```

### GET /stats

```json
{"statuses":{"cancelled":0,"done":1,"failed":1,"in_progress":0,"queued":0,"todo":0},"queued":0,"capacity":10,"workers":3}
```

### Ошибки

Тело ошибки всегда `{"error": "..."}`.

| Ситуация | Код | Пример `error` |
|---|---|---|
| Пустое тело | 400 | `request body is empty, expected a JSON object` |
| Сломанный JSON, неверный тип поля | 400 | `invalid JSON: unexpected EOF` |
| Неизвестное поле | 400 | `invalid JSON: json: unknown field "owner"` |
| Два JSON-объекта подряд | 400 | `request body must contain a single JSON object` |
| Тело больше 1 МБ | 413 | `request body must be at most 1048576 bytes` |
| JSON правильный, но данные не прошли проверку | 422 | `validation failed: title must not be empty` |
| Неверный id в пути | 400 | `task id must be a positive integer, got "abc"` |
| Задачи нет | 404 | `task 99 not found` |
| Очередь заполнена | 503 + `Retry-After: 1` | `task queue is full, try again later` |
| Сервер останавливается | 503 | `server is shutting down, new tasks are not accepted` |
| Метод не тот (например, `DELETE /tasks/1`) | 405 + `Allow` | |

## 3. Как HTTP API работает с пулом воркеров

```
POST /tasks ─► decodeJSON ─► CreateAndSubmit(r.Context(), params)
                               1. ctx.Err()? запрос уже отменён → ничего не создаём
                               2. Create: проверка данных, задача в todo
                               3. Submit: todo → queued, ID в канал (без ожидания)
                                  очередь полна → задача удаляется, 503
             ◄─ 202 {"id":1,"status":"queued"}

           Воркер 1..3:  ID из канала → queued → in_progress → анализ → done / failed
GET /tasks/1 ─► Get (RLock) ─► 200 с текущим статусом
```

- Обработчики **не анализируют задачи сами** и не ждут результата: они только вызывают `CreateAndSubmit`, который кладёт ID в буферизованный канал. Анализ делают воркеры пула из Checkpoint 2.
- `POST` либо полностью принимается (задача в очереди), либо не меняет ничего: если очередь полна или сервер останавливается, созданная задача удаляется, и клиент получает 503.
- `net/http` обрабатывает каждый запрос в своей горутине. Общие данные защищены так же, как в CP2: map задач под `sync.RWMutex`, смена статуса — один атомарный `Update`, наружу отдаются копии (`Clone`).

## 4. Отмена и таймауты

| Контекст | Где создаётся | Что отменяет |
|---|---|---|
| Контекст запроса `r.Context()` | `net/http` | Проверяется в `CreateAndSubmit` до создания задачи: если клиент уже отключился, задача не создаётся. **В воркер не передаётся.** |
| Базовый контекст пула | `worker.NewPool`, `context.WithCancel` | Отменяется, только если остановка не уложилась в дедлайн (раздел 5). |
| Таймаут обработки | `service.process`, `context.WithTimeout(ctx, TaskTimeout)` | Анализ одной задачи. По умолчанию 5 секунд. |

- **Запрос не отменяет принятую задачу.** Воркер получает контекст пула, а не контекст HTTP-запроса. Если клиент закрыл соединение после ответа `202`, задача всё равно будет обработана. Это проверяет тест `TestRequestContextDoesNotCancelAcceptedTask`.
- **Анализ реагирует на отмену.** `task.Analyze(ctx, text)` проверяет `ctx.Err()` перед началом и каждые 1024 слова. `DelayedProcessor` (флаг `-delay`) ждёт через `select` либо таймер, либо `ctx.Done()`.
- **Таймаут не превращается в успех.** Если анализ вернул ошибку или контекст истёк, задача переходит в `failed` с причиной `processing timed out after 5s` или `processing canceled: shutdown deadline exceeded`. Даже если анализ вернул результат уже после дедлайна, задача не станет `done`.
- **Нет утечек горутин и «зависших» статусов.** `cancel()` вызывается через `defer`, воркер всегда записывает итоговый статус, а остановка пула дожидается выхода всех воркеров.

Пример с таймаутом:

```bash
go run ./cmd/server -task-timeout 1s -delay 3s
curl -s -X POST localhost:8080/tasks -d '{"title":"долгая","description":"текст для анализа"}'   # "status":"queued"
curl -s localhost:8080/tasks/1   # через секунду: "status":"failed","error":"processing timed out after 1s"
```

## 5. Graceful shutdown

`cmd/server` ловит `SIGINT` (Ctrl+C) и `SIGTERM` через `signal.NotifyContext` и вызывает `server.Run`, который делает по порядку:

1. `svc.StopAccepting()` — пул помечается остановленным и закрывает канал. Новые `POST` получают 503.
2. `srv.Shutdown(ctx)` — HTTP-сервер закрывает порт и дожидается запросов, которые уже выполняются.
3. `svc.Shutdown(ctx)` — воркеры дочитывают канал: принятые задачи доделываются.
4. `wg.Wait()` внутри пула — ждём, пока все воркеры выйдут.
5. На шаги 2–4 есть **один общий дедлайн** `-shutdown-timeout` (`context.WithTimeout`).
6. Если дедлайн истёк, пул отменяет свой базовый контекст: анализ прерывается, незавершённые задачи становятся `failed` с причиной `processing canceled: shutdown deadline exceeded`. Пул всё равно дожидается выхода воркеров. `Run` возвращает ошибку `shutdown deadline exceeded`, программа пишет её в лог и выходит с кодом 1.

Без паники и гонок: канал закрывается один раз и только пулом, проверка `stopped` и отправка в канал идут под одним мьютексом, а отправка не блокируется.

```
$ go run ./cmd/server -delay 3s
2026/12/04 17:33:31 TaskFlow API listening on [::]:8080 (workers: 3, queue: 10, task timeout: 5s)
^C
2026/12/04 17:33:32 shutdown started: new tasks are rejected, waiting up to 10s for accepted tasks
2026/12/04 17:33:38 stopped: all accepted tasks finished, workers exited
```

Если дедлайн истёк (`-delay 10s -shutdown-timeout 2s`):

```
2026/12/04 17:33:41 shutdown started: new tasks are rejected, waiting up to 2s for accepted tasks
2026/12/04 17:33:43 error: shutdown: shutdown deadline exceeded, unfinished tasks were canceled: context deadline exceeded
exit status 1
```

## 6. Тесты

| Команда | Что проверяет |
|---|---|
| `gofmt -l .` | форматирование (вывод должен быть пустым) |
| `go vet ./...` | статические проверки |
| `go test ./...` | все тесты (109 тестов и 76 подтестов) |
| `go test -race ./...` | те же тесты с детектором гонок |
| `go test -race -v ./internal/httpapi ./internal/server` | только тесты CP3 по именам |

| Требование (раздел 5 спецификации) | Тест |
|---|---|
| 1. Создание задачи через HTTP | `TestCreateTask_Accepted` |
| 2. Неверный ввод и сломанный JSON | `TestCreateTask_InvalidRequests` (11 случаев) |
| 3. Получение задачи | `TestGetTask_ReturnsResultAfterProcessing` |
| 4. Несуществующая задача | `TestGetTask_NotFoundAndBadID` |
| 5. Коды и данные ответа | все тесты `httpapi`, плюс `TestRoutingAndMethods`, `TestListAndStats` |
| 6. HTTP и асинхронная обработка | `TestCreateTask_DoesNotWaitForProcessing` |
| 7. Одновременные HTTP-запросы | `TestConcurrentRequests` (40 POST и 40 GET одновременно) |
| 8. Полная очередь | `TestCreateTask_QueueFull`, `TestCreateAndSubmit_QueueFullCreatesNothing` |
| 9. Отмена | `TestRequestContextDoesNotCancelAcceptedTask`, `TestCanceledRequestCreatesNoTask`, `TestShutdown_DeadlineCancelsUnfinishedTasks`, `TestPool_StopDeadlineCancelsUnfinishedTasks`, `TestAnalyze_StopsWhenContextIsCanceled` |
| 10. Таймаут | `TestProcessing_TimeoutMarksTaskFailed`, `TestProcessing_ResultAfterDeadlineIsNotCompleted`, `TestTimedOutTaskIsReportedAsFailed` |
| 11. Остановка и завершение воркеров | `TestRun_GracefulShutdownFinishesAcceptedTasks`, `TestRun_ShutdownTimeoutCancelsUnfinishedTasks`, `TestPool_NormalStopDoesNotCancelTasks` |
| 12. Отказ после начала остановки | `TestSubmissionsRejectedAfterShutdownBegins`, `TestStopAccepting_RejectsSubmissionsButKeepsReads` |

Тесты не используют `time.Sleep` для синхронизации: воркер «задерживается» тестовым обработчиком, который ждёт сигнала из канала. Тесты сервера поднимают настоящий `net.Listener` на `127.0.0.1:0` и проверяют остановку целиком.

## Структура

```
taskflow/
├── cmd/server/main.go          HTTP-сервер: флаги, сигналы, server.Run
├── cmd/taskflow/main.go        консольная версия из CP1–2
└── internal/
    ├── task/                   домен: Task, статусы, Analyze(ctx, text), ошибки
    ├── storage/memory.go       MemoryStore: map + RWMutex, атомарный Update
    ├── worker/pool.go          пул: канал, воркеры, Submit, Close, Stop(ctx)
    ├── service/service.go      CreateAndSubmit, process (таймаут), Shutdown(ctx)
    ├── httpapi/httpapi.go      обработчики, JSON, коды ответов
    ├── server/server.go        Run: HTTP-сервер + порядок остановки
    └── cli/cli.go              консольные команды
```

## Статусы задачи (с Checkpoint 2)

| Откуда | Куда | Кто делает |
|---|---|---|
| todo | queued | `POST /tasks` (или `submit` в консоли) |
| queued | in_progress | воркер |
| queued | todo | откат, если очередь полна или пул остановлен |
| in_progress | done / failed | воркер: результат, ошибка анализа, таймаут или отмена |
| failed, cancelled | todo | `reopen` в консоли |
| done | — | финальный статус |
