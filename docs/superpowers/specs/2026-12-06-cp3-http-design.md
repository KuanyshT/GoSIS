# CP3 — HTTP API, контексты, graceful shutdown — дизайн

**Цель.** Расширить CP2 (`SIS2/`) по `Checkpoint 3`: HTTP API на `net/http`, отмена и таймауты через `context`,
graceful shutdown с дедлайном, тесты. Код должен читаться и защищаться построчно.

**Не цели.** Внешние фреймворки, БД, персистентность, аутентификация, пагинация/список задач, метрики, ретраи.

**Размещение.** Новая папка `SIS3/` = копия `SIS2/` (как CP2 после CP1). Модуль остаётся `textanalyzer-cp1`
(меньше правок импортов). `SIS1` и `SIS2` не трогаем. Комментарии в коде SIS3 — короткие, только по делу, на русском.
README — на русском (решение пользователя).

## Подходы
Для отмены рассматривались два варианта; выбран **A**.
- **A (выбран):** таймаут на обработку каждой задачи + `DELETE /tasks/{id}` (отмена задачи в очереди или в работе).
  Цена: один эндпоинт и реестр cancel-функций для задач в работе.
- B: таймаут + отмена только при shutdown. Проще, но отмену нельзя вызвать снаружи, хуже для демонстрации.

Остальное — один разумный путь: Go 1.22+ `ServeMux` с шаблонами `"POST /tasks"`, JSON через `encoding/json`.

## Изменения по пакетам

### `task`
- `Processor.Process(ctx, input)` — добавляется `context.Context`.
- `StatusCanceled = "canceled"`. В `Task` — поле `Error string` (причина для `failed`/`canceled`).
- `Store.Process(ctx, id, from, p)`: после `p.Process` исход определяется по `procErr`:
  `nil` → `completed`; `context.Canceled` → `canceled`; `context.DeadlineExceeded` → `failed` с `Error="timeout"`;
  иная ошибка → `failed`. Результат при ошибке не сохраняется. Процессор обязан уважать `ctx` и возвращать `ctx.Err()`.
- `Store.Delete(id)` — удаляет только `pending`-задачу (нужно, чтобы отклонённый POST не оставлял «сирот»).
  Инвариант «задачи после `Queued` не удаляются» сохраняется.

### `analyzer`
- `Process(ctx, input)`: проверка `ctx.Err()` в начале. JSON-теги на `Result` (`words`, `chars`, `chars_no_spaces`,
  `longest_word`, `avg_word_length`).

### `pool`
- `New(store, proc, workers, queueCap, taskTimeout)`; в пуле — `baseCtx` (владеет пул, **не** контекст HTTP-запроса)
  и `cancelBase`.
- Воркер для каждого id: `ctx, cancel := context.WithTimeout(baseCtx, taskTimeout)`; **до** `store.Process` регистрирует
  `cancel` в `map[id]CancelFunc` (под мьютексом), после — снимает и вызывает `cancel()`.
- `Cancel(id) (*Task, error)`: сначала `Transition(Queued→Canceled)` (воркер потом получит `ErrInvalidTransition` и
  пропустит задачу); если не вышло — ищет `cancel` в реестре и вызывает его (задача завершится как `canceled`);
  иначе ошибка (`ErrTaskNotFound` / `ErrInvalidTransition` для pending и терминальных). Порядок «сначала Transition,
  потом реестр» + «регистрация до Process» закрывают гонку между отменой и взятием задачи воркером.
- `Shutdown(ctx) error`: под мьютексом `closed=true`, `close(queue)` (один раз) → ждём `wg` в горутине.
  `ctx` истёк раньше → `cancelBase()` (все задачи в работе и оставшиеся в очереди завершаются как `canceled`),
  дожидаемся воркеров, возвращаем `ErrShutdownTimeout` (обёртка над `ctx.Err()`). Повторный вызов безопасен.
  При нормальном завершении очередь дорабатывается, `nil`.
- `Submit` остаётся неблокирующим, без `ctx` (блокироваться нечему).

### `api` (новый пакет, `net/http`)
`NewHandler(svc, pool) http.Handler`, роуты:

| Запрос | Успех | Ошибки |
|---|---|---|
| `POST /tasks` `{"text":"..."}` | `202` `{"id","status":"queued"}` | `400` невалидный JSON / неизвестные поля / пустой текст / тело > 1 МиБ; `503` + `Retry-After` очередь полна или пул закрыт (созданная задача удаляется) |
| `GET /tasks/{id}` | `200` `{"id","status","result"?,"error"?}` | `404` |
| `DELETE /tasks/{id}` | `202` текущий снимок задачи | `404`; `409` задача не в очереди/не в работе |

Неверный метод → `405` от `ServeMux`. Ошибки — JSON `{"error":"..."}`. Лимит тела через `http.MaxBytesReader`,
`DisallowUnknownFields`. Обработчики никогда не обрабатывают задачу сами — только `svc.CreateTask` + `pool.Submit`.

### `main`
Флаги/константы: адрес `:8080`, 3 воркера, очередь 10, таймаут задачи 5 с, таймаут shutdown 10 с.
`signal.NotifyContext(SIGINT, SIGTERM)` → `srv.ListenAndServe` в горутине → по сигналу общий `shutdownCtx` с таймаутом:
`srv.Shutdown(shutdownCtx)` (перестаём принимать соединения, ждём текущие запросы), затем `pool.Shutdown(shutdownCtx)`.
Любая ошибка/таймаут логируется, код выхода 1. У `http.Server` задан `ReadHeaderTimeout`.
Демо CP1/CP2 из старого `main` убирается (покрыто тестами).

## Тесты (только требуемые и важные; без `time.Sleep`)
Синхронизация — каналами: фейковый процессор с `started`/`release` каналами и блокировкой на `ctx.Done()`;
ожидание завершения — через `pool.Shutdown(ctx)`, а не опрос с паузами.
- `api` (httptest + реальные store/pool): создание → 202 и корректное тело; невалидный/битый JSON, пустой текст, неизвестное поле → 400;
  GET существующей (completed с результатом) и несуществующей (404); асинхронность (пока процессор заблокирован — статус
  не `completed`, после release + Shutdown — `completed`); параллельные POST (уникальные id, все 202, под `-race`);
  очередь полна → 503 и задача не остаётся в сторе; DELETE работающей → `canceled`, не `completed`; DELETE задачи в очереди →
  `canceled` и процессор её не запускал; неверный метод → 405.
- `pool`: таймаут задачи → `failed`/`timeout`; Shutdown дорабатывает принятые задачи и завершает воркеров;
  Shutdown по дедлайну → `ErrShutdownTimeout`, задачи `canceled`, воркеры завершены; Submit после Shutdown → `ErrPoolClosed`
  (и 503 через HTTP).
- Существующие тесты `task`/`pool`/`service`/`analyzer` адаптируются под новые сигнатуры и остаются зелёными.
- Финал: `gofmt -l .`, `go vet ./...`, `go test ./...`, `go test -race ./...`.

## README (SIS3)
Сборка/запуск, эндпоинты с примерами curl и ответами, как API взаимодействует с пулом, отмена и таймауты,
graceful shutdown, запуск тестов.

## Оставлено исполнителю
Имена, точная структура тестов, значения констант, формулировки текстов ошибок.
