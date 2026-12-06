package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"textanalyzer-cp1/analyzer"
	"textanalyzer-cp1/pool"
	"textanalyzer-cp1/service"
	"textanalyzer-cp1/task"
)

// gate сообщает о старте задачи и держит её до release или отмены ctx.
type gate struct {
	started chan string
	release chan struct{}
	calls   atomic.Int32
}

func newGate() *gate {
	return &gate{started: make(chan string, 100), release: make(chan struct{})}
}

func (g *gate) Process(ctx context.Context, in string) (task.Result, error) {
	g.calls.Add(1)
	g.started <- in
	select {
	case <-g.release:
		return analyzer.New().Process(ctx, in)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (g *gate) waitStarted(t *testing.T, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-g.started:
		case <-time.After(2 * time.Second):
			t.Fatalf("started %d of %d tasks", i, n)
		}
	}
}

type env struct {
	h     http.Handler
	store *task.Store
	pool  *pool.Pool
}

func newEnv(t *testing.T, proc task.Processor, workers, queueCap int) *env {
	t.Helper()
	store := task.NewStore()
	p, err := pool.New(store, proc, workers, queueCap, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	e := &env{h: NewHandler(service.NewTaskService(store, proc), p), store: store, pool: p}
	t.Cleanup(func() { e.shutdown(t) })
	return e
}

// shutdown дожидается обработки всех принятых задач (без time.Sleep).
func (e *env) shutdown(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = e.pool.Shutdown(ctx)
}

func (e *env) do(method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	e.h.ServeHTTP(rec, req)
	return rec
}

func body(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
		t.Fatalf("тело ответа не JSON: %q (%v)", rec.Body.String(), err)
	}
	return m
}

func create(t *testing.T, e *env, text string) string {
	t.Helper()
	rec := e.do("POST", "/tasks", `{"text":"`+text+`"}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST status = %d, want 202 (%s)", rec.Code, rec.Body)
	}
	return body(t, rec)["id"].(string)
}

func TestCreateTask(t *testing.T) {
	e := newEnv(t, analyzer.New(), 2, 5)
	rec := e.do("POST", "/tasks", `{"text":"Hello Go world"}`)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	m := body(t, rec)
	if m["id"] == "" || m["status"] != "queued" {
		t.Errorf("body = %v, want non-empty id and status queued", m)
	}
}

func TestCreateInvalidInput(t *testing.T) {
	e := newEnv(t, analyzer.New(), 2, 5)
	tests := map[string]string{
		"битый JSON":        `{"text":`,
		"пустое тело":       ``,
		"пустой текст":      `{"text":""}`,
		"только пробелы":    `{"text":"   "}`,
		"неизвестное поле":  `{"text":"a","extra":1}`,
		"два JSON подряд":   `{"text":"a"}{"text":"b"}`,
		"тело больше 1 МиБ": `{"text":"` + strings.Repeat("a", 1<<20+10) + `"}`,
	}
	for name, in := range tests {
		t.Run(name, func(t *testing.T) {
			rec := e.do("POST", "/tasks", in)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", rec.Code)
			}
			if body(t, rec)["error"] == nil {
				t.Error("в ответе нет поля error")
			}
		})
	}
	if n := e.store.Len(); n != 0 {
		t.Errorf("в сторе %d задач, want 0 (невалидный ввод не создаёт задачу)", n)
	}
}

func TestGetTask(t *testing.T) {
	e := newEnv(t, analyzer.New(), 2, 5)
	id := create(t, e, "Hello Go world")
	e.shutdown(t)

	rec := e.do("GET", "/tasks/"+id, "")
	m := body(t, rec)
	res, _ := m["result"].(map[string]any)
	if rec.Code != http.StatusOK || m["id"] != id || m["status"] != "completed" || res["words"] != float64(3) {
		t.Errorf("status=%d body=%v, want 200 completed with words=3", rec.Code, m)
	}
}

func TestGetMissing(t *testing.T) {
	e := newEnv(t, analyzer.New(), 2, 5)
	rec := e.do("GET", "/tasks/nope", "")
	if rec.Code != http.StatusNotFound || body(t, rec)["error"] == nil {
		t.Errorf("status=%d body=%s, want 404 with error", rec.Code, rec.Body)
	}
}

func TestAsyncProcessing(t *testing.T) {
	g := newGate()
	e := newEnv(t, g, 2, 5)
	id := create(t, e, "slow task")
	g.waitStarted(t, 1)

	if st := body(t, e.do("GET", "/tasks/"+id, ""))["status"]; st != "processing" {
		t.Errorf("пока процессор держит задачу status = %v, want processing", st)
	}
	close(g.release)
	e.shutdown(t)
	if st := body(t, e.do("GET", "/tasks/"+id, ""))["status"]; st != "completed" {
		t.Errorf("после обработки status = %v, want completed", st)
	}
}

func TestConcurrentCreate(t *testing.T) {
	e := newEnv(t, analyzer.New(), 4, 50)
	const n = 50
	var (
		mu  sync.Mutex
		ids = map[string]bool{}
		wg  sync.WaitGroup
	)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := e.do("POST", "/tasks", `{"text":"parallel request"}`)
			if rec.Code != http.StatusAccepted {
				t.Errorf("status = %d, want 202", rec.Code)
				return
			}
			mu.Lock()
			ids[body(t, rec)["id"].(string)] = true
			mu.Unlock()
		}()
	}
	wg.Wait()
	e.shutdown(t)

	if len(ids) != n {
		t.Fatalf("уникальных id = %d, want %d", len(ids), n)
	}
	for id := range ids {
		if st := body(t, e.do("GET", "/tasks/"+id, ""))["status"]; st != "completed" {
			t.Errorf("%s status = %v, want completed", id, st)
		}
	}
}

func TestQueueFull(t *testing.T) {
	g := newGate()
	e := newEnv(t, g, 2, 1)
	create(t, e, "one")
	create(t, e, "two")
	g.waitStarted(t, 2)   // воркеры заняты
	create(t, e, "three") // заполняет очередь

	rec := e.do("POST", "/tasks", `{"text":"four"}`)
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
		t.Errorf("status=%d Retry-After=%q, want 503 with Retry-After", rec.Code, rec.Header().Get("Retry-After"))
	}
	if n := e.store.Len(); n != 3 {
		t.Errorf("в сторе %d задач, want 3 (отклонённая не остаётся)", n)
	}
	close(g.release)
}

func TestCancelViaHTTP(t *testing.T) {
	g := newGate()
	e := newEnv(t, g, 2, 5)
	a, b := create(t, e, "a"), create(t, e, "b")
	g.waitStarted(t, 2)
	c := create(t, e, "c") // в очереди

	// Сначала очередь, пока воркеры заняты, иначе воркер успеет взять c.
	rec := e.do("DELETE", "/tasks/"+c, "")
	if rec.Code != http.StatusAccepted || body(t, rec)["status"] != "canceled" {
		t.Errorf("DELETE queued: status=%d body=%s, want 202 canceled", rec.Code, rec.Body)
	}
	if rec := e.do("DELETE", "/tasks/"+c, ""); rec.Code != http.StatusConflict {
		t.Errorf("повторный DELETE = %d, want 409", rec.Code)
	}
	if rec := e.do("DELETE", "/tasks/"+a, ""); rec.Code != http.StatusAccepted {
		t.Errorf("DELETE running = %d, want 202", rec.Code)
	}
	if rec := e.do("DELETE", "/tasks/nope", ""); rec.Code != http.StatusNotFound {
		t.Errorf("DELETE missing = %d, want 404", rec.Code)
	}

	close(g.release)
	e.shutdown(t)
	want := map[string]string{a: "canceled", b: "completed", c: "canceled"}
	for id, st := range want {
		if got := body(t, e.do("GET", "/tasks/"+id, ""))["status"]; got != st {
			t.Errorf("%s status = %v, want %s", id, got, st)
		}
	}
	if rec := e.do("DELETE", "/tasks/"+b, ""); rec.Code != http.StatusConflict {
		t.Errorf("DELETE completed = %d, want 409", rec.Code)
	}
	if got := body(t, e.do("GET", "/tasks/"+b, ""))["status"]; got != "completed" {
		t.Errorf("DELETE испортил completed: %v", got)
	}
	if n := g.calls.Load(); n != 2 {
		t.Errorf("процессор вызван %d раз, want 2 (отменённая из очереди не запускалась)", n)
	}
}

func TestMethodNotAllowed(t *testing.T) {
	e := newEnv(t, analyzer.New(), 2, 5)
	if rec := e.do("PUT", "/tasks", ""); rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("PUT /tasks = %d, want 405", rec.Code)
	}
}

func TestCreateAfterShutdown(t *testing.T) {
	e := newEnv(t, analyzer.New(), 2, 5)
	e.shutdown(t)

	rec := e.do("POST", "/tasks", `{"text":"too late"}`)
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", rec.Code)
	}
	if n := e.store.Len(); n != 0 {
		t.Errorf("в сторе %d задач, want 0", n)
	}
}
