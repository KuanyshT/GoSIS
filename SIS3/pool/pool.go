// Package pool processes tasks asynchronously with a fixed number of
// worker goroutines reading task IDs from a bounded channel.
package pool

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"textanalyzer-cp1/task"
)

var (
	ErrQueueFull       = errors.New("pool: queue is full")
	ErrPoolClosed      = errors.New("pool: shut down, not accepting tasks")
	ErrInvalidConfig   = errors.New("pool: need at least 2 workers, queue capacity >= 1 and task timeout > 0")
	ErrShutdownTimeout = errors.New("pool: shutdown deadline exceeded")
)

type Pool struct {
	store *task.Store
	proc  task.Processor
	queue chan string // owned by Pool: only Submit sends, only Shutdown closes
	wg    sync.WaitGroup

	taskTimeout time.Duration
	baseCtx     context.Context // принадлежит пулу, не зависит от HTTP-запросов
	cancelBase  context.CancelFunc

	runMu   sync.Mutex                    // guards running
	running map[string]context.CancelFunc // cancel задач, взятых воркерами

	mu     sync.Mutex // guards closed and every send/close on queue
	closed bool
}

// New creates the pool and starts its workers immediately.
func New(store *task.Store, proc task.Processor, workers, queueCap int, taskTimeout time.Duration) (*Pool, error) {
	if workers < 2 || queueCap < 1 || taskTimeout <= 0 {
		return nil, fmt.Errorf("%w: workers=%d, queueCap=%d, taskTimeout=%v", ErrInvalidConfig, workers, queueCap, taskTimeout)
	}
	base, cancel := context.WithCancel(context.Background())
	p := &Pool{
		store: store, proc: proc, queue: make(chan string, queueCap),
		taskTimeout: taskTimeout, baseCtx: base, cancelBase: cancel,
		running: make(map[string]context.CancelFunc),
	}
	p.wg.Add(workers)
	for i := 0; i < workers; i++ {
		go p.worker()
	}
	return p, nil
}

// worker keeps taking task IDs until the queue is closed and drained.
func (p *Pool) worker() {
	defer p.wg.Done()
	for id := range p.queue {
		// Errors are already recorded on the task (status Failed); a
		// Queued->Processing failure cannot happen because only Submit
		// puts IDs in the queue, right after marking them Queued.
		ctx, cancel := context.WithTimeout(p.baseCtx, p.taskTimeout)
		// Регистрируем до Process, чтобы Cancel не пропустил задачу в работе.
		p.runMu.Lock()
		p.running[id] = cancel
		p.runMu.Unlock()

		_, _ = p.store.Process(ctx, id, task.StatusQueued, p.proc)

		p.runMu.Lock()
		delete(p.running, id)
		p.runMu.Unlock()
		cancel()
	}
}

// Submit marks a Pending task as Queued and puts it in the queue without
// waiting for it to be processed. It never blocks: a full queue returns
// ErrQueueFull and the task goes back to Pending.
func (p *Pool) Submit(id string) error {
	// Holding mu across the closed check and the send means Shutdown cannot
	// close the channel in between, so "send on closed channel" is impossible.
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrPoolClosed
	}
	if _, err := p.store.Transition(id, task.StatusPending, task.StatusQueued); err != nil {
		return err
	}
	select {
	case p.queue <- id:
		return nil
	default:
		// The ID never entered the queue, so no worker can touch it; undo.
		_, _ = p.store.Transition(id, task.StatusQueued, task.StatusPending)
		return ErrQueueFull
	}
}

// Cancel отменяет задачу: из очереди — сразу (Queued -> Canceled), из
// работы — через её контекст (задача завершится как canceled).
func (p *Pool) Cancel(id string) (*task.Task, error) {
	t, err := p.store.CancelQueued(id)
	if err == nil || !errors.Is(err, task.ErrInvalidTransition) {
		return t, err
	}
	p.runMu.Lock()
	cancel, ok := p.running[id]
	p.runMu.Unlock()
	if !ok {
		return nil, err // pending или уже завершена
	}
	cancel()
	return p.store.Get(id)
}

// Shutdown перестаёт принимать задачи и ждёт воркеров. Принятые задачи
// дорабатываются; если ctx истёк раньше, все задачи отменяются, и после
// выхода воркеров возвращается ErrShutdownTimeout. Безопасен при повторе.
func (p *Pool) Shutdown(ctx context.Context) error {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.queue)
	}
	p.mu.Unlock()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		p.cancelBase()
		return nil
	case <-ctx.Done():
		p.cancelBase() // задачи в работе и в очереди завершатся как canceled
		<-done
		return fmt.Errorf("%w: %w", ErrShutdownTimeout, ctx.Err())
	}
}
