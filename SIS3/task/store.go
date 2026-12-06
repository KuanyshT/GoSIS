package task

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Store is the single owner of all task data. Every read and write of the
// map, of nextID and of the fields of stored tasks happens under mu, and
// callers only ever receive copies, so a snapshot they hold can never be
// modified by a worker while they read it.
type Store struct {
	mu     sync.RWMutex
	tasks  map[string]*Task
	nextID int
}

func NewStore() *Store {
	return &Store{
		tasks: make(map[string]*Task),
	}
}

func (s *Store) Create(input string) (*Task, error) {
	if strings.TrimSpace(input) == "" {
		return nil, ErrEmptyInput
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	now := time.Now()
	t := &Task{
		ID:        fmt.Sprintf("task-%d", s.nextID),
		Input:     input,
		Status:    StatusPending,
		CreatedAt: now,
		UpdatedAt: now,
	}
	s.tasks[t.ID] = t
	return snapshot(t), nil
}

func (s *Store) Get(id string) (*Task, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.tasks[id]
	if !ok {
		return nil, fmt.Errorf("%w: id=%q", ErrTaskNotFound, id)
	}
	return snapshot(t), nil
}

func (s *Store) All() []*Task {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]*Task, 0, len(s.tasks))
	for _, t := range s.tasks {
		result = append(result, snapshot(t))
	}
	return result
}

func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.tasks)
}

// Transition atomically moves a task from one state to another. The check
// and the write happen under the same lock, so two goroutines can never
// both see "Pending" and both claim the task.
func (s *Store) Transition(id string, from, to Status) (*Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[id]
	if !ok {
		return nil, fmt.Errorf("%w: id=%q", ErrTaskNotFound, id)
	}
	if t.Status != from {
		return nil, fmt.Errorf("%w: task %s is %s, not %s", ErrInvalidTransition, id, t.Status, from)
	}
	t.Status = to
	t.UpdatedAt = time.Now()
	return snapshot(t), nil
}

// Process проводит задачу from -> Processing -> Completed/Failed/Canceled.
// Мьютекс держится только на смене состояний, не во время p.Process.
func (s *Store) Process(ctx context.Context, id string, from Status, p Processor) (*Task, error) {
	t, err := s.Transition(id, from, StatusProcessing)
	if err != nil {
		return nil, err
	}

	result, procErr := p.Process(ctx, t.Input)

	s.mu.Lock()
	defer s.mu.Unlock()
	stored := s.tasks[id] // удаляются только pending, а задача уже Processing
	stored.UpdatedAt = time.Now()
	if procErr != nil {
		switch {
		case errors.Is(procErr, context.Canceled):
			stored.Status, stored.Error = StatusCanceled, "canceled"
		case errors.Is(procErr, context.DeadlineExceeded):
			stored.Status, stored.Error = StatusFailed, "timeout"
		default:
			stored.Status, stored.Error = StatusFailed, procErr.Error()
		}
		return snapshot(stored), fmt.Errorf("process task %s: %w", id, procErr)
	}
	stored.Status = StatusCompleted
	stored.Result = result
	return snapshot(stored), nil
}

// CancelQueued атомарно переводит Queued -> Canceled. Воркер, взяв такую
// задачу из очереди, получит ErrInvalidTransition и пропустит её.
func (s *Store) CancelQueued(id string) (*Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[id]
	if !ok {
		return nil, fmt.Errorf("%w: id=%q", ErrTaskNotFound, id)
	}
	if t.Status != StatusQueued {
		return nil, fmt.Errorf("%w: task %s is %s, not queued", ErrInvalidTransition, id, t.Status)
	}
	t.Status, t.Error, t.UpdatedAt = StatusCanceled, "canceled", time.Now()
	return snapshot(t), nil
}

// Delete удаляет только pending-задачу (нужно, чтобы отклонённый запрос
// не оставлял «сирот»). После Queued задачи не удаляются.
func (s *Store) Delete(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[id]
	if !ok {
		return fmt.Errorf("%w: id=%q", ErrTaskNotFound, id)
	}
	if t.Status != StatusPending {
		return fmt.Errorf("%w: task %s is %s, not pending", ErrInvalidTransition, id, t.Status)
	}
	delete(s.tasks, id)
	return nil
}

func snapshot(t *Task) *Task {
	c := *t
	return &c
}
