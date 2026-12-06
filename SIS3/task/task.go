package task

import (
	"context"
	"time"
)

type Status string

const (
	StatusPending    Status = "pending"
	StatusQueued     Status = "queued"
	StatusProcessing Status = "processing"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
	StatusCanceled   Status = "canceled"
)

func (s Status) String() string {
	return string(s)
}

type Result interface {
	Summary() string
}

type Processor interface {
	// Process обязан уважать ctx и при отмене возвращать ctx.Err().
	Process(ctx context.Context, input string) (Result, error)
}

type Task struct {
	ID        string
	Input     string
	Status    Status
	Result    Result
	Error     string // причина для failed/canceled
	CreatedAt time.Time
	UpdatedAt time.Time
}
