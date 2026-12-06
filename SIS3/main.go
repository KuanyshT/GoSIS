package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"textanalyzer-cp1/analyzer"
	"textanalyzer-cp1/api"
	"textanalyzer-cp1/pool"
	"textanalyzer-cp1/service"
	"textanalyzer-cp1/task"
)

const (
	workers         = 3
	queueCap        = 10
	taskTimeout     = 5 * time.Second
	shutdownTimeout = 10 * time.Second
)

func main() {
	addr := flag.String("addr", ":8080", "адрес HTTP-сервера")
	flag.Parse()
	if err := run(*addr); err != nil {
		log.Fatal(err)
	}
}

func run(addr string) error {
	store := task.NewStore()
	proc := analyzer.New()
	p, err := pool.New(store, proc, workers, queueCap, taskTimeout)
	if err != nil {
		return err
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           api.NewHandler(service.NewTaskService(store, proc), p),
		ReadHeaderTimeout: 5 * time.Second,
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()
	log.Printf("слушаю %s", addr)

	var errs []error
	select {
	case <-sigCtx.Done():
		log.Println("получен сигнал, останавливаюсь")
	case err := <-serveErr:
		errs = append(errs, err) // сервер не стартовал или упал
	}

	// Один общий дедлайн на всю остановку. Сначала HTTP (новые запросы не
	// принимаются, текущие дорабатываются), затем пул (дорабатывает очередь).
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		errs = append(errs, err)
	}
	if err := p.Shutdown(ctx); err != nil {
		errs = append(errs, err)
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	log.Println("остановлен корректно")
	return nil
}
