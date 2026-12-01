package task

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	ErrQueueFull   = errors.New("task queue is full")
	ErrPoolStopped = errors.New("worker pool has stopped")
)

const defaultTaskTimeout = 5 * time.Second

// WorkerPool запускает фиксированное число воркеров для одного сервиса.
type WorkerPool struct {
	service     *Service
	context     context.Context
	taskTimeout time.Duration
	queue       chan string
	done        chan struct{}
	workers     sync.WaitGroup
	stopped     bool  // защищено service.mu
	workerError error // защищено service.mu
}

func NewWorkerPool(service *Service, workers, capacity int) (*WorkerPool, error) {
	return NewWorkerPoolWithContext(context.Background(), service, workers, capacity, defaultTaskTimeout)
}

// NewWorkerPoolWithContext задаёт родительский контекст пула и таймаут анализа каждой задачи.
// Таймаут начинается, когда воркер забирает ID из очереди.
func NewWorkerPoolWithContext(ctx context.Context, service *Service, workers, capacity int, taskTimeout time.Duration) (*WorkerPool, error) {
	if ctx == nil || taskTimeout <= 0 {
		return nil, errors.New("worker pool requires a context and positive task timeout")
	}
	if service == nil || workers < 2 || capacity < 1 {
		return nil, errors.New("worker pool requires a service, at least two workers and positive queue capacity")
	}
	p := &WorkerPool{
		service:     service,
		context:     ctx,
		taskTimeout: taskTimeout,
		queue:       make(chan string, capacity),
		done:        make(chan struct{}),
	}
	p.workers.Add(workers)
	for i := 0; i < workers; i++ {
		go p.work()
	}
	return p, nil
}

// CreateAndSubmit сохраняет только те задачи, которые пул может принять.
func (p *WorkerPool) CreateAndSubmit(input string) (*Task, error) {
	s := p.service
	s.mu.Lock()
	defer s.mu.Unlock()

	if p.stopped {
		return nil, ErrPoolStopped
	}
	if len(p.queue) == cap(p.queue) {
		return nil, ErrQueueFull
	}
	t, err := s.createTask(input, StatusQueued)
	if err != nil {
		return nil, err
	}
	// Другие отправители и Shutdown ждут s.mu. Воркеры могут только освободить место.
	p.queue <- t.ID
	return t, nil
}

func (p *WorkerPool) Submit(id string) error {
	s := p.service
	s.mu.Lock()
	defer s.mu.Unlock()

	if p.stopped {
		return ErrPoolStopped
	}
	t, err := s.store.Get(id)
	if err != nil {
		return err
	}
	if err := t.transition(StatusQueued); err != nil {
		return fmt.Errorf("submit task %q: %w", id, err)
	}
	// Остальные отправители ждут мьютекс. Воркеры могут только освободить место.
	if len(p.queue) == cap(p.queue) {
		return ErrQueueFull
	}
	if err := s.store.Update(t); err != nil {
		return err
	}
	p.queue <- id
	return nil
}

func (p *WorkerPool) work() {
	defer p.workers.Done()
	for id := range p.queue {
		ctx, cancel := context.WithTimeout(p.context, p.taskTimeout)
		processed, err := p.service.processTask(ctx, id, StatusQueued)
		cancel()
		// Ошибка обработчика уже сохранена в самой задаче. Ошибку запуска
		// или сохранения возвращаем из Shutdown после завершения очереди.
		if err != nil && processed == nil {
			p.service.mu.Lock()
			p.workerError = errors.Join(p.workerError, fmt.Errorf("worker task %q: %w", id, err))
			p.service.mu.Unlock()
		}
	}
}

// StopAccepting закрывает очередь. Воркеры продолжают обрабатывать принятые задачи.
func (p *WorkerPool) StopAccepting() {
	p.service.mu.Lock()
	defer p.service.mu.Unlock()
	if p.stopped {
		return
	}
	p.stopped = true
	close(p.queue)

	go func() {
		p.workers.Wait()
		close(p.done)
	}()
}

// Wait ждёт выхода воркеров или отмены ожидания.
func (p *WorkerPool) Wait(ctx context.Context) error {
	select {
	case <-p.done:
		return p.workerError
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown прекращает приём задач и ждёт окончания всей принятой работы.
func (p *WorkerPool) Shutdown() error {
	p.StopAccepting()
	return p.Wait(context.Background())
}
