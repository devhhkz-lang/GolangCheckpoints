package task

import (
	"errors"
	"fmt"
	"sync"
)

var (
	ErrQueueFull   = errors.New("task queue is full")
	ErrPoolStopped = errors.New("worker pool has stopped")
)

// WorkerPool запускает фиксированное число воркеров для одного сервиса.
type WorkerPool struct {
	service     *Service
	queue       chan string
	workers     sync.WaitGroup
	stopped     bool  // защищено service.mu
	workerError error // защищено service.mu
}

func NewWorkerPool(service *Service, workers, capacity int) (*WorkerPool, error) {
	if service == nil || workers < 2 || capacity < 1 {
		return nil, errors.New("worker pool requires a service, at least two workers and positive queue capacity")
	}
	p := &WorkerPool{service: service, queue: make(chan string, capacity)}
	p.workers.Add(workers)
	for i := 0; i < workers; i++ {
		go p.work()
	}
	return p, nil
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
		processed, err := p.service.processTask(id, StatusQueued)
		// Ошибка обработчика уже сохранена в самой задаче. Ошибку запуска
		// или сохранения возвращаем из Shutdown после завершения очереди.
		if err != nil && processed == nil {
			p.service.mu.Lock()
			p.workerError = errors.Join(p.workerError, fmt.Errorf("worker task %q: %w", id, err))
			p.service.mu.Unlock()
		}
	}
}

// Shutdown прекращает приём задач и ждёт окончания всей принятой работы.
func (p *WorkerPool) Shutdown() error {
	p.service.mu.Lock()
	if !p.stopped {
		p.stopped = true
		close(p.queue)
	}
	p.service.mu.Unlock()

	p.workers.Wait()
	return p.workerError
}
