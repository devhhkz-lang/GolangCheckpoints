package task

import (
	"context"
	"fmt"
	"sync"
)

// Service — слой бизнес-логики: создаёт задачи, генерирует ID и обрабатывает их.
// Оба поля — интерфейсы, поэтому Service не знает ни где лежат данные,
// ни как именно считается результат (внедрение зависимостей через конструктор).
type Service struct {
	store     Store
	processor Processor
	mu        sync.Mutex // защищает выдачу ID и составные изменения состояния
	nextID    int
}

// NewService принимает Store и Processor. Сервис управляет изменениями переданного хранилища.
func NewService(store Store, processor Processor) *Service {
	return &Service{store: store, processor: processor}
}

// CreateTask проверяет вход, назначает уникальный ID и сохраняет задачу
// в статусе Pending.
func (s *Service) CreateTask(input string) (*Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.createTask(input, StatusPending)
}

// createTask вызывается под s.mu.
func (s *Service) createTask(input string, status Status) (*Task, error) {
	t, err := NewTask(fmt.Sprintf("task-%d", s.nextID+1), input)
	if err != nil {
		return nil, err
	}
	t.Status = status
	if err := s.store.Create(t); err != nil {
		return nil, err
	}
	// Счётчик растёт только после успешного сохранения:
	// неудачные попытки не «сжигают» номера.
	s.nextID++
	return t, nil
}

// GetTask возвращает текущее состояние задачи.
func (s *Service) GetTask(id string) (*Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.store.Get(id)
}

// ListTasks возвращает все задачи.
func (s *Service) ListTasks() []*Task {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.store.List()
}

// ProcessTask проводит задачу по жизненному циклу:
// Pending -> Processing -> Completed (или Failed, если обработка не удалась).
// Статус Processing сохраняется в хранилище до начала обработки,
// чтобы состояние отражало реальный ход работы.
// Повторная обработка уже обработанной задачи вернёт ошибку перехода.
func (s *Service) ProcessTask(id string) (*Task, error) {
	return s.processTask(context.Background(), id, StatusPending)
}

func (s *Service) processTask(ctx context.Context, id string, from Status) (*Task, error) {
	t, err := s.startTask(id, from)
	if err != nil {
		return nil, err
	}

	// Обработчики работают параллельно, пока блокировки свободны.
	result, procErr := s.analyze(ctx, t.Input)

	s.mu.Lock()
	defer s.mu.Unlock()
	// Учитываем отмену вплоть до принятия решения о финальном статусе.
	if err := ctx.Err(); err != nil {
		procErr = err
	}
	if procErr != nil {
		if err := t.Fail(); err != nil {
			return nil, err
		}
		t.Failure = procErr.Error()
	} else if err := t.Complete(result); err != nil {
		return nil, err
	}

	if err := s.store.Update(t); err != nil {
		return nil, err
	}
	if procErr != nil {
		return t, fmt.Errorf("process task %q: %w", id, procErr)
	}
	return t, nil
}

func (s *Service) analyze(ctx context.Context, input string) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}

	if processor, ok := s.processor.(ContextProcessor); ok {
		return processor.ProcessContext(ctx, input)
	}
	return s.processor.Process(input)
}

func (s *Service) startTask(id string, from Status) (*Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, err := s.store.Get(id)
	if err != nil {
		return nil, err
	}
	if t.Status != from {
		return nil, fmt.Errorf("process task %q: %w", id, &TransitionError{From: t.Status, To: StatusProcessing})
	}
	if err := t.Start(); err != nil {
		return nil, err
	}
	if err := s.store.Update(t); err != nil {
		return nil, err
	}
	return t, nil
}
