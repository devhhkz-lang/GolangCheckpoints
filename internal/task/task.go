// Package task содержит модель задачи анализа текста: входные данные,
// жизненный цикл, результат, ошибки и интерфейсы хранилища и обработчика.
package task

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// Status — состояние задачи в её жизненном цикле.
// Отдельный тип на базе string: компилятор не даст подставить
// вместо статуса произвольную строку.
type Status string

const (
	StatusPending    Status = "pending"
	StatusQueued     Status = "queued"
	StatusProcessing Status = "processing"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
)

// allowedTransitions — таблица допустимых переходов между статусами.
// Ключ — текущий статус, значение — статусы, в которые можно перейти.
// У Completed и Failed записей нет: это финальные состояния.
// Правила хранятся как данные, поэтому менять их проще, чем цепочку if/else.
var allowedTransitions = map[Status][]Status{
	StatusPending:    {StatusQueued, StatusProcessing},
	StatusQueued:     {StatusProcessing},
	StatusProcessing: {StatusCompleted, StatusFailed},
}

// Result — результат анализа текста.
// В структуре только значения (без указателей, срезов и map), поэтому
// при копировании задачи результат копируется целиком и не делится
// памятью с оригиналом.
type Result struct {
	Words       int // количество слов
	Runes       int // количество символов (рун), включая пробелы
	UniqueWords int // количество уникальных слов без учёта регистра
}

// Task — единица работы: анализ одного текста.
type Task struct {
	ID      string
	Input   string // исходный текст
	Status  Status
	Result  Result // заполняется после успешной обработки
	Failure string // сообщение об ошибке обработки
}

// ValidateInput проверяет входной текст: пустой текст или текст из одних
// пробельных символов анализировать бессмысленно.
func ValidateInput(input string) error {
	if strings.TrimSpace(input) == "" {
		return ErrEmptyInput
	}
	return nil
}

// NewTask — конструктор: проверяет вход и создаёт задачу в статусе Pending.
// Возвращает указатель, потому что задача изменяемая: её методы меняют поля.
func NewTask(id, input string) (*Task, error) {
	if err := ValidateInput(input); err != nil {
		return nil, err
	}
	return &Task{ID: id, Input: input, Status: StatusPending}, nil
}

// CanTransitionTo проверяет, разрешён ли переход в статус to.
// Если ключа нет в map (например, Completed), вернётся nil-срез,
// цикл по нему не выполнится, и паники не будет.
func (t *Task) CanTransitionTo(to Status) bool {
	for _, allowed := range allowedTransitions[t.Status] {
		if allowed == to {
			return true
		}
	}
	return false
}

// transition — единая точка смены статуса: правила переходов проверяются
// ровно в одном месте. Receiver указательный: метод меняет поле Status,
// при receiver-значении изменилась бы только копия.
func (t *Task) transition(to Status) error {
	if !t.CanTransitionTo(to) {
		return &TransitionError{From: t.Status, To: to}
	}
	t.Status = to
	return nil
}

// Start переводит задачу из Pending или Queued в Processing.
func (t *Task) Start() error {
	return t.transition(StatusProcessing)
}

// Complete переводит задачу из Processing в Completed и сохраняет результат.
// Результат пишем только после успешной смены статуса,
// поэтому при ошибке задача остаётся нетронутой.
func (t *Task) Complete(result Result) error {
	if err := t.transition(StatusCompleted); err != nil {
		return err
	}
	t.Result = result
	return nil
}

// Fail переводит задачу из Processing в Failed.
func (t *Task) Fail() error {
	return t.transition(StatusFailed)
}

// String реализует fmt.Stringer: fmt.Println(task) выведет читаемую строку.
func (t *Task) String() string {
	return fmt.Sprintf("[%s] %s", t.ID, t.Status)
}

// Sentinel-ошибки — заранее объявленные значения. Их проверяют через
// errors.Is(err, task.ErrNotFound), а не по тексту сообщения.
var (
	ErrNotFound          = errors.New("task not found")
	ErrAlreadyExists     = errors.New("task already exists")
	ErrEmptyInput        = errors.New("task input must not be empty")
	ErrInvalidTransition = errors.New("invalid status transition")
	ErrNilTask           = errors.New("task is nil")
)

// TransitionError — собственный тип ошибки с данными: из какого статуса
// и в какой пытались перейти. Данные достаются через errors.As.
type TransitionError struct {
	From Status
	To   Status
}

// Error реализует интерфейс error.
func (e *TransitionError) Error() string {
	return fmt.Sprintf("cannot move task from %q to %q", e.From, e.To)
}

// Unwrap связывает TransitionError с ErrInvalidTransition:
// errors.Is(err, ErrInvalidTransition) вернёт true.
func (e *TransitionError) Unwrap() error {
	return ErrInvalidTransition
}

// Processor — интерфейс обработчика: превращает входной текст в результат.
// При использовании с пулом Process должен поддерживать параллельные вызовы.
// Сервис зависит от интерфейса, а не от конкретного анализатора, поэтому
// логику обработки можно заменить (другая предметная область) или подставить
// подделку в тестах, например обработчик, который всегда возвращает ошибку.
type Processor interface {
	Process(input string) (Result, error)
}

// ContextProcessor позволяет воркеру отменить выполняющийся анализ.
type ContextProcessor interface {
	Processor
	ProcessContext(ctx context.Context, input string) (Result, error)
}

// Store — интерфейс хранилища задач. Хранилище можно заменить
// (потокобезопасное, база данных) без правки Service.
type Store interface {
	// Create сохраняет новую задачу (ErrAlreadyExists, если ID занят).
	Create(t *Task) error
	// Get возвращает задачу по ID (ErrNotFound, если её нет).
	Get(id string) (*Task, error)
	// Update перезаписывает существующую задачу (ErrNotFound, если её нет).
	Update(t *Task) error
	// List возвращает все задачи в порядке создания.
	List() []*Task
}
