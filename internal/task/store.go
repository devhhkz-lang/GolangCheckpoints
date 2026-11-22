package task

import (
	"fmt"
	"sync"
)

// Проверка на этапе компиляции, что *MemoryStore реализует Store.
var _ Store = (*MemoryStore)(nil)

// MemoryStore — хранилище задач в оперативной памяти.
//   - map даёт поиск по ID за O(1);
//   - срез order помнит порядок создания, потому что обход map в Go
//     идёт в случайном порядке, а List() должен быть предсказуемым.
//
// Мьютекс защищает map, порядок задач и копирование сохранённых значений.
type MemoryStore struct {
	mu    sync.RWMutex
	tasks map[string]*Task
	order []string
}

// NewMemoryStore создаёт пустое хранилище. Map нужно создавать через make:
// запись в nil-map вызывает панику. Срез order можно оставить nil,
// потому что append с nil-срезом работает.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{tasks: make(map[string]*Task)}
}

// Create сохраняет КОПИЮ задачи. Если бы мы сохранили переданный указатель,
// внешний код мог бы менять данные хранилища в обход его методов, и разные
// задачи могли бы случайно влиять друг на друга.
// Копия `cp := *t` поверхностная, но в Task только строки, Status и Result
// (одни значения), поэтому её достаточно.
func (m *MemoryStore) Create(t *Task) error {
	if t == nil {
		return ErrNilTask
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	// «comma ok»: второе значение показывает, был ли ключ в map.
	if _, exists := m.tasks[t.ID]; exists {
		// %w добавляет контекст, но сохраняет возможность errors.Is.
		return fmt.Errorf("create task %q: %w", t.ID, ErrAlreadyExists)
	}
	cp := *t
	m.tasks[t.ID] = &cp
	m.order = append(m.order, t.ID)
	return nil
}

// Get возвращает копию задачи. Чтобы сохранить изменения, нужно вызвать Update.
func (m *MemoryStore) Get(id string) (*Task, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	stored, ok := m.tasks[id]
	if !ok {
		return nil, fmt.Errorf("get task %q: %w", id, ErrNotFound)
	}
	cp := *stored
	return &cp, nil
}

// Update заменяет сохранённую задачу новой версией (тоже копией).
// Порядок в order не трогаем: ID прежний, позиция в списке сохраняется.
func (m *MemoryStore) Update(t *Task) error {
	if t == nil {
		return ErrNilTask
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.tasks[t.ID]; !ok {
		return fmt.Errorf("update task %q: %w", t.ID, ErrNotFound)
	}
	cp := *t
	m.tasks[t.ID] = &cp
	return nil
}

// List возвращает копии всех задач в порядке создания.
// Ёмкость len(m.order) известна заранее, поэтому append не перевыделяет память.
func (m *MemoryStore) List() []*Task {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]*Task, 0, len(m.order))
	for _, id := range m.order {
		cp := *m.tasks[id]
		result = append(result, &cp)
	}
	return result
}
