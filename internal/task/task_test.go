package task

import (
	"errors"
	"testing"
)

// failingProcessor — подделка интерфейса Processor: всегда возвращает ошибку.
// Нужна, чтобы проверить путь Failed, который реальный анализатор
// после валидации на входе почти не вызывает.
type failingProcessor struct{}

func (failingProcessor) Process(string) (Result, error) {
	return Result{}, errors.New("boom")
}

func newService() *Service {
	return NewService(NewMemoryStore(), TextAnalyzer{})
}

// Table-driven тест: случаи описаны таблицей, проверка одна для всех строк.
func TestTransitions(t *testing.T) {
	tests := []struct {
		name   string
		from   Status
		to     Status
		wantOK bool
	}{
		{"pending -> processing", StatusPending, StatusProcessing, true},
		{"processing -> completed", StatusProcessing, StatusCompleted, true},
		{"processing -> failed", StatusProcessing, StatusFailed, true},
		{"pending -> completed запрещён", StatusPending, StatusCompleted, false},
		{"completed -> processing запрещён", StatusCompleted, StatusProcessing, false},
		{"failed -> processing запрещён", StatusFailed, StatusProcessing, false},
		{"processing -> pending запрещён", StatusProcessing, StatusPending, false},
	}

	for _, tt := range tests {
		// t.Run создаёт подтест: в отчёте видно, какая строка таблицы упала.
		t.Run(tt.name, func(t *testing.T) {
			task := &Task{ID: "1", Input: "x", Status: tt.from}
			err := task.transition(tt.to)

			if tt.wantOK {
				if err != nil || task.Status != tt.to {
					t.Fatalf("err=%v статус=%q, ожидали %q", err, task.Status, tt.to)
				}
				return
			}
			if !errors.Is(err, ErrInvalidTransition) {
				t.Fatalf("ожидали ErrInvalidTransition, получили %v", err)
			}
			if task.Status != tt.from {
				t.Errorf("статус изменился на %q при запрещённом переходе", task.Status)
			}
		})
	}
}

// Корректность результата: проверяем конкретные числа, а не просто «нет ошибки».
func TestTextAnalyzer(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  Result
	}{
		{"пример из задания", "Hello Go world", Result{Words: 3, Runes: 14, UniqueWords: 3}},
		{"регистр не важен", "Go go GO", Result{Words: 3, Runes: 8, UniqueWords: 1}},
		{"знаки препинания", "Hello, hello!", Result{Words: 2, Runes: 13, UniqueWords: 1}},
		{"лишние пробелы", "  spaced   out  ", Result{Words: 2, Runes: 16, UniqueWords: 2}},
		{"кириллица считается рунами", "Привет, мир!", Result{Words: 2, Runes: 12, UniqueWords: 2}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := TextAnalyzer{}.Process(tt.input)
			if err != nil {
				t.Fatalf("неожиданная ошибка: %v", err)
			}
			if got != tt.want {
				t.Errorf("получили %+v, ожидали %+v", got, tt.want)
			}
		})
	}
}

func TestInvalidInput(t *testing.T) {
	for _, input := range []string{"", "   ", "\t\n"} {
		if err := ValidateInput(input); !errors.Is(err, ErrEmptyInput) {
			t.Errorf("ValidateInput(%q): ожидали ErrEmptyInput, получили %v", input, err)
		}
		if _, err := NewTask("1", input); !errors.Is(err, ErrEmptyInput) {
			t.Errorf("NewTask(%q): ожидали ErrEmptyInput, получили %v", input, err)
		}
		if _, err := (TextAnalyzer{}).Process(input); !errors.Is(err, ErrEmptyInput) {
			t.Errorf("Process(%q): ожидали ErrEmptyInput, получили %v", input, err)
		}
	}
}

func TestMemoryStore(t *testing.T) {
	s := NewMemoryStore()
	a, _ := NewTask("a", "first")
	b, _ := NewTask("b", "second")

	t.Run("create и порядок list", func(t *testing.T) {
		// Создаём не по алфавиту, чтобы проверить сохранение порядка.
		_ = s.Create(b)
		_ = s.Create(a)
		list := s.List()
		if len(list) != 2 || list[0].ID != "b" || list[1].ID != "a" {
			t.Fatalf("неожиданный порядок: %v", list)
		}
	})

	t.Run("дубликат", func(t *testing.T) {
		if err := s.Create(a); !errors.Is(err, ErrAlreadyExists) {
			t.Errorf("ожидали ErrAlreadyExists, получили %v", err)
		}
	})

	t.Run("not found и nil", func(t *testing.T) {
		if _, err := s.Get("nope"); !errors.Is(err, ErrNotFound) {
			t.Errorf("Get: %v", err)
		}
		ghost, _ := NewTask("nope", "x")
		if err := s.Update(ghost); !errors.Is(err, ErrNotFound) {
			t.Errorf("Update: %v", err)
		}
		if err := s.Create(nil); !errors.Is(err, ErrNilTask) {
			t.Errorf("Create(nil): %v", err)
		}
	})

	t.Run("хранилище отдаёт копии", func(t *testing.T) {
		got, _ := s.Get("a")
		got.Input = "изменено снаружи"
		again, _ := s.Get("a")
		if again.Input != "first" {
			t.Errorf("хранилище изменилось без Update: %q", again.Input)
		}

		// После Update изменение должно сохраниться.
		_ = got.Start()
		if err := s.Update(got); err != nil {
			t.Fatal(err)
		}
		again, _ = s.Get("a")
		if again.Status != StatusProcessing {
			t.Errorf("статус = %q, ожидали processing", again.Status)
		}
	})
}

func TestCreateAndGetTask(t *testing.T) {
	svc := newService()

	created, err := svc.CreateTask("Hello Go world")
	if err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if created.ID == "" || created.Input != "Hello Go world" || created.Status != StatusPending {
		t.Fatalf("неожиданная задача: %+v", created)
	}

	got, err := svc.GetTask(created.ID)
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if *got != *created {
		t.Errorf("получили %+v, ожидали %+v", got, created)
	}
}

func TestCreateInvalidTask(t *testing.T) {
	svc := newService()

	if _, err := svc.CreateTask("   "); !errors.Is(err, ErrEmptyInput) {
		t.Errorf("ожидали ErrEmptyInput, получили %v", err)
	}
	// Отклонённая задача не должна попасть в хранилище.
	if n := len(svc.ListTasks()); n != 0 {
		t.Errorf("в хранилище %d задач, ожидали 0", n)
	}
}

func TestGetNonexistentTask(t *testing.T) {
	svc := newService()

	if _, err := svc.GetTask("task-999"); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetTask: ожидали ErrNotFound, получили %v", err)
	}
	if _, err := svc.ProcessTask("task-999"); !errors.Is(err, ErrNotFound) {
		t.Errorf("ProcessTask: ожидали ErrNotFound, получили %v", err)
	}
}

func TestProcessTask(t *testing.T) {
	svc := newService()
	created, _ := svc.CreateTask("Hello Go world")

	processed, err := svc.ProcessTask(created.ID)
	if err != nil {
		t.Fatalf("ProcessTask: %v", err)
	}

	want := Result{Words: 3, Runes: 14, UniqueWords: 3}
	if processed.Status != StatusCompleted || processed.Result != want {
		t.Fatalf("статус=%q результат=%+v", processed.Status, processed.Result)
	}

	// Состояние и результат должны быть сохранены в хранилище.
	stored, _ := svc.GetTask(created.ID)
	if stored.Status != StatusCompleted || stored.Result != want {
		t.Errorf("в хранилище статус=%q результат=%+v", stored.Status, stored.Result)
	}
}

func TestProcessTaskTwice(t *testing.T) {
	svc := newService()
	created, _ := svc.CreateTask("Hello Go world")
	_, _ = svc.ProcessTask(created.ID)

	_, err := svc.ProcessTask(created.ID)
	if !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("ожидали ErrInvalidTransition, получили %v", err)
	}

	// errors.As достаёт конкретный тип ошибки с данными о переходе.
	var te *TransitionError
	if !errors.As(err, &te) || te.From != StatusCompleted || te.To != StatusProcessing {
		t.Fatalf("неожиданная ошибка: %v", err)
	}

	// Повторная попытка не должна испортить задачу.
	stored, _ := svc.GetTask(created.ID)
	if stored.Status != StatusCompleted || stored.Result.Words != 3 {
		t.Errorf("задача изменилась: %+v", stored)
	}
}

func TestProcessTaskFailure(t *testing.T) {
	svc := NewService(NewMemoryStore(), failingProcessor{})
	created, _ := svc.CreateTask("Hello Go world")

	if _, err := svc.ProcessTask(created.ID); err == nil {
		t.Fatal("ожидали ошибку обработки")
	}

	stored, _ := svc.GetTask(created.ID)
	if stored.Status != StatusFailed || stored.Result != (Result{}) {
		t.Errorf("статус=%q результат=%+v", stored.Status, stored.Result)
	}
}

// Несколько независимых задач не должны смешиваться и перезаписывать друг друга.
func TestMultipleIndependentTasks(t *testing.T) {
	svc := newService()
	inputs := []string{"one", "Go go go", "Привет, мир!"}
	want := []Result{
		{Words: 1, Runes: 3, UniqueWords: 1},
		{Words: 3, Runes: 8, UniqueWords: 1},
		{Words: 2, Runes: 12, UniqueWords: 2},
	}

	ids := make([]string, 0, len(inputs))
	seen := make(map[string]bool)
	for _, in := range inputs {
		created, err := svc.CreateTask(in)
		if err != nil {
			t.Fatal(err)
		}
		if seen[created.ID] {
			t.Fatalf("ID %q выдан дважды", created.ID)
		}
		seen[created.ID] = true
		ids = append(ids, created.ID)
	}

	// Обрабатываем только первую и третью, вторая остаётся Pending.
	for _, i := range []int{0, 2} {
		if _, err := svc.ProcessTask(ids[i]); err != nil {
			t.Fatal(err)
		}
	}

	for i, id := range ids {
		got, _ := svc.GetTask(id)
		if got.Input != inputs[i] {
			t.Errorf("задача %s: вход %q, ожидали %q", id, got.Input, inputs[i])
		}
		if i == 1 {
			if got.Status != StatusPending || got.Result != (Result{}) {
				t.Errorf("необработанная задача изменилась: %+v", got)
			}
			continue
		}
		if got.Status != StatusCompleted || got.Result != want[i] {
			t.Errorf("задача %s: статус=%q результат=%+v, ожидали %+v", id, got.Status, got.Result, want[i])
		}
	}
}
