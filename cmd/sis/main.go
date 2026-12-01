// Команда sis демонстрирует параллельный анализ нескольких текстов.
package main

import (
	"fmt"
	"log"
	"os"

	"sis/internal/task"
)

const (
	workerCount   = 2
	queueCapacity = 4
)

func main() {
	inputs := os.Args[1:]
	if len(inputs) == 0 {
		inputs = []string{"Hello Go world", "Привет, привет, мир!", "Go go GO"}
	}
	if err := run(inputs); err != nil {
		log.Fatal(err)
	}
}

func run(inputs []string) error {
	service := task.NewService(task.NewMemoryStore(), task.TextAnalyzer{})
	pool, err := task.NewWorkerPool(service, workerCount, queueCapacity)
	if err != nil {
		return err
	}

	for _, input := range inputs {
		created, err := service.CreateTask(input)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Создание задачи: %v\n", err)
			continue
		}
		if err := pool.Submit(created.ID); err != nil {
			fmt.Fprintf(os.Stderr, "Отправка %s: %v\n", created.ID, err)
		}
	}
	
	if err := pool.Shutdown(); err != nil {
		return err
	}
	for _, t := range service.ListTasks() {
		fmt.Printf("%v текст=%q", t, t.Input)
		switch t.Status {
		case task.StatusCompleted:
			fmt.Printf(" слов=%d рун=%d уникальных=%d", t.Result.Words, t.Result.Runes, t.Result.UniqueWords)
		case task.StatusFailed:
			fmt.Printf(" ошибка=%q", t.Failure)
		}
		fmt.Println()
	}
	return nil
}
