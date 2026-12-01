package task

import (
	"context"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Проверка на этапе компиляции, что TextAnalyzer реализует Processor.
var _ ContextProcessor = TextAnalyzer{}

// TextAnalyzer — обработчик, который анализирует текст.
// Состояния у него нет, поэтому это пустая структура и receiver-значение.
type TextAnalyzer struct{}

// Process считает слова, символы и уникальные слова.
//   - Символы считаются в рунах, а не в байтах: русские буквы занимают
//     по 2 байта, и len(input) дал бы неверный результат.
//   - Слово — фрагмент между пробелами без знаков препинания по краям.
//   - Уникальность считается без учёта регистра: "Go" и "go" — одно слово.
//     Для этого слова складываются в map, используемую как множество.
func (a TextAnalyzer) Process(input string) (Result, error) {
	return a.ProcessContext(context.Background(), input)
}

func (TextAnalyzer) ProcessContext(ctx context.Context, input string) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if err := ValidateInput(input); err != nil {
		return Result{}, err
	}

	unique := make(map[string]struct{})
	words := 0
	for field := range strings.FieldsSeq(input) {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		word := strings.ToLower(strings.TrimFunc(field, func(r rune) bool {
			return !unicode.IsLetter(r) && !unicode.IsDigit(r)
		}))
		if word == "" { // фрагмент состоял только из знаков препинания
			continue
		}
		words++
		unique[word] = struct{}{}
	}

	runes := utf8.RuneCountInString(input)
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	return Result{
		Words:       words,
		Runes:       runes,
		UniqueWords: len(unique),
	}, nil
}
