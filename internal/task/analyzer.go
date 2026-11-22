package task

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// Проверка на этапе компиляции, что TextAnalyzer реализует Processor.
var _ Processor = TextAnalyzer{}

// TextAnalyzer — обработчик, который анализирует текст.
// Состояния у него нет, поэтому это пустая структура и receiver-значение.
type TextAnalyzer struct{}

// Process считает слова, символы и уникальные слова.
//   - Символы считаются в рунах, а не в байтах: русские буквы занимают
//     по 2 байта, и len(input) дал бы неверный результат.
//   - Слово — фрагмент между пробелами без знаков препинания по краям.
//   - Уникальность считается без учёта регистра: "Go" и "go" — одно слово.
//     Для этого слова складываются в map, используемую как множество.
func (TextAnalyzer) Process(input string) (Result, error) {
	if err := ValidateInput(input); err != nil {
		return Result{}, err
	}

	unique := make(map[string]struct{})
	words := 0
	for _, field := range strings.Fields(input) {
		word := strings.ToLower(strings.TrimFunc(field, func(r rune) bool {
			return !unicode.IsLetter(r) && !unicode.IsDigit(r)
		}))
		if word == "" { // фрагмент состоял только из знаков препинания
			continue
		}
		words++
		unique[word] = struct{}{}
	}

	return Result{
		Words:       words,
		Runes:       utf8.RuneCountInString(input),
		UniqueWords: len(unique),
	}, nil
}
