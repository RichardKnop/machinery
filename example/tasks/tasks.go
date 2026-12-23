package exampletasks

import (
	"errors"
	"log/slog"
	"strings"
	"time"
)

// Add returns the sum of its arguments
func Add(args ...int64) (int64, error) {
	sum := int64(0)
	for _, arg := range args {
		sum += arg
	}
	return sum, nil
}

// Multiply returns the product of its arguments
func Multiply(args ...int64) (int64, error) {
	sum := int64(1)
	for _, arg := range args {
		sum *= arg
	}
	return sum, nil
}

// SumInts returns the sum of a slice of integers
func SumInts(numbers []int64) (int64, error) {
	var sum int64
	for _, num := range numbers {
		sum += num
	}
	return sum, nil
}

// SumFloats returns the sum of a slice of floats
func SumFloats(numbers []float64) (float64, error) {
	var sum float64
	for _, num := range numbers {
		sum += num
	}
	return sum, nil
}

// Concat joins a slice of strings
func Concat(strs []string) (string, error) {
	var res string
	for _, s := range strs {
		res += s
	}
	return res, nil
}

// Split splits a string into its characters
func Split(str string) ([]string, error) {
	return strings.Split(str, ""), nil
}

// PanicTask panics, to show how workers handle it
func PanicTask() (string, error) {
	panic(errors.New("oops"))
}

// LongRunningTask runs for 10 seconds
func LongRunningTask() error {
	slog.Info("Long running task started")
	for i := 0; i < 10; i++ {
		slog.Info("Working", "seconds_left", 10-i)
		time.Sleep(1 * time.Second)
	}
	slog.Info("Long running task finished")
	return nil
}
