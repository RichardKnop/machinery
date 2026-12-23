package retry

import "math"

// Fibonacci returns successive Fibonacci numbers starting from 1
func Fibonacci() func() int {
	a, b := 0, 1
	return func() int {
		a, b = b, a+b
		return a
	}
}

// FibonacciNext returns next number in Fibonacci sequence greater than start, or the largest int if
// there is none
func FibonacciNext(start int) int {
	fib := Fibonacci()
	num := fib()
	for num <= start {
		next := fib()
		if next < num {
			return math.MaxInt // next is too large for an int
		}
		num = next
	}
	return num
}
