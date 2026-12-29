package main

import (
	"strings"
	"testing"

	"planarian/internal/judge"
)

func TestJudgeResultSeparatesRequestErrorsFromConsistencyFaults(t *testing.T) {
	if err := judgeResult(judge.Verdict{Unknown: 19}); err != nil {
		t.Fatalf("unanswered operations can be consistent: %v", err)
	}
	err := judgeResult(judge.Verdict{Errors: 2, Error: "connection closed"})
	if err == nil || !strings.Contains(err.Error(), "2 request errors") || !strings.Contains(err.Error(), "connection closed") {
		t.Fatalf("missing request error: %v", err)
	}
	for _, n := range []int{0, 2} {
		err := judgeResult(judge.Verdict{Errors: n, Faults: []judge.Fault{{Key: 1}}})
		if err == nil || !strings.Contains(err.Error(), "do not fit") {
			t.Fatalf("missed inconsistent answers with %d request errors: %v", n, err)
		}
	}
}
