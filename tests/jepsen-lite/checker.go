package jepsen

import (
	"strconv"
	"testing"
)

// VerifyLinearizability checks if the history is linearizable.
// It uses a register verification approach for counters.
// For each Read operation R on account A:
//
//	Min Possible Value = Initial + Sum(Preceding Commits) + Sum(Concurrent/Unknown Negative Deltas)
//	Max Possible Value = Initial + Sum(Preceding Commits) + Sum(Concurrent/Unknown Positive Deltas)
//	Check: Min <= R.Value <= Max
func VerifyLinearizability(t *testing.T, ops []Operation) {
	t.Logf("Running Linearizability Checker on %d operations...", len(ops))

	initialBalance := 100
	violations := 0

	// 1. Index writes by Account
	type Write struct {
		StartTime int64
		EndTime   int64
		Delta     int
		Status    Outcome
	}
	writes := make(map[string][]Write)

	for _, op := range ops {
		if op.Type == "Transfer" {
			for _, subOp := range op.Ops {
				// Parse delta
				delta, err := strconv.Atoi(subOp.Value)
				if err != nil {
					continue
				}
				writes[subOp.Key] = append(writes[subOp.Key], Write{
					StartTime: op.StartTime,
					EndTime:   op.EndTime,
					Delta:     delta,
					Status:    op.Outcome,
				})
			}
		}
	}

	// 2. Verify Reads
	for _, op := range ops {
		if op.Type == "Read" {
			// Skip failed reads
			if op.Outcome != OutcomeOk {
				continue
			}

			readVal := op.ReadValue
			// Assuming Read only reads one key
			if len(op.Ops) == 0 {
				continue
			}
			account := op.Ops[0].Key

			// Calculate Bounds
			minVal := initialBalance
			maxVal := initialBalance

			accountWrites := writes[account]
			for _, w := range accountWrites {
				// Classification
				isPreceding := w.EndTime < op.StartTime
				isConcurrent := false
				if !isPreceding {
					// Check if it started before Read finished
					if w.StartTime < op.EndTime {
						isConcurrent = true
					}
				}

				// Must Have Happened: Preceding AND Committed
				if isPreceding && w.Status == OutcomeOk {
					minVal += w.Delta
					maxVal += w.Delta
				}

				// Could Have Happened: Concurrent OR Unknown/Abort(Actually Abort should be ignored? No, Unknown)
				// Wait, Abort means it definitely didn't happen.
				// Unknown means it might have happened.
				// Concurrent Committed means it might have happened (from Read's perspective, or not yet visible).

				if w.Status == OutcomeAbort {
					continue
				}

				shouldConsider := false
				if w.Status == OutcomeUnknown {
					if isPreceding || isConcurrent {
						shouldConsider = true
					}
				} else if w.Status == OutcomeOk {
					if isConcurrent {
						shouldConsider = true
					}
				}

				if shouldConsider {
					if w.Delta > 0 {
						maxVal += w.Delta
					} else {
						minVal += w.Delta
					}
				}
			}

			if readVal < minVal || readVal > maxVal {
				t.Errorf("Linearizability Violation for %s! Read %d, Expected [%d, %d]. TxID: %s, Time: %d-%d",
					account, readVal, minVal, maxVal, op.TxID, op.StartTime, op.EndTime)
				violations++
			}
		}
	}

	if violations == 0 {
		t.Logf("Linearizability Check PASSED. Verified %d ops.", len(ops))
	} else {
		t.Errorf("Linearizability Check FAILED with %d violations.", violations)
	}
}
