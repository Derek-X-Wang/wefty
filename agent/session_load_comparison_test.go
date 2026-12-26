//go:build darwin || linux

package agent

import (
	"errors"
	"math"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/l1"
)

// These thresholds are synthetic candidate inputs, not agent configuration.
const (
	comparisonEarlyInterval = 10 * time.Second
	comparisonMaxSampleAge  = 2 * time.Second
)

type comparisonLoadSample struct {
	load float64
	age  time.Duration
	err  error
}

// TestOneshotAdmissionClockComparison replays identical external events against
// independent sessions. Occupancy and last claim time start equal and then
// evolve from successful claims; each row checks the resulting occupancy too.
// The candidate is hypothetical. There is no production freshness or early
// admission seam, so only the adapter below simulates that policy. Both sides
// still use the normal session.claim path, gate and synthetic HTTP responder.
func TestOneshotAdmissionClockComparison(t *testing.T) {
	steps := []struct {
		name           string
		at             int
		sample         comparisonLoadSample
		pollers        int
		service        bool
		empty          bool
		clear          bool
		limit          int // optional synthetic change to fixture capacity
		current, early int // successful claims at this step
		occupied       [2]int
	}{
		{name: "empty starts despite saturation", at: 0, sample: comparisonLoadSample{load: 99}, pollers: 1, current: 1, early: 1, occupied: [2]int{1, 1}},
		{name: "immediate burst", at: 0, pollers: 4, occupied: [2]int{1, 1}},
		{name: "before positive minimum", at: 9, pollers: 1, occupied: [2]int{1, 1}},
		{name: "no early claim at capacity with unused acceleration", at: 10, limit: 1, pollers: 4, occupied: [2]int{1, 1}},
		{name: "saturated at limit", at: 10, limit: 4, sample: comparisonLoadSample{load: 18}, pollers: 1, occupied: [2]int{1, 1}},
		{name: "stale low sample", at: 11, sample: comparisonLoadSample{age: 3 * time.Second}, pollers: 1, occupied: [2]int{1, 1}},
		{name: "unreadable sample", at: 12, sample: comparisonLoadSample{err: errors.New("synthetic load read failure")}, pollers: 1, occupied: [2]int{1, 1}},
		{name: "invalid sample", at: 13, sample: comparisonLoadSample{load: math.NaN()}, pollers: 1, occupied: [2]int{1, 1}},
		{name: "negative sample", at: 14, sample: comparisonLoadSample{load: -1}, pollers: 1, occupied: [2]int{1, 1}},
		{name: "service independent", at: 15, sample: comparisonLoadSample{load: 99}, service: true, pollers: 1, current: 1, early: 1, occupied: [2]int{1, 1}},
		{name: "empty queue does not spend acceleration", at: 15, empty: true, pollers: 1, occupied: [2]int{1, 1}},
		{name: "fresh recovery with concurrent pollers", at: 15, pollers: 4, early: 1, occupied: [2]int{1, 2}},
		{name: "second acceleration blocked", at: 25, pollers: 4, occupied: [2]int{1, 2}},
		{name: "current ordinary interval still checks load", at: 30, sample: comparisonLoadSample{load: 18}, pollers: 1, occupied: [2]int{1, 2}},
		{name: "current recovery", at: 35, pollers: 4, current: 1, occupied: [2]int{2, 2}},
		{name: "candidate ordinary interval", at: 45, pollers: 4, early: 1, occupied: [2]int{2, 3}},
		{name: "no second acceleration even after ordinary claim", at: 55, pollers: 4, occupied: [2]int{2, 3}},
		{name: "current next interval", at: 65, pollers: 4, current: 1, occupied: [2]int{3, 3}},
		{name: "candidate reaches capacity", at: 75, pollers: 4, early: 1, occupied: [2]int{3, 4}},
		{name: "current reaches capacity", at: 95, pollers: 4, current: 1, occupied: [2]int{4, 4}},
		{name: "both full after interval", at: 125, pollers: 4, occupied: [2]int{4, 4}},
		{name: "new occupied period starts immediately", at: 126, clear: true, sample: comparisonLoadSample{load: 99}, pollers: 1, current: 1, early: 1, occupied: [2]int{1, 1}},
		{name: "new period minimum", at: 135, pollers: 4, occupied: [2]int{1, 1}},
		{name: "new period can accelerate once", at: 136, pollers: 4, early: 1, occupied: [2]int{1, 2}},
		{name: "new period second acceleration blocked", at: 146, pollers: 4, occupied: [2]int{1, 2}},
		{name: "return to zero", at: 147, clear: true, occupied: [2]int{0, 0}},
		{name: "empty bypasses recent claim interval and load", at: 148, sample: comparisonLoadSample{load: 99}, pollers: 1, current: 1, early: 1, occupied: [2]int{1, 1}},
		{name: "final return to zero", at: 149, clear: true, occupied: [2]int{0, 0}},
	}

	for policy, name := range []string{"current", "hypothetical early claim"} {
		t.Run(name, func(t *testing.T) {
			session, clock, calls, empty := loadAdmissionSession(t)
			gate := session.gates[workloadClassOneShot]
			start := clock.Now()
			var sample comparisonLoadSample
			session.readLoad = func() (float64, error) { return sample.load, sample.err }
			var candidateMu sync.Mutex
			spent := false
			claim := func(class string, classGate classAdmissionGate) (*l1.Claim, bool, error) {
				if policy == 0 {
					return session.claim(t.Context(), classGate, class, false)
				}
				// Only this fixture calls the candidate adapter. Serialize its
				// hypothetical extra state with the real claim and response.
				candidateMu.Lock()
				defer candidateMu.Unlock()
				if class != contract.JobClassOneShot {
					return session.claim(t.Context(), classGate, class, false)
				}
				if gate.occupancy().Occupied == 0 {
					spent = false
				}
				last := session.lastOneshotClaim
				elapsed := clock.Now().Sub(last)
				early := gate.occupancy().Occupied > 0 && gate.canAcquire() && !spent && !last.IsZero() &&
					elapsed >= comparisonEarlyInterval && elapsed < 30*time.Second &&
					sample.age >= 0 && sample.age <= comparisonMaxSampleAge && sample.err == nil &&
					!math.IsNaN(sample.load) && !math.IsInf(sample.load, 0) && sample.load >= 0 && sample.load < session.oneshotLoadLimit
				if early {
					// Temporarily satisfy the hard-coded spacing check. The real
					// path still checks capacity and load and records successful
					// claims at the actual fake-clock time. Restore on a miss.
					session.lastOneshotClaim = clock.Now().Add(-30 * time.Second)
				}
				got, admitted, err := session.claim(t.Context(), classGate, class, false)
				if early {
					if got != nil && err == nil {
						spent = true
					} else {
						session.lastOneshotClaim = last
					}
				}
				return got, admitted, err
			}

			type result struct {
				job      *l1.Claim
				admitted bool
				err      error
				at       time.Duration
			}
			var timestamps []time.Duration
			for _, step := range steps {
				clock.Advance(start.Add(time.Duration(step.at) * time.Second).Sub(clock.Now()))
				sample = step.sample
				empty.Store(step.empty)
				if step.limit != 0 {
					gate.setLimit(step.limit)
				}
				if step.clear {
					for gate.occupancy().Occupied > 0 {
						gate.release()
					}
				}
				class, classGate := contract.JobClassOneShot, gate
				if step.service {
					class, classGate = contract.JobClassService, session.gates[workloadClassService]
				}
				before, last := calls.Load(), session.lastOneshotClaim
				ready := make(chan struct{})
				results := make(chan result, step.pollers)
				for range step.pollers {
					go func() {
						<-ready
						job, admitted, err := claim(class, classGate)
						results <- result{job, admitted, err, clock.Now().Sub(start)}
					}()
				}
				close(ready)
				var claimed, admitted int
				for range step.pollers {
					got := <-results
					if got.err != nil {
						t.Errorf("%s: claim error: %v", step.name, got.err)
					}
					if got.admitted {
						admitted++
					}
					if got.job != nil {
						claimed++
						if !step.service {
							timestamps = append(timestamps, got.at)
						}
					}
				}
				want := [2]int{step.current, step.early}[policy]
				wantAdmitted := want
				if step.empty && policy == 1 {
					wantAdmitted = 1
				}
				if claimed != want || admitted != wantAdmitted || calls.Load()-before != int32(wantAdmitted) || gate.occupancy().Occupied != step.occupied[policy] {
					t.Fatalf("%s: claimed=%d admitted=%d requests=%d occupied=%d; want %d/%d/%d/%d", step.name, claimed, admitted, calls.Load()-before, gate.occupancy().Occupied, want, wantAdmitted, wantAdmitted, step.occupied[policy])
				}
				if step.service && classGate.occupancy().Occupied != want {
					t.Fatalf("%s: service occupancy=%d, want %d", step.name, classGate.occupancy().Occupied, want)
				}
				if want > 0 && !step.service {
					last = clock.Now()
				}
				if !session.lastOneshotClaim.Equal(last) {
					t.Fatalf("%s: last claim=%s, want %s", step.name, session.lastOneshotClaim, last)
				}
				t.Logf("%3ds %s: permitted=%d blocked=%d claims=%d occupied=%d", step.at, step.name, admitted, step.pollers-admitted, claimed, gate.occupancy().Occupied)
			}
			wantTimes := [][]time.Duration{
				{0, 35 * time.Second, 65 * time.Second, 95 * time.Second, 126 * time.Second, 148 * time.Second},
				{0, 15 * time.Second, 45 * time.Second, 75 * time.Second, 126 * time.Second, 136 * time.Second, 148 * time.Second},
			}[policy]
			if !reflect.DeepEqual(timestamps, wantTimes) {
				t.Fatalf("observed one-shot claim times %v, want %v", timestamps, wantTimes)
			}
			t.Logf("synthetic one-shot claim timestamps: %v", timestamps)
		})
	}
}
