package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/l1"
)

func TestHeldStoppedRestartHintCLI(t *testing.T) {
	for _, tc := range []struct {
		name     string
		conflict contract.ErrorCode
		replay   bool
	}{
		{name: "accepted"},
		{name: "recovered since the hint", conflict: contract.ErrorStaleIntentRevision},
		{name: "concurrent storage change", conflict: contract.ErrorStorageReferenceConflict},
		{name: "committed read recovery", replay: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			computer := l1.Computer{
				ComputerID: "computer_1", IntentRevision: 7, AppliedRevision: 7,
				StorageID: "storage_1", StorageGeneration: 3,
				DesiredState: contract.ServiceDesiredRunning, ReconfigurationPhase: l1.ComputerReconfigurationStable,
				CurrentJob: l1.Job{State: contract.JobStopped, ServiceJob: &l1.ServiceJob{DesiredState: contract.ServiceDesiredRunning}},
			}
			want := l1.ComputerRestartRequest{
				ComputerMutationPrecondition: l1.ComputerMutationPrecondition{
					IntentRevision: 7, StorageID: "storage_1", StorageGeneration: 3,
				}, IdempotencyKey: "KEY",
			}
			clients, requests := readRetryStub(t, func(n int32, r *http.Request, w http.ResponseWriter) {
				switch n {
				case 1:
					if r.Method != http.MethodGet || r.URL.Path != "/v1/jobs/computer_1" {
						t.Errorf("target lookup = %s %s", r.Method, r.URL.Path)
					}
					w.WriteHeader(http.StatusNotFound)
					_ = json.NewEncoder(w).Encode(contract.ErrorResponse{Error: contract.APIError{Code: contract.ErrorNotFound}})
				case 2:
					if r.Method != http.MethodGet || r.URL.Path != "/v1/computers/computer_1" {
						t.Errorf("Computer lookup = %s %s", r.Method, r.URL.Path)
					}
					// Target resolution sees a later recovery, but the request
					// must keep the values the hint observed.
					snapshot := computer
					switch tc.conflict {
					case contract.ErrorStaleIntentRevision:
						snapshot.IntentRevision++
						snapshot.AppliedRevision++
						snapshot.CurrentJob.State = contract.JobRunning
					case contract.ErrorStorageReferenceConflict:
						snapshot.StorageGeneration++
					}
					_ = json.NewEncoder(w).Encode(snapshot)
				case 3, 4:
					if r.Method != http.MethodPost || r.URL.Path != "/v1/computers/computer_1/restart" {
						t.Errorf("restart = %s %s", r.Method, r.URL.Path)
					}
					var got l1.ComputerRestartRequest
					if err := json.NewDecoder(r.Body).Decode(&got); err != nil || got != want {
						t.Errorf("restart request = %+v, want %+v (error %v)", got, want, err)
					}
					if tc.conflict != "" {
						w.WriteHeader(http.StatusConflict)
						_ = json.NewEncoder(w).Encode(contract.ErrorResponse{Error: contract.APIError{Code: tc.conflict}})
						return
					}
					if tc.replay && n == 3 {
						w.Header().Set("Mutation-Applied", "true")
						w.Header().Set("Idempotent-Replay", "false")
						writeCommittedReadUnavailable(w, true)
						return
					}
					updated := computer
					updated.IntentRevision++
					updated.CurrentJob.State = contract.JobQueued
					if tc.replay {
						w.Header().Set("Mutation-Applied", "false")
						w.Header().Set("Idempotent-Replay", "true")
						w.WriteHeader(http.StatusOK)
					} else {
						w.Header().Set("Mutation-Applied", "true")
						w.Header().Set("Idempotent-Replay", "false")
						w.WriteHeader(http.StatusAccepted)
					}
					_ = json.NewEncoder(w).Encode(updated)
				default:
					t.Errorf("unexpected request %d: %s %s", n, r.Method, r.URL.Path)
					w.WriteHeader(http.StatusInternalServerError)
				}
			})
			withRetryWait(t, func(context.Context, time.Duration) error { return nil })
			var stdout, stderr bytes.Buffer
			args := strings.Fields("wefty services restart computer_1 --intent-revision 7 --storage-id storage_1 --storage-generation 3 --idempotency-key KEY")[1:]
			err := execute(t.Context(), clients, true, args, &stdout, &stderr)
			if tc.conflict != "" {
				var response *apiResponseError
				if !errors.As(err, &response) || response.APIError.Code != tc.conflict || commandExitCode(err) != exitConflict || requests.Load() != 3 {
					t.Fatalf("conflict = %v, requests = %d, stdout = %s", err, requests.Load(), stdout.String())
				}
				return
			}
			wantRequests := int32(3)
			if tc.replay {
				wantRequests++
			}
			var result computerOperatorProjection
			if err != nil || requests.Load() != wantRequests || json.Unmarshal(stdout.Bytes(), &result) != nil ||
				result.ComputerID != computer.ComputerID || result.IntentRevision != computer.IntentRevision+1 || result.CurrentJob.State != contract.JobQueued ||
				result.MutationApplied == nil || !*result.MutationApplied || result.IdempotentReplay == nil || *result.IdempotentReplay {
				t.Fatalf("restart = %v, requests = %d, stdout = %s, stderr = %s", err, requests.Load(), stdout.String(), stderr.String())
			}
		})
	}
}
