package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/l1"
	"github.com/Derek-X-Wang/wefty/l3"
)

const wantQueuedWaitHint = "wefty: waiting notices only repeat when the reason changes. Keep the original run; don't resubmit just because it is quiet.\n"

func TestExecQueuedLoadReason(t *testing.T) {
	previous := followWaitingNoticeAfter
	followWaitingNoticeAfter = 0
	t.Cleanup(func() { followWaitingNoticeAfter = previous })
	for _, tc := range []struct {
		name        string
		load, limit float64
		loadErr     error
		occupied    int
		busy        bool
	}{
		{name: "at limit", load: 18, limit: 18, occupied: 1, busy: true},
		{name: "above limit", load: 18.96, limit: 18, occupied: 1, busy: true},
		{name: "below limit", load: 17, limit: 18, occupied: 1},
		{name: "unreadable", limit: 18, occupied: 1, loadErr: errors.New("unreadable")},
		{name: "first run", load: 99, limit: 18},
		{name: "disabled", load: 99, occupied: 1},
	} {
		for _, jsonOutput := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/json=%v", tc.name, jsonOutput), func(t *testing.T) {
				h := newStatusHarness(t)
				node := readyNode("local")
				node.AuthoritativeTags = []string{"wefty:node:local"}
				node.OneshotOccupancy = tc.occupied
				h.nodes = l1.NodeList{Nodes: []l1.Node{node}}
				clients := h.clients()
				clients.readLoad = func() (float64, error) { return tc.load, tc.loadErr }
				clients.oneshotLoadLimit = &tc.limit
				clients.l3.client.Transport = storageRoundTripFunc(func(r *http.Request) (*http.Response, error) {
					body := `{}`
					if r.URL.Path == "/v1/runs/waiting" {
						body = `{"run_id":"waiting","status":"queued"}`
					}
					return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
				})
				stopped := errors.New("stop observation")
				clients.wait = func(context.Context, time.Duration) error { return stopped }
				var out, stderr bytes.Buffer
				_, err := observeExecRunOutput(t.Context(), clients, "waiting", "local", jsonOutput, &out, &stderr)
				if !errors.Is(err, stopped) {
					t.Fatal(err)
				}
				reason := "reason not available"
				if jsonOutput {
					reason = "waiting for a node to start it"
				}
				if tc.busy {
					reason = fmt.Sprintf("this machine is busy (load %.2f, limit %.2f), so it starts when the load drops", tc.load, tc.limit)
				}
				want := "wefty: run waiting is queued; " + reason + "\n"
				if !jsonOutput {
					want += wantQueuedWaitHint
				}
				if stderr.String() != want {
					t.Errorf("stderr=%q want=%q", stderr.String(), want)
				}
				if jsonOutput {
					var event map[string]any
					if e := json.Unmarshal(out.Bytes(), &event); e != nil || event["type"] != "heartbeat" || event["reason"] != reason || event["text"] != want {
						t.Errorf("JSON=%s decode=%v", &out, e)
					}
				} else if out.Len() != 0 {
					t.Errorf("stdout=%s", &out)
				}
			})
		}
	}
}

func TestExecWaitingReasonChangesAreThrottled(t *testing.T) {
	h := newStatusHarness(t)
	node := readyNode("local")
	node.AuthoritativeTags = []string{"wefty:node:local"}
	node.OneshotOccupancy = 1
	h.nodes = l1.NodeList{Nodes: []l1.Node{node}}
	clients := h.clients()
	load, limit := 19.0, 18.0
	reads := 0
	clients.readLoad = func() (float64, error) { reads++; return load, nil }
	clients.oneshotLoadLimit = &limit
	waiting := execWaitingAnnouncer{nodeID: "local"}
	var out bytes.Buffer
	start := time.Date(2026, 10, 16, 0, 0, 0, 0, time.UTC)
	record := contract.RunRecord{RunID: "waiting", Status: contract.RunDispatching}
	for _, step := range []struct {
		seconds      int
		load         float64
		lines, reads int
		hints        int
	}{
		{0, 19, 1, 1, 0},   // Dispatching is not queued.
		{30, 17, 1, 1, 0},  // No early repeat even though the reason changed.
		{60, 19, 1, 2, 0},  // Queued, but the same reason suppresses the notice.
		{120, 17, 3, 3, 1}, // First emitted queued notice includes the hint.
		{180, 17, 3, 4, 1}, // A minute passing alone never repeats a line.
		{240, 19, 4, 5, 1},
		{300, 21, 4, 6, 1}, // A changed load is still the same busy reason.
		{360, 17, 5, 7, 1},
	} {
		if step.seconds >= 60 {
			record.Status = contract.RunQueued
		}
		load = step.load
		if err := waiting.announce(t.Context(), clients, io.Discard, &out, record, false, start.Add(time.Duration(step.seconds)*time.Second)); err != nil {
			t.Fatal(err)
		}
		if strings.Count(out.String(), "\n") != step.lines || reads != step.reads || strings.Count(out.String(), wantQueuedWaitHint) != step.hints {
			t.Fatalf("at %ds lines=%d reads=%d output=%s", step.seconds, strings.Count(out.String(), "\n"), reads, &out)
		}
	}
}

func TestExecWaitingProvenReasonsAndGuards(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	fresh := now.Add(-10 * time.Second)

	makeNode := func(mutate func(*l1.Node)) l1.Node {
		node := readyNode("local")
		node.AuthoritativeTags = []string{"wefty:node:local"}
		node.LastHeartbeatAt = fresh
		if mutate != nil {
			mutate(&node)
		}
		return node
	}

	queuedRecord := contract.RunRecord{
		RunID:   "run_01test",
		L1JobID: "job_01test",
		Status:  contract.RunQueued,
		Tags:    []string{"wefty:node:local"},
	}

	for _, tc := range []struct {
		name      string
		nodeID    string
		record    contract.RunRecord
		nodes     []l1.Node
		execution *l3.RunExecution
		execErr   bool
		wantHuman string
		wantJSON  string
	}{
		{
			name:   "same-run dispatch hold",
			nodeID: "local",
			record: contract.RunRecord{
				RunID:        "run_01test",
				Status:       contract.RunDispatching,
				Tags:         []string{"wefty:node:local"},
				DispatchHold: &contract.DispatchHold{Reason: "run_identity_not_entitled", Since: fresh, NextProbeAt: now.Add(time.Minute)},
			},
			nodes:     []l1.Node{makeNode(nil)},
			wantHuman: "wefty: run run_01test is dispatching; dispatch held (run_identity_not_entitled)\n",
			wantJSON:  "waiting for a node to start it",
		},
		{
			name:   "consistent queued run and job unschedulable",
			nodeID: "local",
			record: queuedRecord,
			nodes:  []l1.Node{makeNode(nil)},
			execution: &l3.RunExecution{
				RunID:   "run_01test",
				L1JobID: "job_01test",
				Job:     &l1.Job{JobID: "job_01test", State: contract.JobQueued, UnschedulableReason: noEligibleNode},
			},
			wantHuman: "wefty: run run_01test is queued; waiting for a node to start it (no eligible node: " + noEligibleNode + ")\n",
			wantJSON:  "waiting for a node to start it (no eligible node: " + noEligibleNode + ")",
		},
		{
			name:   "absent L1JobID on run stays neutral",
			nodeID: "local",
			record: contract.RunRecord{RunID: "run_01test", Status: contract.RunQueued, Tags: []string{"wefty:node:local"}},
			nodes:  []l1.Node{makeNode(nil)},
			execution: &l3.RunExecution{
				RunID:   "run_01test",
				L1JobID: "job_01test",
				Job:     &l1.Job{JobID: "job_01test", State: contract.JobQueued, UnschedulableReason: noEligibleNode},
			},
			wantHuman: "wefty: run run_01test is queued; reason not available\n",
			wantJSON:  "waiting for a node to start it (no eligible node: " + noEligibleNode + ")",
		},
		{
			name:   "mismatched execution RunID stays neutral",
			nodeID: "local",
			record: queuedRecord,
			nodes:  []l1.Node{makeNode(nil)},
			execution: &l3.RunExecution{
				RunID:   "run_other",
				L1JobID: "job_01test",
				Job:     &l1.Job{JobID: "job_01test", State: contract.JobQueued, UnschedulableReason: noEligibleNode},
			},
			wantHuman: "wefty: run run_01test is queued; reason not available\n",
			wantJSON:  "waiting for a node to start it (no eligible node: " + noEligibleNode + ")",
		},
		{
			name:   "mismatched execution JobID stays neutral",
			nodeID: "local",
			record: queuedRecord,
			nodes:  []l1.Node{makeNode(nil)},
			execution: &l3.RunExecution{
				RunID:   "run_01test",
				L1JobID: "job_01test",
				Job:     &l1.Job{JobID: "job_other", State: contract.JobQueued, UnschedulableReason: noEligibleNode},
			},
			wantHuman: "wefty: run run_01test is queued; reason not available\n",
			wantJSON:  "waiting for a node to start it (no eligible node: " + noEligibleNode + ")",
		},
		{
			name:   "stale non-queued job state stays neutral",
			nodeID: "local",
			record: queuedRecord,
			nodes:  []l1.Node{makeNode(nil)},
			execution: &l3.RunExecution{
				RunID:   "run_01test",
				L1JobID: "job_01test",
				Job:     &l1.Job{JobID: "job_01test", State: contract.JobRunning, UnschedulableReason: noEligibleNode},
			},
			wantHuman: "wefty: run run_01test is queued; reason not available\n",
			wantJSON:  "waiting for a node to start it",
		},
		{
			name:      "failed execution read stays neutral without node guess",
			nodeID:    "local",
			record:    queuedRecord,
			nodes:     []l1.Node{makeNode(func(n *l1.Node) { n.ClaimsEnabled = false })},
			execErr:   true,
			wantHuman: "wefty: run run_01test is queued; reason not available\n",
			wantJSON:  "waiting for a node to start it",
		},
		{
			name:      "pre-dispatch run with paused local node stays neutral",
			nodeID:    "local",
			record:    contract.RunRecord{RunID: "run_01test", Status: contract.RunDispatching, Tags: []string{"wefty:node:local"}},
			nodes:     []l1.Node{makeNode(func(n *l1.Node) { n.ClaimsEnabled = false })},
			wantHuman: "wefty: run run_01test is dispatching; reason not available\n",
			wantJSON:  "waiting for a node to start it",
		},
		{
			name:   "duplicate tag nodes and full local node make no new node guesses",
			nodeID: "local",
			record: queuedRecord,
			nodes: []l1.Node{
				makeNode(func(n *l1.Node) { n.MaxOneshotSlots = 2; n.OneshotOccupancy = 2 }),
				func() l1.Node {
					dup := readyNode("other")
					dup.AuthoritativeTags = []string{"wefty:node:local"}
					dup.LastHeartbeatAt = fresh
					return dup
				}(),
			},
			execution: &l3.RunExecution{
				RunID:   "run_01test",
				L1JobID: "job_01test",
				Job:     &l1.Job{JobID: "job_01test", State: contract.JobQueued},
			},
			wantHuman: "wefty: run run_01test is queued; reason not available\n",
			wantJSON:  "waiting for a node to start it",
		},
		{
			name:   "paused draining or dead local node makes no new node guess",
			nodeID: "local",
			record: queuedRecord,
			nodes:  []l1.Node{makeNode(func(n *l1.Node) { n.State = contract.NodeDead; n.ClaimsEnabled = false })},
			execution: &l3.RunExecution{
				RunID:   "run_01test",
				L1JobID: "job_01test",
				Job:     &l1.Job{JobID: "job_01test", State: contract.JobQueued},
			},
			wantHuman: "wefty: run run_01test is queued; reason not available\n",
			wantJSON:  "waiting for a node to start it",
		},
		{
			name:      "cross node stays neutral",
			nodeID:    "",
			record:    contract.RunRecord{RunID: "run_01test", L1JobID: "job_01test", Status: contract.RunQueued, Tags: []string{"wefty:node:remote"}},
			nodes:     []l1.Node{makeNode(func(n *l1.Node) { n.ClaimsEnabled = false })},
			wantHuman: "wefty: run run_01test is queued; reason not available\n",
			wantJSON:  "waiting for a node to start it",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newStatusHarness(t)
			h.nodes = l1.NodeList{Nodes: tc.nodes}
			clients := h.clients()
			limit := 18.0
			clients.oneshotLoadLimit = &limit
			clients.readLoad = func() (float64, error) { return 2.0, nil }
			clients.l3.client.Transport = storageRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/v1/runs/"+tc.record.RunID+"/execution" {
					if tc.execErr {
						return &http.Response{StatusCode: 500, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"code":"internal","message":"boom"}`))}, nil
					}
					exec := l3.RunExecution{}
					if tc.execution != nil {
						exec = *tc.execution
					}
					raw, _ := json.Marshal(exec)
					return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(raw))}, nil
				}
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{}`))}, nil
			})

			var humanOut, humanErr bytes.Buffer
			human := execWaitingAnnouncer{nodeID: tc.nodeID}
			if err := human.announce(t.Context(), clients, &humanOut, &humanErr, tc.record, false, now); err != nil {
				t.Fatal(err)
			}
			wantHuman := tc.wantHuman
			if tc.record.Status == contract.RunQueued {
				wantHuman += wantQueuedWaitHint
			}
			if humanErr.String() != wantHuman {
				t.Errorf("human stderr=%q want=%q", humanErr.String(), wantHuman)
			}
			if humanOut.Len() != 0 {
				t.Errorf("human stdout=%q want empty", humanOut.String())
			}

			var jsonOut, jsonErr bytes.Buffer
			jsonAnnouncer := execWaitingAnnouncer{nodeID: tc.nodeID}
			if err := jsonAnnouncer.announce(t.Context(), clients, &jsonOut, &jsonErr, tc.record, true, now); err != nil {
				t.Fatal(err)
			}
			var event map[string]any
			if err := json.Unmarshal(jsonOut.Bytes(), &event); err != nil {
				t.Fatalf("decode JSON heartbeat %q: %v", jsonOut.String(), err)
			}
			wantJSONLine := fmt.Sprintf("wefty: run %s is %s; %s\n", tc.record.RunID, tc.record.Status, tc.wantJSON)
			if jsonErr.String() != wantJSONLine {
				t.Errorf("JSON stderr=%q want=%q", jsonErr.String(), wantJSONLine)
			}
			if event["type"] != "heartbeat" || event["stream"] != "stderr" || event["reason"] != tc.wantJSON || event["text"] != wantJSONLine {
				t.Errorf("JSON event=%v want reason=%q", event, tc.wantJSON)
			}
		})
	}
}

func TestInspectExecutionQueuedHumanAndJSON(t *testing.T) {
	baseRun := contract.RunRecord{RunID: "run_01queued", L1JobID: "job_01queued", Status: contract.RunQueued}
	lineage := l3.RunLineage{RunID: baseRun.RunID}

	for _, tc := range []struct {
		name      string
		run       contract.RunRecord
		execution l3.RunExecution
		wantLine  string
		forbid    string
	}{
		{
			name: "consistent queued job unschedulable shown",
			run:  baseRun,
			execution: l3.RunExecution{
				RunID:   baseRun.RunID,
				L1JobID: baseRun.L1JobID,
				Job:     &l1.Job{JobID: baseRun.L1JobID, State: contract.JobQueued, UnschedulableReason: noEligibleNode},
			},
			wantLine: "queued: no eligible node: " + noEligibleNode,
		},
		{
			name: "queued without unschedulable reason stays neutral",
			run:  baseRun,
			execution: l3.RunExecution{
				RunID:   baseRun.RunID,
				L1JobID: baseRun.L1JobID,
				Job:     &l1.Job{JobID: baseRun.L1JobID, State: contract.JobQueued},
			},
			wantLine: "queued; reason not available",
		},
		{
			name: "absent job stays neutral",
			run:  baseRun,
			execution: l3.RunExecution{
				RunID:   baseRun.RunID,
				L1JobID: baseRun.L1JobID,
			},
			wantLine: "queued; reason not available",
		},
		{
			name: "mismatched job ID hides unschedulable reason",
			run:  baseRun,
			execution: l3.RunExecution{
				RunID:   baseRun.RunID,
				L1JobID: baseRun.L1JobID,
				Job:     &l1.Job{JobID: "job_other", State: contract.JobQueued, UnschedulableReason: noEligibleNode},
			},
			wantLine: "queued; reason not available",
			forbid:   noEligibleNode,
		},
		{
			name: "stale non-queued job state hides unschedulable reason",
			run:  baseRun,
			execution: l3.RunExecution{
				RunID:   baseRun.RunID,
				L1JobID: baseRun.L1JobID,
				Job:     &l1.Job{JobID: baseRun.L1JobID, State: contract.JobRunning, UnschedulableReason: noEligibleNode},
			},
			wantLine: "queued; reason not available",
			forbid:   noEligibleNode,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			executionCalls := 0
			h := newStatusHarness(t)
			clients := h.clients()
			clients.l3.client.Transport = storageRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				var payload any
				switch r.URL.Path {
				case "/v1/runs/" + tc.run.RunID:
					payload = tc.run
				case "/v1/runs/" + tc.run.RunID + "/lineage":
					payload = lineage
				case "/v1/runs/" + tc.run.RunID + "/execution":
					executionCalls++
					payload = tc.execution
				default:
					return &http.Response{StatusCode: 404, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{}`))}, nil
				}
				raw, _ := json.Marshal(payload)
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(raw))}, nil
			})

			// Plain inspect makes zero /execution calls.
			var plainOut bytes.Buffer
			if err := executeInspect(t.Context(), clients, false, []string{tc.run.RunID}, &plainOut); err != nil {
				t.Fatal(err)
			}
			if executionCalls != 0 {
				t.Fatalf("plain inspect called /execution %d times, want 0", executionCalls)
			}

			// inspect --execution human output shows the guarded queued status line.
			var execOut bytes.Buffer
			if err := executeInspect(t.Context(), clients, false, []string{tc.run.RunID, "--execution"}, &execOut); err != nil {
				t.Fatal(err)
			}
			if executionCalls != 1 {
				t.Fatalf("inspect --execution called /execution %d times, want 1", executionCalls)
			}
			if !strings.Contains(execOut.String(), tc.wantLine) {
				t.Errorf("inspect --execution output missing %q:\n%s", tc.wantLine, execOut.String())
			}
			if tc.forbid != "" && strings.Contains(execOut.String(), tc.forbid) {
				t.Errorf("inspect --execution leaked forbidden %q:\n%s", tc.forbid, execOut.String())
			}

			// inspect --execution --json keeps its JSON schema unchanged.
			var jsonOut bytes.Buffer
			if err := executeInspect(t.Context(), clients, true, []string{tc.run.RunID, "--execution"}, &jsonOut); err != nil {
				t.Fatal(err)
			}
			var decoded struct {
				Run       contract.RunRecord `json:"run"`
				Execution *l3.RunExecution   `json:"execution"`
			}
			if err := json.Unmarshal(jsonOut.Bytes(), &decoded); err != nil {
				t.Fatalf("decode inspect JSON: %v", err)
			}
			if decoded.Run.RunID != tc.run.RunID || decoded.Execution == nil || decoded.Execution.L1JobID != tc.execution.L1JobID {
				t.Errorf("unexpected inspect JSON: %s", jsonOut.String())
			}
		})
	}
}
