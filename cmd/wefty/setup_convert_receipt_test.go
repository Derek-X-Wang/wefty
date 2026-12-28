package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Derek-X-Wang/wefty/internal/agentinstall"
	"github.com/Derek-X-Wang/wefty/l1"
)

const convertedTestNode = "studio-0123abcd"

// newConvertibleRollingFixture is an enrolled plain install whose last rolling
// upgrade completed. Its receipt names the primary that conversion retires.
func newConvertibleRollingFixture(t *testing.T) (*conversionFixture, setupPaths, upgradeRollingReceipt) {
	t.Helper()
	f := newConversionFixture(t)
	store := addConversionGeneration(t, f)
	paths, _ := resolveSetupPaths(f.home)
	catalog, err := store.Read()
	if err != nil {
		t.Fatal(err)
	}
	receipt := upgradeRollingReceipt{Version: 1, OperationID: "completed-operation", NodeID: catalog.NodeID, Candidate: catalog.Generations[catalog.Primary]}
	receipt.Promotion = &l1.PromoteNodeGenerationRequest{OperationID: receipt.OperationID, CandidateGenerationID: catalog.Primary}
	receipt.PromotionResult = &l1.NodeGenerationInventory{NodeID: catalog.NodeID}
	receipt.ActivationReceiptID = strings.Repeat("b", 32)
	if err := writeUpgradeRolling(paths, &receipt, "complete"); err != nil {
		t.Fatal(err)
	}
	return f, paths, receipt
}

func rollingReceiptBytes(t *testing.T, paths setupPaths) []byte {
	t.Helper()
	payload, err := os.ReadFile(filepath.Join(paths.config, upgradeRollingFile))
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

// convertedStatus reads status as a joined machine sees it: the fleet's Node
// has the same stable ID and no plain generation.
func convertedStatus(t *testing.T, paths setupPaths) rollingStatusFields {
	t.Helper()
	return collectRollingStatus(t.Context(), paths.nodeConfig, l1.NodeList{Nodes: []l1.Node{readyNode(convertedTestNode)}}, true, time.Now())
}

func hasRollingEvidence(status rollingStatusFields, want string) bool {
	return strings.Contains(strings.Join(status.EvidenceErrors, "\n"), want)
}

func TestConvertedCompletedRollingReceiptIsHistory(t *testing.T) {
	for _, legacyEnrollment := range []bool{false, true} {
		t.Run(map[bool]string{false: "promoted", true: "legacy-enrollment"}[legacyEnrollment], func(t *testing.T) {
			f, paths, receipt := newConvertibleRollingFixture(t)
			if legacyEnrollment {
				// First enrollment records its winner without a promotion.
				receipt.Promotion, receipt.PromotionResult, receipt.ActivationReceiptID = nil, nil, ""
				if err := writeUpgradeRolling(paths, &receipt, "complete"); err != nil {
					t.Fatal(err)
				}
			}
			saved := rollingReceiptBytes(t, paths)
			if _, err := runSetup(t.Context(), f.host, f.request(t)); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(saved, rollingReceiptBytes(t, paths)) {
				t.Fatal("conversion changed the retained receipt")
			}
			before := diagnosticTree(t, f.home)
			if status := convertedStatus(t, paths); status.UpgradeState != "" || len(status.findings()) != 0 {
				t.Fatalf("converted receipt still blocks: %+v", status)
			}
			h := newStatusHarness(t)
			h.nodes = l1.NodeList{Nodes: []l1.Node{readyNode(convertedTestNode)}}
			clients := h.clients()
			clients.nodeConfigPath = paths.nodeConfig
			var out, errOut bytes.Buffer
			if err := executeStatus(t.Context(), clients, true, nil, &out, &errOut); err != nil {
				t.Fatalf("status exit %d: %v\n%s", commandExitCode(err), err, &out)
			}
			if diagnosticTree(t, f.home) != before {
				t.Fatal("status changed local files")
			}
			// The owner may archive the plain history elsewhere after conversion.
			if err := os.Rename(filepath.Join(paths.data, plainHistoryFolder), filepath.Join(f.home, "archived-history")); err != nil {
				t.Fatal(err)
			}
			if status := convertedStatus(t, paths); len(status.findings()) != 0 {
				t.Fatalf("receipt proof depends on owner-managed history: %+v", status)
			}
		})
	}
}

func TestConvertedRollingReceiptControlsStayUnverified(t *testing.T) {
	const unverified = "candidate primary is unverified"
	rewrite := func(edit func(*upgradeRollingReceipt), phase string) func(*testing.T, setupPaths, upgradeRollingReceipt) {
		return func(t *testing.T, paths setupPaths, receipt upgradeRollingReceipt) {
			edit(&receipt)
			if err := writeUpgradeRolling(paths, &receipt, phase); err != nil {
				t.Fatal(err)
			}
		}
	}
	audits := func(t *testing.T, paths setupPaths, receipt upgradeRollingReceipt) []string {
		t.Helper()
		names, err := filepath.Glob(filepath.Join(paths.data, "agent-generation-history-"+receipt.Candidate.ID, "maintenance-*.json"))
		if err != nil || len(names) != 1 {
			t.Fatalf("conversion audits: %v %v", names, err)
		}
		return names
	}
	cases := []struct {
		name, evidence, state string
		damage                func(*testing.T, setupPaths, upgradeRollingReceipt)
	}{
		{"foreign generation", unverified, "unverified", rewrite(func(r *upgradeRollingReceipt) {
			r.Candidate.ID = strings.Repeat("a", 32)
			r.Promotion.CandidateGenerationID = r.Candidate.ID
		}, "complete")},
		{"unsafe generation name", unverified, "unverified", rewrite(func(r *upgradeRollingReceipt) {
			r.Candidate.ID = "../" + r.Candidate.ID
			r.Promotion.CandidateGenerationID = r.Candidate.ID
		}, "complete")},
		{"foreign node", unverified, "unverified", rewrite(func(r *upgradeRollingReceipt) { r.NodeID = "other-0123abcd" }, "complete")},
		{"unresolved recovery", unverified, "unverified", rewrite(func(r *upgradeRollingReceipt) { r.RecoveryState = "rollback_refused" }, "complete")},
		{"missing commit", "committed promotion evidence is missing", "unverified", rewrite(func(r *upgradeRollingReceipt) { r.PromotionResult = nil }, "complete")},
		{"in flight", "", "interrupted", rewrite(func(*upgradeRollingReceipt) {}, "promotion_requested")},
		{"corrupt receipt", "rolling receipt:", "unverified", func(t *testing.T, paths setupPaths, _ upgradeRollingReceipt) {
			mustWrite(t, filepath.Join(paths.config, upgradeRollingFile), "{")
		}},
		{"missing audit", unverified, "unverified", func(t *testing.T, paths setupPaths, receipt upgradeRollingReceipt) {
			mustRemove(t, audits(t, paths, receipt)[0])
		}},
		{"removal audit", unverified, "unverified", func(t *testing.T, paths setupPaths, receipt upgradeRollingReceipt) {
			name := audits(t, paths, receipt)[0]
			payload, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			var audit agentinstall.Maintenance
			if err := json.Unmarshal(payload, &audit); err != nil {
				t.Fatal(err)
			}
			audit.Kind = "remove"
			payload, _ = json.Marshal(audit)
			mustWrite(t, name, string(payload))
		}},
		{"changed archived catalog", unverified, "unverified", func(t *testing.T, paths setupPaths, receipt upgradeRollingReceipt) {
			name := filepath.Join(paths.data, "agent-generation-history-"+receipt.Candidate.ID, "catalog.json")
			payload, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			var catalog agentinstall.Catalog
			if err := json.Unmarshal(payload, &catalog); err != nil {
				t.Fatal(err)
			}
			catalog.Revision++
			payload, _ = json.Marshal(catalog)
			mustWrite(t, name, string(payload))
		}},
		{"linked archive", unverified, "unverified", func(t *testing.T, paths setupPaths, receipt upgradeRollingReceipt) {
			name := filepath.Join(paths.data, "agent-generation-history-"+receipt.Candidate.ID)
			if err := os.Rename(name, name+"-moved"); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(name+"-moved", name); err != nil {
				t.Fatal(err)
			}
		}},
		{"active catalog returned", unverified, "unverified", func(t *testing.T, paths setupPaths, _ upgradeRollingReceipt) {
			if err := os.Mkdir(filepath.Join(paths.data, agentinstall.Directory), 0700); err != nil {
				t.Fatal(err)
			}
		}},
		{"pending maintenance", unverified, "unverified", func(t *testing.T, paths setupPaths, _ upgradeRollingReceipt) {
			mustWrite(t, filepath.Join(paths.data, agentinstall.MaintenanceFile), "{}")
		}},
		{"active conversion record", unverified, "unverified", func(t *testing.T, paths setupPaths, _ upgradeRollingReceipt) {
			payload, err := os.ReadFile(filepath.Join(paths.data, plainHistoryFolder, convertedTestNode, "conversion-record.json"))
			if err != nil {
				t.Fatal(err)
			}
			mustWrite(t, filepath.Join(paths.config, plainConversionName), string(payload))
		}},
		{"unbound history", unverified, "unverified", func(t *testing.T, paths setupPaths, _ upgradeRollingReceipt) {
			stage, err := readFleetSetupRecord(paths)
			if err != nil {
				t.Fatal(err)
			}
			stage.ConversionHistoryDigest = payloadDigest([]byte("another history"))
			payload, _ := json.Marshal(stage)
			mustWrite(t, filepath.Join(paths.config, fleetSetupRecordName), string(payload))
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, paths, receipt := newConvertibleRollingFixture(t)
			if _, err := runSetup(t.Context(), f.host, f.request(t)); err != nil {
				t.Fatal(err)
			}
			if status := convertedStatus(t, paths); len(status.findings()) != 0 {
				t.Fatalf("control started unhealthy: %+v", status)
			}
			tc.damage(t, paths, receipt)
			status := convertedStatus(t, paths)
			if status.UpgradeState != tc.state || len(status.findings()) == 0 || tc.evidence != "" && !hasRollingEvidence(status, tc.evidence) {
				t.Fatalf("unsafe receipt accepted: %+v", status)
			}
		})
	}
}

func TestConvertedRollingReceiptSurvivesInterruptedConversion(t *testing.T) {
	for _, boundary := range []string{"convert:quiescent", "convert:history", "conversion:catalog_retired", "stage-record", "committed", "activation"} {
		t.Run(boundary, func(t *testing.T) {
			f, paths, _ := newConvertibleRollingFixture(t)
			saved := rollingReceiptBytes(t, paths)
			interrupted := errors.New("injected interruption")
			reached := false
			stop := func(step string) error {
				if step == boundary {
					reached = true
					return interrupted
				}
				return nil
			}
			request := f.request(t)
			request.afterFleetStep, f.host.maintenanceStep = stop, stop
			request.beforeService = func(int) error { return stop("activation") }
			if _, err := runSetup(t.Context(), f.host, request); err == nil || !reached {
				t.Fatalf("interruption reached=%t err=%v", reached, err)
			}
			if !bytes.Equal(saved, rollingReceiptBytes(t, paths)) {
				t.Fatal("interruption changed the rolling receipt")
			}
			if boundary != "convert:quiescent" {
				// Until conversion finishes, the receipt is not settled history.
				if status := convertedStatus(t, paths); status.Maintenance == nil || !hasRollingEvidence(status, "candidate primary is unverified") {
					t.Fatalf("unfinished conversion hid its receipt: %+v", status)
				}
			}
			f.host.maintenanceStep = nil
			if _, err := runSetup(t.Context(), f.host, f.request(t)); err != nil {
				t.Fatalf("resume: %v", err)
			}
			if !bytes.Equal(saved, rollingReceiptBytes(t, paths)) {
				t.Fatal("resume changed the rolling receipt")
			}
			if status := convertedStatus(t, paths); status.UpgradeState != "" || len(status.findings()) != 0 {
				t.Fatalf("resumed conversion remains unhealthy: %+v", status)
			}
		})
	}
}
