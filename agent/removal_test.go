package agent

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/internal/testwait"
	"github.com/Derek-X-Wang/wefty/l1"
	workloadrunner "github.com/Derek-X-Wang/wefty/runner"
)

func TestRemovalControllerPersistsReapsDeletesThenAcknowledges(t *testing.T) {
	directive := l1.RemovalDirective{
		JobID: "service-remove-order", BoundNodeID: "node-remove-order",
		Kind:              contract.JobKindProcess,
		RemovalGeneration: 3, CleanupFence: "cleanup-fence", RootInstanceID: "root-instance",
	}
	var stages []string
	controller := &removalController{nodeID: directive.BoundNodeID}
	controller.beginRemoval = func(_ context.Context, removal localRemoval) error {
		if removal.processTreeReaped {
			t.Fatal("removal was locally persisted only after the process tree was reaped")
		}
		stages = append(stages, "persist")
		return nil
	}
	controller.reapService = func(context.Context, string, string, []workloadrunner.RuntimeResourceManifest) (workloadrunner.ReapReceipt, error) {
		stages = append(stages, "withdraw-and-reap")
		return workloadrunner.ReapReceipt{RuntimeQuiesced: true, Evidence: workloadrunner.ReapEvidenceAttempt}, nil
	}
	controller.purgeJob = func(context.Context, string) error {
		stages = append(stages, "purge-spool")
		return nil
	}
	controller.removeResource = func(_ context.Context, removal localRemoval) error {
		if !removal.processTreeReaped {
			t.Fatal("managed deletion was invoked without positive reap evidence")
		}
		stages = append(stages, "managedroot-remove")
		return nil
	}
	controller.releaseImagePin = func(context.Context, string) error {
		stages = append(stages, "release-image-pin")
		return nil
	}
	controller.ackRemoval = func(context.Context, localRemoval) error {
		stages = append(stages, "acknowledge")
		return nil
	}
	controller.finishRemoval = func(context.Context, localRemoval) error {
		stages = append(stages, "release-local-record")
		return nil
	}

	if err := controller.process(context.Background(), directive); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"persist", "withdraw-and-reap", "purge-spool", "managedroot-remove", "release-image-pin", "acknowledge", "release-local-record",
	}
	if !reflect.DeepEqual(stages, want) {
		t.Fatalf("removal stages = %v, want %v", stages, want)
	}
}

func TestComputerRemovalDeletesDiskBeforeAcknowledgement(t *testing.T) {
	directive := l1.RemovalDirective{JobID: "computer-job", BoundNodeID: "node", Kind: contract.JobKindOCI, RemovalGeneration: 4, CleanupFence: "cleanup", RootInstanceID: "root",
		ComputerStorage:            &l1.ComputerStorageClaim{ComputerID: "computer", StorageID: "storage", StorageGeneration: 2},
		ComputerStorageGenerations: &l1.ComputerStorageGenerationClaims{Generations: []l1.ComputerStorageGenerationClaim{{ComputerID: "computer", StorageID: "storage", StorageGeneration: 2, DiskBytes: 8 << 30}}}}
	var stages []string
	storage := &workloadrunner.ComputerStorage{ComputerID: "computer", StorageID: "storage", StorageGeneration: 2, DiskBytes: 8 << 30}
	attempt := testRuntimeResourceManifest(directive.JobID, "legacy-attempt")
	attempt.ServiceDataVolume = ""
	attempt.ServiceDataOwnerRecord = ""
	attempt.ComputerStorage = storage
	manifest := runtimeRemovalManifest{Version: 1, JobID: directive.JobID, RemovalGeneration: directive.RemovalGeneration,
		Attempts: []workloadrunner.RuntimeResourceManifest{attempt}}
	var frozen bool
	controller := &removalController{nodeID: "node", bootSessionID: "boot"}
	controller.beginRemoval = func(context.Context, localRemoval) error { return nil }
	controller.loadRuntimeRemoval = func(context.Context, string) (runtimeRemovalRecord, bool, error) {
		if !frozen {
			return runtimeRemovalRecord{}, false, nil
		}
		return runtimeRemovalRecord{removal: localRemoval{jobID: directive.JobID, kind: contract.JobKindOCI, generation: directive.RemovalGeneration, cleanupFence: directive.CleanupFence, rootInstanceID: directive.RootInstanceID}, manifest: manifest, phase: runtimeRemovalPrepared}, true, nil
	}
	controller.reconstructRuntime = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) ([]workloadrunner.RuntimeResourceManifest, error) {
		stages = append(stages, "scan")
		return manifest.Attempts, nil
	}
	controller.persistRuntimeRemoval = func(_ context.Context, _ localRemoval, attempts []workloadrunner.RuntimeResourceManifest) error {
		stages = append(stages, "freeze")
		if !reflect.DeepEqual(attempts, manifest.Attempts) {
			t.Fatalf("persisted Computer inventory = %+v", attempts)
		}
		frozen = true
		return nil
	}
	controller.reapService = func(context.Context, string, string, []workloadrunner.RuntimeResourceManifest) (workloadrunner.ReapReceipt, error) {
		stages = append(stages, "reap")
		return workloadrunner.ReapReceipt{RuntimeQuiesced: true, Evidence: workloadrunner.ReapEvidenceAttempt, BootSessionID: "boot"}, nil
	}
	controller.recordRuntimeQuiesced = func(context.Context, localRemoval, workloadrunner.ReapReceipt) error { return nil }
	controller.recordRuntimeAttested = func(context.Context, localRemoval, workloadrunner.RuntimeRemovalAttestation) error { return nil }
	controller.purgeJob = func(context.Context, string) error { return nil }
	controller.removeResource = func(context.Context, localRemoval) error { stages = append(stages, "managed"); return nil }
	controller.finalizeVolumes = func(_ context.Context, request workloadrunner.ManagedVolumeFinalizationRequest) error {
		stages = append(stages, "disk")
		if request.Removal == nil || request.Removal.CleanupFence != directive.CleanupFence || len(request.Volumes) != 1 || request.Volumes[0].ComputerStorage.StorageGeneration != 2 {
			t.Fatalf("Computer finalization request = %+v", request)
		}
		return nil
	}
	controller.deleteRuntimeData = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) error {
		stages = append(stages, "delete-data")
		return nil
	}
	controller.attestRuntimeRemoval = func(_ context.Context, request workloadrunner.RuntimeRemovalProofRequest) (workloadrunner.RuntimeRemovalAttestation, error) {
		stages = append(stages, "attest")
		classes := make(map[workloadrunner.RuntimeRemovalResourceClass]bool)
		for _, resource := range request.Attempts[0].RemovalResources() {
			classes[resource.Class] = true
		}
		for _, class := range []workloadrunner.RuntimeRemovalResourceClass{
			workloadrunner.RuntimeRemovalComputerDiskImage, workloadrunner.RuntimeRemovalComputerDiskAllocation,
			workloadrunner.RuntimeRemovalComputerDiskQuota, workloadrunner.RuntimeRemovalComputerDiskManifest,
			workloadrunner.RuntimeRemovalComputerDiskMount, workloadrunner.RuntimeRemovalComputerDiskLoop,
			workloadrunner.RuntimeRemovalComputerAttachment, workloadrunner.RuntimeRemovalComputerResetManifest,
			workloadrunner.RuntimeRemovalComputerQuarantine,
		} {
			if !classes[class] {
				t.Fatalf("Computer attestation omitted class %q: %+v", class, request.Attempts[0].RemovalResources())
			}
		}
		if classes[workloadrunner.RuntimeRemovalServiceData] || classes[workloadrunner.RuntimeRemovalServiceDataRecord] {
			t.Fatalf("Computer attestation included service-data classes: %+v", request.Attempts[0].RemovalResources())
		}
		manifest := runtimeRemovalManifest{Version: 1, JobID: request.JobID, RemovalGeneration: request.RemovalGeneration,
			Attempts: request.Attempts}
		return testRuntimeRemovalAttestation(manifest), nil
	}
	controller.ackRemoval = func(context.Context, localRemoval) error { stages = append(stages, "ack"); return nil }
	controller.finishRemoval = func(context.Context, localRemoval) error { return nil }
	if err := controller.process(t.Context(), directive); err != nil {
		t.Fatal(err)
	}
	if want := []string{"scan", "scan", "freeze", "reap", "managed", "disk", "delete-data", "attest", "ack"}; !reflect.DeepEqual(stages, want) {
		t.Fatalf("Computer removal stages = %v, want %v", stages, want)
	}
}

func TestComputerRemovalPublishesTypedCleanupQuarantineWithoutSuccessAcknowledgement(t *testing.T) {
	removal := localRemoval{jobID: "computer-job", kind: contract.JobKindOCI, generation: 4,
		cleanupFence: "cleanup", rootInstanceID: "root", processTreeReaped: true}
	storage := &workloadrunner.ComputerStorage{ComputerID: "computer", StorageID: "storage", StorageGeneration: 2, DiskBytes: 8 << 30}
	receipt := workloadrunner.ManagedVolumeQuarantineReceipt{
		Kind: "managed_volume_cleanup_quarantined", ReceiptID: "remove-quarantine", VolumeKind: workloadrunner.ManagedVolumeComputerDisk,
		ComputerStorage: *storage,
		Removal: workloadrunner.ManagedVolumeRemovalAuthority{NodeID: "node", BootSessionID: "boot", JobID: removal.jobID,
			RemovalGeneration: removal.generation, CleanupFence: removal.cleanupFence},
		FailureReason: "operation_failed", Attempts: 3,
	}
	cleanupErr := &workloadrunner.ManagedVolumeCleanupQuarantinedError{Receipt: receipt}
	quarantineAcknowledged, successAcknowledged := false, false
	controller := &removalController{nodeID: "node", bootSessionID: "boot"}
	controller.purgeJob = func(context.Context, string) error { return nil }
	controller.removeResource = func(context.Context, localRemoval) error { return nil }
	controller.finalizeVolumes = func(context.Context, workloadrunner.ManagedVolumeFinalizationRequest) error { return cleanupErr }
	controller.ackRemovalQuarantine = func(_ context.Context, gotRemoval localRemoval, gotErr error) error {
		var quarantined *workloadrunner.ManagedVolumeCleanupQuarantinedError
		if gotRemoval.jobID != removal.jobID || !errors.As(gotErr, &quarantined) || quarantined.Receipt.ReceiptID != receipt.ReceiptID {
			t.Fatalf("quarantine acknowledgement = removal %+v err %#v", gotRemoval, gotErr)
		}
		quarantineAcknowledged = true
		return nil
	}
	controller.ackRemoval = func(context.Context, localRemoval) error { successAcknowledged = true; return nil }
	record := runtimeRemovalRecord{removal: removal, phase: runtimeRemovalQuarantined}
	err := controller.completeLocalRemoval(t.Context(), removal, &record, []*workloadrunner.ComputerStorage{storage})
	var quarantined *workloadrunner.ManagedVolumeCleanupQuarantinedError
	if !errors.As(err, &quarantined) || !quarantineAcknowledged || successAcknowledged {
		t.Fatalf("quarantined removal = err %#v quarantine_ack=%t success_ack=%t", err, quarantineAcknowledged, successAcknowledged)
	}
}

func TestComputerRemovalRejectsNonOCIKind(t *testing.T) {
	controller := &removalController{nodeID: "node"}
	began := false
	controller.beginRemoval = func(context.Context, localRemoval) error { began = true; return nil }
	err := controller.process(t.Context(), l1.RemovalDirective{
		JobID: "computer-job", BoundNodeID: "node", Kind: contract.JobKindProcess,
		RemovalGeneration: 1, CleanupFence: "cleanup", RootInstanceID: "root",
		ComputerStorage: &l1.ComputerStorageClaim{ComputerID: "computer", StorageID: "storage", StorageGeneration: 1},
	})
	if err == nil || began {
		t.Fatalf("Computer/process pairing = err %v began=%t", err, began)
	}
}

func TestFrozenRuntimeRemovalRejectsNonOCIKindBeforeReap(t *testing.T) {
	directive := l1.RemovalDirective{
		JobID: "process-with-oci-manifest", BoundNodeID: "node", Kind: contract.JobKindProcess,
		RemovalGeneration: 1, CleanupFence: "cleanup", RootInstanceID: "root",
	}
	manifest := runtimeRemovalManifest{Version: 1, JobID: directive.JobID, RemovalGeneration: directive.RemovalGeneration,
		Attempts: []workloadrunner.RuntimeResourceManifest{testRuntimeResourceManifest(directive.JobID, "attempt")}}
	reaped := false
	controller := &removalController{nodeID: directive.BoundNodeID}
	controller.beginRemoval = func(context.Context, localRemoval) error { return nil }
	controller.loadRuntimeRemoval = func(context.Context, string) (runtimeRemovalRecord, bool, error) {
		return runtimeRemovalRecord{manifest: manifest, phase: runtimeRemovalPrepared}, true, nil
	}
	controller.reapService = func(context.Context, string, string, []workloadrunner.RuntimeResourceManifest) (workloadrunner.ReapReceipt, error) {
		reaped = true
		return workloadrunner.ReapReceipt{}, nil
	}

	err := controller.process(t.Context(), directive)
	if err == nil || !strings.Contains(err.Error(), "requires OCI workload kind") || reaped {
		t.Fatalf("process removal with frozen OCI inventory = err %v reaped=%t", err, reaped)
	}
}

func TestComputerRemovalResumesFromDurableAttestationWithoutRepeatingHelperDeletion(t *testing.T) {
	removal := localRemoval{jobID: "computer-job", kind: contract.JobKindOCI, generation: 4, cleanupFence: "cleanup", rootInstanceID: "root", processTreeReaped: true}
	storage := &workloadrunner.ComputerStorage{ComputerID: "computer", StorageID: "storage", StorageGeneration: 2, DiskBytes: 8 << 30}
	record := runtimeRemovalRecord{
		removal: removal, phase: runtimeRemovalComplete,
		manifest: runtimeRemovalManifest{Version: 1, JobID: removal.jobID, RemovalGeneration: removal.generation,
			Attempts: []workloadrunner.RuntimeResourceManifest{{ComputerStorage: storage}}},
	}
	var stages []string
	controller := &removalController{managed: &resumedManagedResource{}, nodeID: "node", bootSessionID: "new-boot"}
	controller.listRuntimeRemovals = func(context.Context) ([]runtimeRemovalRecord, error) { return []runtimeRemovalRecord{record}, nil }
	controller.purgeJob = func(context.Context, string) error { return nil }
	controller.removeResource = func(context.Context, localRemoval) error { return nil }
	controller.finalizeVolumes = func(_ context.Context, request workloadrunner.ManagedVolumeFinalizationRequest) error {
		t.Fatalf("durably attested removal repeated Computer deletion: %+v", request)
		return errors.New("unreachable")
	}
	controller.ackRemoval = func(context.Context, localRemoval) error { stages = append(stages, "ack"); return nil }
	controller.finishRemoval = func(context.Context, localRemoval) error { return nil }
	if err := controller.resume(t.Context()); err != nil {
		t.Fatal(err)
	}
	if want := []string{"ack"}; !reflect.DeepEqual(stages, want) {
		t.Fatalf("resumed Computer removal stages = %v, want %v", stages, want)
	}
}

func TestServiceRemovalResumesAfterAttestationCrash(t *testing.T) {
	removal := testRuntimeRemoval("attestation-crash-job")
	manifest := runtimeRemovalManifest{
		Version: 1, JobID: removal.jobID, RemovalGeneration: removal.generation,
		Attempts: []workloadrunner.RuntimeResourceManifest{testRuntimeResourceManifest(removal.jobID, "attempt")},
	}
	record := runtimeRemovalRecord{
		removal: removal, phase: runtimeRemovalQuarantined, manifest: manifest,
		receipt: workloadrunner.ReapReceipt{RuntimeQuiesced: true, Evidence: workloadrunner.ReapEvidencePriorBootOCISweep,
			BootSessionID: "prior-boot", SweepEpoch: "sweep", HelperGeneration: 2},
	}
	attestCalls := 0
	acknowledged := false
	controller := &removalController{managed: &resumedManagedResource{}, nodeID: "node", bootSessionID: "replacement-boot"}
	controller.listRuntimeRemovals = func(context.Context) ([]runtimeRemovalRecord, error) { return []runtimeRemovalRecord{record}, nil }
	controller.purgeJob = func(context.Context, string) error { return nil }
	controller.removeResource = func(context.Context, localRemoval) error { return nil }
	controller.deleteRuntimeData = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) error { return nil }
	controller.attestRuntimeRemoval = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) (workloadrunner.RuntimeRemovalAttestation, error) {
		attestCalls++
		if attestCalls == 1 {
			return workloadrunner.RuntimeRemovalAttestation{}, errInjectedRuntimeRemovalCrash
		}
		return testRuntimeRemovalAttestation(manifest), nil
	}
	controller.recordRuntimeAttested = func(context.Context, localRemoval, workloadrunner.RuntimeRemovalAttestation) error {
		record.phase = runtimeRemovalComplete
		return nil
	}
	controller.releaseImagePin = func(context.Context, string) error { return nil }
	controller.ackRemoval = func(context.Context, localRemoval) error { acknowledged = true; return nil }
	controller.finishRemoval = func(context.Context, localRemoval) error { return nil }

	if err := controller.resume(t.Context()); !errors.Is(err, errInjectedRuntimeRemovalCrash) || acknowledged {
		t.Fatalf("attestation crash = err %v acknowledged %t", err, acknowledged)
	}
	if err := controller.resume(t.Context()); err != nil || !acknowledged || attestCalls != 2 {
		t.Fatalf("attestation resume = err %v acknowledged %t calls %d", err, acknowledged, attestCalls)
	}
}

func TestComputerRemovalAcceptsHistoricalGenerationsAndIgnoresIntentRevisionIdentity(t *testing.T) {
	manifest := runtimeRemovalManifest{Version: 1, JobID: "computer-job", RemovalGeneration: 1,
		Attempts: []workloadrunner.RuntimeResourceManifest{
			{ComputerStorage: &workloadrunner.ComputerStorage{ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, IntentRevision: 1, DiskBytes: 8 << 30}},
			{ComputerStorage: &workloadrunner.ComputerStorage{ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, IntentRevision: 4, DiskBytes: 8 << 30}},
			{ComputerStorage: &workloadrunner.ComputerStorage{ComputerID: "computer", StorageID: "storage", StorageGeneration: 2, IntentRevision: 7, DiskBytes: 8 << 30}},
		}}
	storages, err := removalComputerStorages(manifest, []l1.ComputerStorageGenerationClaim{
		{ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, DiskBytes: 8 << 30},
		{ComputerID: "computer", StorageID: "storage", StorageGeneration: 2, DiskBytes: 8 << 30},
		{ComputerID: "computer", StorageID: "storage", StorageGeneration: 3, DiskBytes: 8 << 30},
	})
	if err != nil || len(storages) != 3 {
		t.Fatalf("historical Computer Storage identities = %+v err=%v", storages, err)
	}
	for index, generation := range []int64{1, 2, 3} {
		if storages[index].StorageGeneration != generation {
			t.Fatalf("generation[%d] = %+v", index, storages[index])
		}
	}
}

func TestComputerRemovalRuntimeReapCoversHistoricalStorageCleanup(t *testing.T) {
	removal := localRemoval{jobID: "computer-job", kind: contract.JobKindOCI, generation: 1, rootInstanceID: "root", cleanupFence: "cleanup"}
	current := &workloadrunner.ComputerStorage{ComputerID: "computer", StorageID: "storage", StorageGeneration: 3, DiskBytes: 8 << 30}
	attempt := testRuntimeResourceManifest(removal.jobID, "attempt")
	attempt.ServiceDataVolume = ""
	attempt.ServiceDataOwnerRecord = ""
	attempt.ComputerStorage = current
	manifest := runtimeRemovalManifest{Version: 1, JobID: removal.jobID, RemovalGeneration: removal.generation,
		Attempts: []workloadrunner.RuntimeResourceManifest{attempt}}
	record := runtimeRemovalRecord{removal: removal, manifest: manifest, phase: runtimeRemovalQuarantined,
		receipt: workloadrunner.ReapReceipt{RuntimeQuiesced: true, Evidence: workloadrunner.ReapEvidenceAttempt, BootSessionID: "boot"}}
	storages := []*workloadrunner.ComputerStorage{
		{ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, DiskBytes: 8 << 30},
		{ComputerID: "computer", StorageID: "storage", StorageGeneration: 2, DiskBytes: 8 << 30},
		current,
	}
	acknowledged := false
	controller := &removalController{nodeID: "node", bootSessionID: "boot"}
	controller.purgeJob = func(context.Context, string) error { return nil }
	controller.removeResource = func(context.Context, localRemoval) error { return nil }
	controller.finalizeVolumes = func(_ context.Context, request workloadrunner.ManagedVolumeFinalizationRequest) error {
		if len(request.Volumes) != len(storages) {
			t.Fatalf("historical Computer Storage finalization count = %d, want %d", len(request.Volumes), len(storages))
		}
		return nil
	}
	controller.deleteRuntimeData = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) error { return nil }
	controller.attestRuntimeRemoval = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) (workloadrunner.RuntimeRemovalAttestation, error) {
		return testRuntimeRemovalAttestation(manifest), nil
	}
	controller.recordRuntimeAttested = func(context.Context, localRemoval, workloadrunner.RuntimeRemovalAttestation) error { return nil }
	controller.ackRemoval = func(context.Context, localRemoval) error { acknowledged = true; return nil }
	controller.finishRemoval = func(context.Context, localRemoval) error { return nil }

	if err := controller.completeLocalRemoval(t.Context(), removal, &record, storages); err != nil {
		t.Fatal(err)
	}
	if !acknowledged {
		t.Fatal("runtime-reaped Computer removal was not acknowledged")
	}
}

func TestComputerRemovalNoRuntimeReceiptRequiresEveryClaimedStorage(t *testing.T) {
	for _, tc := range []struct {
		name    string
		proven  l1.ComputerStorageGenerationClaim
		missing l1.ComputerStorageGenerationClaim
	}{
		{
			name:    "historical generation",
			proven:  l1.ComputerStorageGenerationClaim{ComputerID: "computer", StorageID: "storage", StorageGeneration: 2, DiskBytes: 8 << 30},
			missing: l1.ComputerStorageGenerationClaim{ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, DiskBytes: 8 << 30},
		},
		{
			name:    "superseded clone destination",
			proven:  l1.ComputerStorageGenerationClaim{ComputerID: "source-a", StorageID: "storage-a", StorageGeneration: 1, DiskBytes: 8 << 30},
			missing: l1.ComputerStorageGenerationClaim{ComputerID: "clone-b", StorageID: "storage-b", StorageGeneration: 1, DiskBytes: 8 << 30},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			removal := localRemoval{jobID: "prepared-computer", kind: contract.JobKindOCI, generation: 1, rootInstanceID: "root", cleanupFence: "cleanup"}
			storage := computerStoragesFromClaims([]l1.ComputerStorageGenerationClaim{tc.proven})[0]
			attempt := workloadrunner.RuntimeResourceManifest{Version: 1, RuntimeKind: contract.JobKindOCI, NodeID: "node", BootSessionID: "boot",
				JobID: removal.jobID, AttemptID: contract.StorageOnlyRemovalAttemptID(storage.StorageGeneration), FencingToken: removal.cleanupFence,
				WorkloadClass: contract.JobClassService, RemovalGeneration: "1", StorageOnly: true, ComputerStorage: storage,
				StoragePreparation: &contract.ComputerStoragePreparationWitness{Kind: contract.ComputerStorageCopyVerifiedKind, ReceiptID: "receipt", NodeID: "node",
					RootInstanceID: removal.rootInstanceID, JobID: removal.jobID, ComputerID: storage.ComputerID, StorageID: storage.StorageID,
					StorageGeneration: storage.StorageGeneration, Revision: 1, Fence: "copy", HelperGeneration: 1}}
			if err := validateRuntimeResourceManifest(attempt); err != nil {
				t.Fatalf("invalid frozen Storage proof: %v", err)
			}
			manifest := runtimeRemovalManifest{Version: 1, JobID: removal.jobID, RemovalGeneration: removal.generation,
				Attempts: []workloadrunner.RuntimeResourceManifest{attempt}}
			receipt, ok := storageOnlyAttemptsReceipt(removal.jobID, "boot", manifest.Attempts)
			if !ok || receipt.Evidence != workloadrunner.ReapEvidenceNoRuntime {
				t.Fatalf("Storage-only proof did not establish no runtime: %+v", receipt)
			}
			record := runtimeRemovalRecord{removal: removal, manifest: manifest, phase: runtimeRemovalQuarantined, receipt: receipt}
			storages, err := removalComputerStorages(manifest, []l1.ComputerStorageGenerationClaim{tc.proven, tc.missing})
			if err != nil || len(storages) != 2 {
				t.Fatalf("claimed Storage identities = %+v err=%v", storages, err)
			}
			purged, finalized, acknowledged := false, false, false
			controller := &removalController{nodeID: "node", bootSessionID: "boot"}
			controller.purgeJob = func(context.Context, string) error { purged = true; return nil }
			controller.finalizeVolumes = func(context.Context, workloadrunner.ManagedVolumeFinalizationRequest) error {
				finalized = true
				return nil
			}
			controller.ackRemoval = func(context.Context, localRemoval) error { acknowledged = true; return nil }

			err = controller.completeLocalRemoval(t.Context(), removal, &record, storages)
			if err == nil || !strings.Contains(err.Error(), "lacks helper inventory") || purged || finalized || acknowledged {
				t.Fatalf("incomplete no-runtime inventory = err %v purged=%t finalized=%t acknowledged=%t", err, purged, finalized, acknowledged)
			}
		})
	}
}

func TestLegacyNeverRunComputerRemovalSurvivesRetiredAbsentGeneration(t *testing.T) {
	removal := localRemoval{jobID: "prepared-computer", kind: contract.JobKindOCI, generation: 3, rootInstanceID: "root", cleanupFence: "cleanup"}
	storages := []*workloadrunner.ComputerStorage{
		{ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, DiskBytes: 8 << 30},
		{ComputerID: "computer", StorageID: "storage", StorageGeneration: 2, DiskBytes: 8 << 30},
	}
	absent := workloadrunner.RuntimeResourceManifest{
		Version: 1, RuntimeKind: contract.JobKindOCI, NodeID: "node", BootSessionID: "boot", JobID: removal.jobID,
		AttemptID: contract.StorageAbsentRemovalAttemptID(1), FencingToken: removal.cleanupFence,
		WorkloadClass: contract.JobClassService, RemovalGeneration: "3", ComputerStorage: storages[0],
		StorageOnly: true, StorageAbsent: true,
	}
	prepared := workloadrunner.RuntimeResourceManifest{
		Version: 1, RuntimeKind: contract.JobKindOCI, NodeID: "node", BootSessionID: "boot", JobID: removal.jobID,
		AttemptID: contract.StorageOnlyRemovalAttemptID(2), FencingToken: removal.cleanupFence,
		WorkloadClass: contract.JobClassService, RemovalGeneration: "3", ComputerStorage: storages[1], StorageOnly: true,
		StoragePreparation: &contract.ComputerStoragePreparationWitness{
			Kind: contract.ComputerStorageResetVerifiedKind, ReceiptID: "reset-receipt", NodeID: "node", RootInstanceID: removal.rootInstanceID,
			JobID: removal.jobID, ComputerID: "computer", StorageID: "storage", StorageGeneration: 2,
			Revision: 2, Fence: "reset", HelperGeneration: 1,
		},
	}
	directive := l1.RemovalDirective{
		JobID: removal.jobID, BoundNodeID: "node", Kind: removal.kind, RemovalGeneration: removal.generation,
		CleanupFence: removal.cleanupFence, RootInstanceID: removal.rootInstanceID,
		ComputerStorageGenerations: &l1.ComputerStorageGenerationClaims{Generations: []l1.ComputerStorageGenerationClaim{
			{ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, DiskBytes: 8 << 30},
			{ComputerID: "computer", StorageID: "storage", StorageGeneration: 2, DiskBytes: 8 << 30},
		}},
	}
	var record runtimeRemovalRecord
	found := false
	var requests []*workloadrunner.ComputerStorage
	acknowledged := false
	controller := &removalController{nodeID: "node", bootSessionID: "boot"}
	controller.beginRemoval = func(context.Context, localRemoval) error { return nil }
	controller.loadRuntimeRemoval = func(context.Context, string) (runtimeRemovalRecord, bool, error) { return record, found, nil }
	controller.reconstructRuntime = func(_ context.Context, request workloadrunner.RuntimeRemovalProofRequest) ([]workloadrunner.RuntimeResourceManifest, error) {
		requests = append(requests, request.ComputerStorage)
		if request.ComputerStorage == nil {
			return nil, nil
		}
		switch request.ComputerStorage.StorageGeneration {
		case 1:
			return []workloadrunner.RuntimeResourceManifest{absent}, nil
		case 2:
			return []workloadrunner.RuntimeResourceManifest{prepared}, nil
		default:
			return nil, errors.New("unexpected Storage generation")
		}
	}
	controller.persistRuntimeRemoval = func(_ context.Context, got localRemoval, attempts []workloadrunner.RuntimeResourceManifest) error {
		manifest := runtimeRemovalManifest{Version: 1, JobID: got.jobID, RemovalGeneration: got.generation, Attempts: slices.Clone(attempts)}
		slices.SortFunc(manifest.Attempts, func(left, right workloadrunner.RuntimeResourceManifest) int {
			return strings.Compare(left.AttemptID, right.AttemptID)
		})
		record = runtimeRemovalRecord{removal: got, manifest: manifest, phase: runtimeRemovalPrepared}
		found = true
		return nil
	}
	controller.reapService = func(_ context.Context, jobID, _ string, attempts []workloadrunner.RuntimeResourceManifest) (workloadrunner.ReapReceipt, error) {
		receipt, ok := storageOnlyAttemptsReceipt(jobID, "boot", attempts)
		if !ok {
			return workloadrunner.ReapReceipt{}, errors.New("typed Storage inventory did not prove no runtime")
		}
		return receipt, nil
	}
	controller.recordRuntimeQuiesced = func(_ context.Context, _ localRemoval, receipt workloadrunner.ReapReceipt) error {
		record.phase = runtimeRemovalQuarantined
		record.receipt = receipt
		return nil
	}
	controller.purgeJob = func(context.Context, string) error { return nil }
	controller.removeResource = func(context.Context, localRemoval) error {
		t.Fatal("never-run Computer attempted managed service-resource deletion")
		return nil
	}
	controller.finalizeVolumes = func(_ context.Context, request workloadrunner.ManagedVolumeFinalizationRequest) error {
		if len(request.Volumes) != 2 {
			t.Fatalf("finalized Storage generations = %d, want 2", len(request.Volumes))
		}
		if !request.Volumes[0].StorageAbsent || request.Volumes[1].StorageAbsent {
			t.Fatalf("frozen per-generation absence was lost or widened: %+v", request.Volumes)
		}
		return nil
	}
	controller.deleteRuntimeData = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) error { return nil }
	controller.attestRuntimeRemoval = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) (workloadrunner.RuntimeRemovalAttestation, error) {
		return testRuntimeRemovalAttestation(record.manifest), nil
	}
	controller.recordRuntimeAttested = func(context.Context, localRemoval, workloadrunner.RuntimeRemovalAttestation) error { return nil }
	controller.ackRemoval = func(context.Context, localRemoval) error { acknowledged = true; return nil }
	controller.finishRemoval = func(context.Context, localRemoval) error { return nil }
	if err := controller.process(t.Context(), directive); err != nil {
		t.Fatal(err)
	}
	if !acknowledged || len(requests) != 3 || requests[0] != nil || requests[1].StorageGeneration != 1 || requests[2].StorageGeneration != 2 {
		t.Fatalf("legacy reconstruction requests=%+v acknowledged=%t", requests, acknowledged)
	}
}

func TestLegacyRemovalReconstructionDeduplicatesOnlyIdenticalAuthorities(t *testing.T) {
	removal := localRemoval{jobID: "legacy-computer", generation: 2, rootInstanceID: "root", cleanupFence: "cleanup"}
	storages := []*workloadrunner.ComputerStorage{
		{ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, DiskBytes: 8 << 30},
		{ComputerID: "computer", StorageID: "storage", StorageGeneration: 2, DiskBytes: 8 << 30},
	}
	authority := testRuntimeResourceManifest(removal.jobID, "attempt")
	var persisted []workloadrunner.RuntimeResourceManifest
	calls := 0
	controller := &removalController{nodeID: "node", bootSessionID: "boot"}
	controller.reconstructRuntime = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) ([]workloadrunner.RuntimeResourceManifest, error) {
		calls++
		return []workloadrunner.RuntimeResourceManifest{authority}, nil
	}
	controller.persistRuntimeRemoval = func(_ context.Context, _ localRemoval, attempts []workloadrunner.RuntimeResourceManifest) error {
		persisted = slices.Clone(attempts)
		return nil
	}
	controller.loadRuntimeRemoval = func(context.Context, string) (runtimeRemovalRecord, bool, error) {
		return runtimeRemovalRecord{manifest: runtimeRemovalManifest{Attempts: slices.Clone(persisted)}}, true, nil
	}
	record, err := controller.reconstructAndPersistRuntimeRemoval(t.Context(), removal, storages)
	if err != nil || calls != 3 || len(record.manifest.Attempts) != 1 {
		t.Fatalf("identical legacy authorities = calls:%d attempts:%+v err:%v", calls, record.manifest.Attempts, err)
	}

	calls = 0
	controller.reconstructRuntime = func(_ context.Context, request workloadrunner.RuntimeRemovalProofRequest) ([]workloadrunner.RuntimeResourceManifest, error) {
		calls++
		candidate := authority
		if request.ComputerStorage != nil && request.ComputerStorage.StorageGeneration == 2 {
			candidate.LeaseID = "conflicting-lease"
		}
		return []workloadrunner.RuntimeResourceManifest{candidate}, nil
	}
	if _, err := controller.reconstructAndPersistRuntimeRemoval(t.Context(), removal, storages); err == nil || !strings.Contains(err.Error(), "conflicting duplicate attempt") {
		t.Fatalf("conflicting legacy authority = calls:%d err:%v", calls, err)
	}
}

func TestLegacyComputerRemovalRefusesEmptyJobAndGenerationInventories(t *testing.T) {
	removal := localRemoval{jobID: "detached-computer", generation: 2, rootInstanceID: "root", cleanupFence: "cleanup"}
	storages := []*workloadrunner.ComputerStorage{{
		ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, DiskBytes: 8 << 30,
	}}
	persisted := false
	controller := &removalController{nodeID: "node", bootSessionID: "boot"}
	controller.reconstructRuntime = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) ([]workloadrunner.RuntimeResourceManifest, error) {
		return nil, nil
	}
	controller.persistRuntimeRemoval = func(context.Context, localRemoval, []workloadrunner.RuntimeResourceManifest) error {
		persisted = true
		return nil
	}
	controller.loadRuntimeRemoval = func(context.Context, string) (runtimeRemovalRecord, bool, error) {
		return runtimeRemovalRecord{}, false, nil
	}

	_, err := controller.reconstructAndPersistRuntimeRemoval(t.Context(), removal, storages)
	if err == nil || !strings.Contains(err.Error(), "found neither runtime authority nor Storage evidence") || persisted {
		t.Fatalf("empty legacy Computer reconstruction = err:%v persisted:%t", err, persisted)
	}
}

// A stopped Computer whose Job L1 replaced, and which never ran, has no
// runtime removal for its current Job, and the helper finds no Storage
// evidence it can name for that Job yet (#1611). The removal must refuse with
// that explicit error on every pass and go through the same failure handling
// as the refresh path, not return the reconstruction error past it (#1607).
func TestComputerRemovalReconstructionFailureGoesThroughFailureHandling(t *testing.T) {
	controller := &removalController{nodeID: "node", bootSessionID: "boot"}
	controller.beginRemoval = func(context.Context, localRemoval) error { return nil }
	controller.loadRuntimeRemoval = func(context.Context, string) (runtimeRemovalRecord, bool, error) {
		return runtimeRemovalRecord{}, false, nil
	}
	controller.reconstructRuntime = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) ([]workloadrunner.RuntimeResourceManifest, error) {
		return nil, nil
	}
	controller.persistRuntimeRemoval = func(context.Context, localRemoval, []workloadrunner.RuntimeResourceManifest) error {
		t.Fatal("an empty reconstruction must not persist a removal manifest")
		return nil
	}
	controller.recordRemovalFailure = func(context.Context, localRemoval, string, string) error { return nil }
	untyped := 0
	controller.recordUntypedFailure = func(context.Context, localRemoval) error {
		untyped++
		return nil
	}
	directive := l1.RemovalDirective{
		JobID: "rotated-never-ran", BoundNodeID: "node", Kind: contract.JobKindOCI, RemovalGeneration: 2,
		CleanupFence: "cleanup", RootInstanceID: "root",
		ComputerStorage: &l1.ComputerStorageClaim{ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, DiskBytes: 8 << 30},
	}
	for pass := 1; pass <= 2; pass++ {
		err := controller.process(t.Context(), directive)
		if err == nil || !strings.Contains(err.Error(), "found neither runtime authority nor Storage evidence") {
			t.Fatalf("pass %d removal = %v, want the explicit reconstruction refusal", pass, err)
		}
		if untyped != pass {
			t.Fatalf("pass %d reached failure handling %d times, want %d", pass, untyped, pass)
		}
	}
}

func TestLegacyComputerRemovalCombinesJobRuntimeWithEmptyGenerationEvidence(t *testing.T) {
	removal := localRemoval{jobID: "detached-computer", generation: 2, rootInstanceID: "root", cleanupFence: "cleanup"}
	storage := &workloadrunner.ComputerStorage{
		ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, DiskBytes: 8 << 30,
	}
	runtimeAttempt := testRuntimeResourceManifest(removal.jobID, "detached-attempt")
	var persisted []workloadrunner.RuntimeResourceManifest
	controller := &removalController{nodeID: "node", bootSessionID: "boot"}
	controller.reconstructRuntime = func(_ context.Context, request workloadrunner.RuntimeRemovalProofRequest) ([]workloadrunner.RuntimeResourceManifest, error) {
		if request.ComputerStorage == nil {
			return []workloadrunner.RuntimeResourceManifest{runtimeAttempt}, nil
		}
		return nil, nil
	}
	controller.persistRuntimeRemoval = func(_ context.Context, _ localRemoval, attempts []workloadrunner.RuntimeResourceManifest) error {
		persisted = slices.Clone(attempts)
		return nil
	}
	controller.loadRuntimeRemoval = func(context.Context, string) (runtimeRemovalRecord, bool, error) {
		return runtimeRemovalRecord{manifest: runtimeRemovalManifest{Attempts: slices.Clone(persisted)}}, true, nil
	}

	record, err := controller.reconstructAndPersistRuntimeRemoval(t.Context(), removal, []*workloadrunner.ComputerStorage{storage})
	if err != nil || len(record.manifest.Attempts) != 1 || record.manifest.Attempts[0].AttemptID != runtimeAttempt.AttemptID {
		t.Fatalf("job runtime plus empty generation evidence = %+v err:%v", record.manifest.Attempts, err)
	}
}

func TestRemovalControllerNeverAcknowledgesFailedDeletion(t *testing.T) {
	errDelete := errors.New("injected deletion failure")
	acknowledged := false
	controller := &removalController{nodeID: "node"}
	controller.beginRemoval = func(context.Context, localRemoval) error { return nil }
	controller.reapService = func(context.Context, string, string, []workloadrunner.RuntimeResourceManifest) (workloadrunner.ReapReceipt, error) {
		return workloadrunner.ReapReceipt{RuntimeQuiesced: true, Evidence: workloadrunner.ReapEvidenceAttempt}, nil
	}
	controller.purgeJob = func(context.Context, string) error { return nil }
	controller.removeResource = func(context.Context, localRemoval) error { return errDelete }
	controller.ackRemoval = func(context.Context, localRemoval) error {
		acknowledged = true
		return nil
	}
	controller.finishRemoval = func(context.Context, localRemoval) error { return nil }

	err := controller.process(context.Background(), l1.RemovalDirective{
		JobID: "service", BoundNodeID: "node", Kind: contract.JobKindProcess, RemovalGeneration: 1,
		CleanupFence: "fence", RootInstanceID: "root",
	})
	if !errors.Is(err, errDelete) || acknowledged {
		t.Fatalf("failed deletion = err %v acknowledged %t", err, acknowledged)
	}
}

func TestRemovalControllerBlocksWithoutPositiveRuntimeReceipt(t *testing.T) {
	tests := []struct {
		name    string
		receipt workloadrunner.ReapReceipt
		err     error
	}{
		{name: "missing receipt"},
		{name: "missing evidence kind", receipt: workloadrunner.ReapReceipt{RuntimeQuiesced: true}},
		{name: "refused receipt", err: errors.New("runtime refused quiescence")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			downstream := false
			controller := &removalController{nodeID: "node"}
			controller.beginRemoval = func(context.Context, localRemoval) error { return nil }
			controller.reapService = func(context.Context, string, string, []workloadrunner.RuntimeResourceManifest) (workloadrunner.ReapReceipt, error) {
				return test.receipt, test.err
			}
			controller.purgeJob = func(context.Context, string) error { downstream = true; return nil }
			controller.removeResource = func(context.Context, localRemoval) error { downstream = true; return nil }
			controller.ackRemoval = func(context.Context, localRemoval) error { downstream = true; return nil }
			controller.finishRemoval = func(context.Context, localRemoval) error { downstream = true; return nil }
			err := controller.process(context.Background(), l1.RemovalDirective{
				JobID: "service", BoundNodeID: "node", Kind: contract.JobKindProcess, RemovalGeneration: 1,
				CleanupFence: "fence", RootInstanceID: "root",
			})
			if err == nil || downstream {
				t.Fatalf("removal without receipt = err %v downstream=%t", err, downstream)
			}
		})
	}
}

func TestRemovalControllerCompletesRuntimeManifestThenDeletesAndAcknowledges(t *testing.T) {
	directive := l1.RemovalDirective{
		JobID: "oci-service", BoundNodeID: "node", Kind: contract.JobKindOCI, RemovalGeneration: 1,
		CleanupFence: "fence", RootInstanceID: "root",
	}
	var stages []string
	controller := &removalController{nodeID: directive.BoundNodeID}
	controller.beginRemoval = func(context.Context, localRemoval) error {
		stages = append(stages, "manifest")
		return nil
	}
	manifest := runtimeRemovalManifest{Version: 1, JobID: directive.JobID, RemovalGeneration: 1, Attempts: []workloadrunner.RuntimeResourceManifest{testRuntimeResourceManifest(directive.JobID, "attempt")}}
	controller.loadRuntimeRemoval = func(context.Context, string) (runtimeRemovalRecord, bool, error) {
		return runtimeRemovalRecord{removal: testRuntimeRemoval(directive.JobID), manifest: manifest, phase: runtimeRemovalPrepared}, true, nil
	}
	controller.reapService = func(context.Context, string, string, []workloadrunner.RuntimeResourceManifest) (workloadrunner.ReapReceipt, error) {
		stages = append(stages, "quiesce")
		return workloadrunner.ReapReceipt{RuntimeQuiesced: true, Evidence: workloadrunner.ReapEvidenceAttempt}, nil
	}
	controller.recordRuntimeQuiesced = func(context.Context, localRemoval, workloadrunner.ReapReceipt) error {
		stages = append(stages, "record-quiescence")
		return nil
	}
	controller.deleteRuntimeData = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) error {
		stages = append(stages, "delete-runtime-data")
		return nil
	}
	controller.attestRuntimeRemoval = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) (workloadrunner.RuntimeRemovalAttestation, error) {
		stages = append(stages, "delete-and-attest-runtime")
		return testRuntimeRemovalAttestation(manifest), nil
	}
	controller.recordRuntimeAttested = func(context.Context, localRemoval, workloadrunner.RuntimeRemovalAttestation) error {
		stages = append(stages, "record-attestation")
		return nil
	}
	controller.purgeJob = func(context.Context, string) error {
		stages = append(stages, "purge-spool")
		return nil
	}
	controller.removeResource = func(context.Context, localRemoval) error {
		stages = append(stages, "remove-resource")
		return nil
	}
	controller.releaseImagePin = func(context.Context, string) error {
		stages = append(stages, "release-image-pin")
		return nil
	}
	controller.ackRemoval = func(context.Context, localRemoval) error {
		stages = append(stages, "acknowledge")
		return nil
	}
	controller.finishRemoval = func(context.Context, localRemoval) error {
		stages = append(stages, "finish-removal")
		return nil
	}

	if err := controller.process(t.Context(), directive); err != nil {
		t.Fatal(err)
	}
	if want := []string{
		"manifest", "quiesce", "record-quiescence", "purge-spool", "remove-resource", "delete-runtime-data", "delete-and-attest-runtime", "record-attestation",
		"release-image-pin", "acknowledge", "finish-removal",
	}; !reflect.DeepEqual(stages, want) {
		t.Fatalf("OCI removal preparation stages = %v, want %v", stages, want)
	}
}

func TestRemovalControllerResumesEveryRuntimeManifestPhase(t *testing.T) {
	for _, test := range []struct {
		name       string
		phase      runtimeRemovalPhase
		wantReap   bool
		wantRecord bool
	}{
		{name: "prepared", phase: runtimeRemovalPrepared, wantReap: true, wantRecord: true},
		{name: "quarantined", phase: runtimeRemovalQuarantined},
		{name: "complete", phase: runtimeRemovalComplete},
	} {
		t.Run(test.name, func(t *testing.T) {
			removal := testRuntimeRemoval("resume-" + test.name)
			receipt := workloadrunner.ReapReceipt{
				RuntimeQuiesced: true, Evidence: workloadrunner.ReapEvidencePriorBootOCISweep,
				BootSessionID: "prior-boot", SweepEpoch: "sweep-1", HelperGeneration: 1,
			}
			manifest := runtimeRemovalManifest{Version: 1, JobID: removal.jobID, RemovalGeneration: removal.generation, Attempts: []workloadrunner.RuntimeResourceManifest{testRuntimeResourceManifest(removal.jobID, "attempt")}}
			record := runtimeRemovalRecord{removal: removal, manifest: manifest, phase: test.phase}
			if test.phase != runtimeRemovalPrepared {
				record.receipt = receipt
			}
			reaped := false
			var reapedAttempts []workloadrunner.RuntimeResourceManifest
			recorded := false
			controller := &removalController{managed: &resumedManagedResource{}}
			controller.listRuntimeRemovals = func(context.Context) ([]runtimeRemovalRecord, error) { return []runtimeRemovalRecord{record}, nil }
			controller.reapService = func(_ context.Context, _ string, _ string, attempts []workloadrunner.RuntimeResourceManifest) (workloadrunner.ReapReceipt, error) {
				reaped = true
				reapedAttempts = append([]workloadrunner.RuntimeResourceManifest(nil), attempts...)
				return receipt, nil
			}
			controller.recordRuntimeQuiesced = func(context.Context, localRemoval, workloadrunner.ReapReceipt) error {
				recorded = true
				return nil
			}
			controller.deleteRuntimeData = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) error { return nil }
			controller.attestRuntimeRemoval = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) (workloadrunner.RuntimeRemovalAttestation, error) {
				return testRuntimeRemovalAttestation(manifest), nil
			}
			controller.recordRuntimeAttested = func(context.Context, localRemoval, workloadrunner.RuntimeRemovalAttestation) error { return nil }
			controller.purgeJob = func(context.Context, string) error { return nil }
			controller.removeResource = func(context.Context, localRemoval) error { return nil }
			controller.releaseImagePin = func(context.Context, string) error { return nil }
			controller.ackRemoval = func(context.Context, localRemoval) error { return nil }
			controller.finishRemoval = func(context.Context, localRemoval) error { return nil }
			if err := controller.resume(t.Context()); err != nil {
				t.Fatal(err)
			}
			if reaped != test.wantReap || recorded != test.wantRecord {
				t.Fatalf("resume phase %s = reaped %t recorded %t, want %t/%t", test.phase, reaped, recorded, test.wantReap, test.wantRecord)
			}
			if test.wantReap && !reflect.DeepEqual(reapedAttempts, manifest.Attempts) {
				t.Fatalf("resume phase %s reaped attempts = %+v, want %+v", test.phase, reapedAttempts, manifest.Attempts)
			}
		})
	}
}

func TestRemovalControllerCrashBetweenHelperDeleteAndAttestationNeverAcknowledgesEarly(t *testing.T) {
	directive := l1.RemovalDirective{
		JobID: "oci-delete-crash", BoundNodeID: "node", Kind: contract.JobKindOCI,
		RemovalGeneration: 1, CleanupFence: "fence", RootInstanceID: "root",
	}
	removal := testRuntimeRemoval(directive.JobID)
	removal.cleanupFence = directive.CleanupFence
	removal.rootInstanceID = directive.RootInstanceID
	manifest := runtimeRemovalManifest{Version: 1, JobID: directive.JobID, RemovalGeneration: 1, Attempts: []workloadrunner.RuntimeResourceManifest{testRuntimeResourceManifest(directive.JobID, "attempt")}}
	record := runtimeRemovalRecord{removal: removal, manifest: manifest, phase: runtimeRemovalQuarantined, receipt: workloadrunner.ReapReceipt{RuntimeQuiesced: true, Evidence: workloadrunner.ReapEvidenceAttempt, BootSessionID: "boot"}}
	acknowledged := false
	proofCalls := 0
	deleteCalls := 0
	controller := &removalController{nodeID: directive.BoundNodeID}
	controller.beginRemoval = func(context.Context, localRemoval) error { return nil }
	controller.loadRuntimeRemoval = func(context.Context, string) (runtimeRemovalRecord, bool, error) { return record, true, nil }
	controller.purgeJob = func(context.Context, string) error { return nil }
	controller.removeResource = func(context.Context, localRemoval) error { return nil }
	controller.deleteRuntimeData = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) error {
		deleteCalls++
		return nil
	}
	controller.attestRuntimeRemoval = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) (workloadrunner.RuntimeRemovalAttestation, error) {
		proofCalls++
		if proofCalls == 1 {
			return workloadrunner.RuntimeRemovalAttestation{}, errInjectedRuntimeRemovalCrash
		}
		return testRuntimeRemovalAttestation(manifest), nil
	}
	controller.recordRuntimeAttested = func(context.Context, localRemoval, workloadrunner.RuntimeRemovalAttestation) error { return nil }
	controller.releaseImagePin = func(context.Context, string) error { return nil }
	controller.ackRemoval = func(context.Context, localRemoval) error { acknowledged = true; return nil }
	controller.finishRemoval = func(context.Context, localRemoval) error { return nil }
	if err := controller.process(t.Context(), directive); !errors.Is(err, errInjectedRuntimeRemovalCrash) || acknowledged {
		t.Fatalf("delete/attest crash = err %v acknowledged=%t", err, acknowledged)
	}
	if err := controller.process(t.Context(), directive); err != nil || !acknowledged || proofCalls != 2 || deleteCalls != 2 {
		t.Fatalf("delete/attest resume = err %v acknowledged=%t delete_calls=%d proof_calls=%d", err, acknowledged, deleteCalls, proofCalls)
	}
}

func TestSessionRoutesRuntimeReceiptIntoLiveRemoval(t *testing.T) {
	resident := &residentAttempt{
		class: contract.JobClassService, kind: contract.JobKindProcess, cancel: func(error) {},
		done: make(chan struct{}), runtimeReaped: make(chan runtimeReapOutcome, 1),
	}
	close(resident.done)
	session := &agentSession{
		resident:      map[string]*residentAttempt{"service": resident},
		residentJobID: map[string]struct{}{"service": {}},
		serviceReaps:  make(map[string]runtimeReapOutcome),
	}
	want := workloadrunner.ReapReceipt{RuntimeQuiesced: true, Evidence: workloadrunner.ReapEvidenceAttempt}
	session.recordRuntimeReap("service", want, nil)
	got, err := session.reapServiceForRemoval(context.Background(), "service", contract.JobKindProcess, nil)
	if err != nil || got != want {
		t.Fatalf("routed runtime receipt = %#v err=%v, want %#v", got, err, want)
	}
}

func TestMixedRuntimeAndComputerStorageRemovalCannotBypassControllerReap(t *testing.T) {
	jobID := "mixed-computer"
	storageAttempt := workloadrunner.RuntimeResourceManifest{Version: 1, RuntimeKind: contract.JobKindOCI, NodeID: "node", BootSessionID: "boot",
		JobID: jobID, AttemptID: contract.StorageOnlyRemovalAttemptID(1), FencingToken: "cleanup",
		WorkloadClass: contract.JobClassService, RemovalGeneration: "1", StorageOnly: true,
		ComputerStorage:    &workloadrunner.ComputerStorage{ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, DiskBytes: 8 << 30},
		StoragePreparation: &contract.ComputerStoragePreparationWitness{Kind: contract.ComputerStorageCopyVerifiedKind, ReceiptID: "receipt", NodeID: "node", RootInstanceID: "root", JobID: jobID, ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, Revision: 1, Fence: "copy", HelperGeneration: 1}}
	manifest := runtimeRemovalManifest{Version: 1, JobID: jobID, RemovalGeneration: 1,
		Attempts: []workloadrunner.RuntimeResourceManifest{testRuntimeResourceManifest(jobID, "attempt"), storageAttempt}}
	record := runtimeRemovalRecord{manifest: manifest, phase: runtimeRemovalPrepared}
	changed := make(chan struct{})
	session := &agentSession{
		registration: contract.NodeRegistration{BootSessionID: "boot"}, resident: make(map[string]*residentAttempt),
		residentJobID: map[string]struct{}{jobID: {}}, residentChanged: changed,
		serviceReaps: make(map[string]runtimeReapOutcome), serviceBoots: make(map[string]string),
	}
	recorded := false
	controller := &removalController{session: session, reapService: session.reapServiceForRemoval,
		recordRuntimeQuiesced: func(context.Context, localRemoval, workloadrunner.ReapReceipt) error {
			recorded = true
			return nil
		}}
	removal := localRemoval{jobID: jobID, kind: contract.JobKindOCI, generation: 1, cleanupFence: "cleanup"}
	done := make(chan error, 1)
	go func() { done <- controller.continueRuntimeRemoval(t.Context(), removal, &record, nil, nil) }()
	select {
	case err := <-done:
		t.Fatalf("mixed manifest bypassed admission barrier: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	session.claimMu.Lock()
	delete(session.residentJobID, jobID)
	close(changed)
	session.claimMu.Unlock()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "no runtime reap receipt") {
			t.Fatalf("mixed manifest controller reap = %v, want missing runtime receipt", err)
		}
		if recorded {
			t.Fatal("mixed manifest recorded quiescence without a runtime receipt")
		}
	case <-time.After(testwait.Bound):
		t.Fatal("mixed manifest controller reap did not resume after admission cleared")
	}
}

func TestPreparedComputerStorageRemovalWaitsForAdmissionBarrier(t *testing.T) {
	changed := make(chan struct{})
	session := &agentSession{
		registration: contract.NodeRegistration{BootSessionID: "boot"},
		resident:     make(map[string]*residentAttempt), residentJobID: map[string]struct{}{"prepared-computer": {}},
		residentChanged: changed, serviceReaps: make(map[string]runtimeReapOutcome), serviceBoots: make(map[string]string),
	}
	attempts := []workloadrunner.RuntimeResourceManifest{{Version: 1, RuntimeKind: contract.JobKindOCI, NodeID: "node", BootSessionID: "boot",
		JobID: "prepared-computer", AttemptID: contract.StorageOnlyRemovalAttemptID(1), FencingToken: "cleanup",
		WorkloadClass: contract.JobClassService, RemovalGeneration: "1", StorageOnly: true,
		ComputerStorage:    &workloadrunner.ComputerStorage{ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, DiskBytes: 8 << 30},
		StoragePreparation: &contract.ComputerStoragePreparationWitness{Kind: "computer_storage_copy_verified", ReceiptID: "receipt", NodeID: "node", RootInstanceID: "root", JobID: "prepared-computer", ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, Revision: 1, Fence: "copy", HelperGeneration: 1}}}
	done := make(chan workloadrunner.ReapReceipt, 1)
	go func() {
		receipt, _ := session.reapServiceForRemoval(context.Background(), "prepared-computer", contract.JobKindOCI, attempts)
		done <- receipt
	}()
	select {
	case <-done:
		t.Fatal("Storage-only inventory bypassed admitted service")
	case <-time.After(20 * time.Millisecond):
	}
	session.claimMu.Lock()
	delete(session.residentJobID, "prepared-computer")
	close(changed)
	session.claimMu.Unlock()
	select {
	case receipt := <-done:
		if receipt.Evidence != workloadrunner.ReapEvidenceNoRuntime {
			t.Fatalf("post-barrier receipt = %+v", receipt)
		}
	case <-time.After(testwait.Bound):
		t.Fatal("Storage-only reap did not resume after admission cleared")
	}
}

func TestPreparedComputerRemovalDoesNotRequireManagedrootOwnership(t *testing.T) {
	storage := &workloadrunner.ComputerStorage{ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, DiskBytes: 8 << 30}
	attempt := workloadrunner.RuntimeResourceManifest{Version: 1, RuntimeKind: contract.JobKindOCI, NodeID: "node", BootSessionID: "boot",
		JobID: "prepared-computer", AttemptID: contract.StorageOnlyRemovalAttemptID(1), FencingToken: "cleanup",
		WorkloadClass: contract.JobClassService, RemovalGeneration: "1", StorageOnly: true, ComputerStorage: storage,
		StoragePreparation: &contract.ComputerStoragePreparationWitness{Kind: contract.ComputerStorageCopyVerifiedKind, ReceiptID: "receipt", NodeID: "node", RootInstanceID: "root", JobID: "prepared-computer", ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, Revision: 1, Fence: "copy", HelperGeneration: 1}}
	manifest := runtimeRemovalManifest{Version: 1, JobID: attempt.JobID, RemovalGeneration: 1, Attempts: []workloadrunner.RuntimeResourceManifest{attempt}}
	record := runtimeRemovalRecord{manifest: manifest, phase: runtimeRemovalQuarantined,
		receipt: workloadrunner.ReapReceipt{RuntimeQuiesced: true, Evidence: workloadrunner.ReapEvidenceNoRuntime, BootSessionID: "boot"}}
	removal := localRemoval{jobID: attempt.JobID, kind: contract.JobKindOCI, generation: 1, rootInstanceID: "root", cleanupFence: "cleanup"}
	controller := &removalController{nodeID: "node", bootSessionID: "boot"}
	controller.purgeJob = func(context.Context, string) error { return nil }
	controller.removeResource = func(context.Context, localRemoval) error {
		t.Fatal("never-started Computer required a managedroot ownership manifest")
		return nil
	}
	controller.finalizeVolumes = func(context.Context, workloadrunner.ManagedVolumeFinalizationRequest) error { return nil }
	controller.deleteRuntimeData = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) error { return nil }
	controller.attestRuntimeRemoval = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) (workloadrunner.RuntimeRemovalAttestation, error) {
		return testRuntimeRemovalAttestation(manifest), nil
	}
	controller.recordRuntimeAttested = func(context.Context, localRemoval, workloadrunner.RuntimeRemovalAttestation) error { return nil }
	controller.ackRemoval = func(context.Context, localRemoval) error { return nil }
	controller.finishRemoval = func(context.Context, localRemoval) error { return nil }
	if err := controller.completeLocalRemoval(t.Context(), removal, &record, []*workloadrunner.ComputerStorage{storage}); err != nil {
		t.Fatal(err)
	}
}

func TestReturningNodeRemovalUsesPriorBootGuardianReceipt(t *testing.T) {
	called := false
	session := &agentSession{
		registration: contract.NodeRegistration{BootSessionID: "boot-current"},
		resident:     make(map[string]*residentAttempt), residentJobID: make(map[string]struct{}),
		serviceReaps: make(map[string]runtimeReapOutcome), serviceBoots: make(map[string]string),
		reapPriorBoot: func(_ context.Context, jobID, kind string, _ []workloadrunner.RuntimeResourceManifest) (workloadrunner.ReapReceipt, error) {
			called = true
			if jobID != "offline-service" {
				t.Fatalf("prior-boot reap job = %q", jobID)
			}
			if kind != contract.JobKindProcess {
				t.Fatalf("prior-boot reap kind = %q", kind)
			}
			return workloadrunner.ReapReceipt{
				RuntimeQuiesced: true, Evidence: workloadrunner.ReapEvidencePriorBootGuardian,
				BootSessionID: "boot-prior",
			}, nil
		},
	}
	receipt, err := session.reapServiceForRemoval(context.Background(), "offline-service", contract.JobKindProcess, nil)
	if err != nil || !called || receipt.Evidence != workloadrunner.ReapEvidencePriorBootGuardian {
		t.Fatalf("returning-node receipt = %#v err=%v called=%t", receipt, err, called)
	}
}

func TestRemovalControllerResumesQuarantinedDeletionBeforeAcknowledging(t *testing.T) {
	removal := localRemoval{
		jobID: "resumed-service", kind: contract.JobKindProcess, generation: 2, rootInstanceID: "root", cleanupFence: "fence",
		processTreeReaped: true,
	}
	managed := &resumedManagedResource{completed: []localRemoval{removal}}
	var stages []string
	controller := &removalController{managed: managed}
	controller.loadRemovalIntent = func(context.Context, string) (localRemoval, bool, error) { return removal, true, nil }
	controller.purgeJob = func(context.Context, string) error {
		stages = append(stages, "purge-spool")
		return nil
	}
	controller.releaseImagePin = func(context.Context, string) error {
		stages = append(stages, "release-image-pin")
		return nil
	}
	controller.ackRemoval = func(context.Context, localRemoval) error {
		stages = append(stages, "acknowledge")
		return nil
	}
	controller.finishRemoval = func(context.Context, localRemoval) error {
		stages = append(stages, "release-local-record")
		return nil
	}
	if err := controller.resume(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !managed.resumed {
		t.Fatal("managedroot.Resume was not invoked")
	}
	if want := []string{"purge-spool", "release-image-pin", "acknowledge", "release-local-record"}; !reflect.DeepEqual(stages, want) {
		t.Fatalf("resumed removal stages = %v, want %v", stages, want)
	}
}

func TestRemovalControllerSkipsCompletedManagedrootTombstoneWithoutIntent(t *testing.T) {
	historical := localRemoval{jobID: "historical", processTreeReaped: true}
	pending := localRemoval{jobID: "pending", kind: contract.JobKindProcess, generation: 2, rootInstanceID: "root", cleanupFence: "fence", processTreeReaped: true}
	managed := &resumedManagedResource{completed: []localRemoval{historical, pending}}
	var acknowledged []string
	controller := &removalController{managed: managed}
	controller.loadRemovalIntent = func(_ context.Context, jobID string) (localRemoval, bool, error) {
		if jobID == historical.jobID {
			return localRemoval{}, false, nil
		}
		return pending, true, nil
	}
	controller.purgeJob = func(context.Context, string) error { return nil }
	controller.ackRemoval = func(_ context.Context, removal localRemoval) error {
		acknowledged = append(acknowledged, removal.jobID)
		return nil
	}
	controller.finishRemoval = func(context.Context, localRemoval) error { return nil }
	if err := controller.resume(t.Context()); err != nil {
		t.Fatal(err)
	}
	if want := []string{pending.jobID}; !reflect.DeepEqual(acknowledged, want) {
		t.Fatalf("acknowledged removals = %v, want %v", acknowledged, want)
	}
}

type resumedManagedResource struct {
	completed []localRemoval
	resumed   bool
}

func (*resumedManagedResource) rootInstanceID() string { return "root" }

func (*resumedManagedResource) prepareAttempt(string, string) (managedResourceAttempt, func(), error) {
	return managedResourceAttempt{}, func() {}, nil
}

func (*resumedManagedResource) remove(context.Context, localRemoval) error { return nil }

func (resource *resumedManagedResource) resumeRemovals(context.Context) ([]localRemoval, error) {
	resource.resumed = true
	return resource.completed, nil
}

func TestComputerFinalizationKeepsFrozenAbsenceRestrictive(t *testing.T) {
	for _, scenario := range []string{"exact", "mixed", "other-generation", "invalid"} {
		t.Run(scenario, func(t *testing.T) {
			removal := localRemoval{jobID: "computer", kind: contract.JobKindOCI, generation: 2, cleanupFence: "cleanup"}
			storage := &workloadrunner.ComputerStorage{ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, DiskBytes: 8 << 30}
			attempt := workloadrunner.RuntimeResourceManifest{
				Version: 1, RuntimeKind: contract.JobKindOCI, NodeID: "node", BootSessionID: "previous-boot", JobID: removal.jobID,
				AttemptID: contract.StorageAbsentRemovalAttemptID(1), FencingToken: removal.cleanupFence,
				WorkloadClass: contract.JobClassService, RemovalGeneration: "2", ComputerStorage: storage, StorageOnly: true, StorageAbsent: true,
			}
			if scenario == "other-generation" {
				other := *storage
				other.StorageGeneration = 2
				attempt.ComputerStorage = &other
				attempt.AttemptID = contract.StorageAbsentRemovalAttemptID(2)
			}
			if scenario == "invalid" {
				attempt.FencingToken = "foreign"
			}
			attempts := []workloadrunner.RuntimeResourceManifest{attempt}
			if scenario == "mixed" {
				present := attempt
				present.StorageAbsent = false
				attempts = append(attempts, present)
			}
			record := runtimeRemovalRecord{manifest: runtimeRemovalManifest{Attempts: attempts}}
			mutated := false
			stopped := errors.New("stopped after observing finalization")
			controller := &removalController{nodeID: "node", bootSessionID: "current-boot"}
			controller.purgeJob = func(context.Context, string) error { mutated = true; return nil }
			controller.removeResource = func(context.Context, localRemoval) error { return nil }
			controller.finalizeVolumes = func(_ context.Context, request workloadrunner.ManagedVolumeFinalizationRequest) error {
				wantAbsent := scenario != "other-generation"
				if len(request.Volumes) != 1 || request.Volumes[0].StorageAbsent != wantAbsent {
					t.Fatalf("frozen absence precondition: %+v", request.Volumes)
				}
				return stopped
			}
			err := controller.completeLocalRemoval(t.Context(), removal, &record, []*workloadrunner.ComputerStorage{storage})
			if scenario == "invalid" {
				if err == nil || mutated {
					t.Fatalf("invalid frozen authority reached cleanup: mutated=%v err=%v", mutated, err)
				}
			} else if !errors.Is(err, stopped) {
				t.Fatalf("finalization not reached: %v", err)
			}
		})
	}
}

// The adapter returns `no_runtime_resources` for an attempt whose helper `Run`
// never entered, but that attempt still prepared a managed service directory
// on this node. Only the Storage-only no-runtime proof skips deleting it.
func TestNeverEnteredRunNoRuntimeReceiptStillDeletesTheManagedServiceResource(t *testing.T) {
	removal := localRemoval{jobID: "computer-job", kind: contract.JobKindOCI, generation: 1, rootInstanceID: "root", cleanupFence: "cleanup"}
	storage := &workloadrunner.ComputerStorage{ComputerID: "computer", StorageID: "storage", StorageGeneration: 1, DiskBytes: 160 << 20}
	attempt := workloadrunner.RuntimeResourceManifest{Version: 1, RuntimeKind: contract.JobKindOCI, NodeID: "node", BootSessionID: "boot",
		JobID: removal.jobID, AttemptID: "attempt-a", FencingToken: "fence-a", WorkloadClass: contract.JobClassService,
		RemovalGeneration: "1", LeaseID: "lease", TaskID: "task", ContainerID: "container", SnapshotID: "snapshot",
		ShimID: "shim", CgroupID: "cgroup", LogSegmentDirectory: "logs", ComputerStorage: storage}
	manifest := runtimeRemovalManifest{Version: 1, JobID: removal.jobID, RemovalGeneration: removal.generation,
		Attempts: []workloadrunner.RuntimeResourceManifest{attempt}}
	record := runtimeRemovalRecord{removal: removal, manifest: manifest, phase: runtimeRemovalQuarantined,
		receipt: workloadrunner.ReapReceipt{RuntimeQuiesced: true, Evidence: workloadrunner.ReapEvidenceNoRuntime, BootSessionID: "boot"}}
	removedResource := false
	controller := &removalController{nodeID: "node", bootSessionID: "boot"}
	controller.purgeJob = func(context.Context, string) error { return nil }
	controller.removeResource = func(context.Context, localRemoval) error { removedResource = true; return nil }
	controller.finalizeVolumes = func(context.Context, workloadrunner.ManagedVolumeFinalizationRequest) error { return nil }
	controller.deleteRuntimeData = func(context.Context, workloadrunner.RuntimeRemovalProofRequest) error { return nil }
	controller.attestRuntimeRemoval = func(_ context.Context, request workloadrunner.RuntimeRemovalProofRequest) (workloadrunner.RuntimeRemovalAttestation, error) {
		return testRuntimeRemovalAttestation(runtimeRemovalManifest{Version: 1, JobID: request.JobID,
			RemovalGeneration: request.RemovalGeneration, Attempts: request.Attempts}), nil
	}
	controller.recordRuntimeAttested = func(context.Context, localRemoval, workloadrunner.RuntimeRemovalAttestation) error { return nil }
	controller.ackRemoval = func(context.Context, localRemoval) error { return nil }
	controller.finishRemoval = func(context.Context, localRemoval) error { return nil }

	if err := controller.completeLocalRemoval(t.Context(), removal, &record, []*workloadrunner.ComputerStorage{storage}); err != nil {
		t.Fatalf("never-entered-Run Computer removal = %v", err)
	}
	if !removedResource {
		t.Fatal("never-entered-Run removal skipped the local managed service resource")
	}
}
