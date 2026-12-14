package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Derek-X-Wang/wefty/fabric"
	"github.com/Derek-X-Wang/wefty/internal/connprofile"
	"github.com/Derek-X-Wang/wefty/internal/fabricconfig"
	"github.com/Derek-X-Wang/wefty/internal/pathflags"
	"github.com/Derek-X-Wang/wefty/internal/serviceplan"
	"github.com/Derek-X-Wang/wefty/internal/serviceready"
	"github.com/Derek-X-Wang/wefty/l1"
)

type nodeTagsFlag struct {
	policies map[string]l1.NodePolicy
}

func (values nodeTagsFlag) Set(value string) error {
	nodeID, tags, found := strings.Cut(value, "=")
	nodeID = strings.TrimSpace(nodeID)
	if !found || nodeID == "" {
		return errors.New("node tags must use node-id=tag,tag syntax")
	}
	var parsed []string
	if tags != "" {
		parsed = strings.Split(tags, ",")
	}
	policy := policyForNode(values.policies, nodeID)
	policy.Tags = parsed
	values.policies[nodeID] = policy
	return nil
}

func (nodeTagsFlag) String() string { return "node-id=tag,tag" }

type nodeSlotsFlag struct {
	policies map[string]l1.NodePolicy
	service  bool
}

func (values nodeSlotsFlag) Set(value string) error {
	nodeID, rawSlots, found := strings.Cut(value, "=")
	nodeID = strings.TrimSpace(nodeID)
	slots, err := strconv.Atoi(strings.TrimSpace(rawSlots))
	if !found || nodeID == "" || err != nil || slots < 0 {
		return errors.New("node slot limits must use node-id=non-negative-integer syntax")
	}
	policy := policyForNode(values.policies, nodeID)
	if values.service {
		policy.MaxServiceSlots = slots
	} else {
		policy.MaxOneshotSlots = slots
	}
	values.policies[nodeID] = policy
	return nil
}

func (values nodeSlotsFlag) String() string { return "node-id=slots" }

func policyForNode(policies map[string]l1.NodePolicy, nodeID string) l1.NodePolicy {
	policy, ok := policies[nodeID]
	if !ok {
		policy = l1.DefaultNodePolicy()
	}
	return policy
}

var (
	version = "dev"
	commit  = ""
)

func main() {
	if err := run(); err != nil {
		log.Printf("wefty-l1: %v", err)
		os.Exit(1)
	}
}

func run() error {
	if handled, err := serviceplan.ProfilePreflight(os.Args[1:], os.Stdout); handled {
		return err
	}
	nodePolicies := make(map[string]l1.NodePolicy)
	var (
		printVersion             = flag.Bool("version", false, "print the build commit and exit")
		conversionInventory      = flag.Bool("conversion-inventory", false, "print read-only plain conversion inventory as JSON and exit; use only temporary L1/L3 copies")
		conversionLedgerDB       = flag.String("conversion-ledger-db", "", "temporary L3 database copy for -conversion-inventory")
		conversionNodeID         = flag.String("conversion-node-id", "", "plain scheduling Node ID for -conversion-inventory")
		statePreflight           = flag.Bool("state-preflight", false, "open --db for upgrade preflight and exit; use only a temporary copy")
		fabricMode               = flag.String("fabric", "plain", "fabric implementation: plain or tsnet")
		plainFabricID            = flag.String("plain-fabric-id", os.Getenv("WEFTY_DEV_PLAIN_FABRIC_ID"), "DEVELOPMENT ONLY: shared plain Fabric ID (must start with plain-)")
		listenAddress            = flag.String("listen", "wefty://control-plane", "control-plane Fabric listen address")
		databasePath             = flag.String("db", "wefty-l1.sqlite", "SQLite database path")
		leaseDuration            = flag.Duration("lease-duration", l1.DefaultLeaseDuration, "attempt lease duration")
		lateEvidenceWindow       = flag.Duration("late-evidence-window", l1.DefaultLateEvidenceWindow, "window for post-authority evidence observations")
		prestartBudget           = flag.Duration("prestart-infrastructure-budget", l1.DefaultPrestartInfrastructureBudget, "one job-level OCI pre-start retry budget")
		serviceStabilityWindow   = flag.Duration("service-stability-window", l1.DefaultServiceStabilityWindow, "continuous service stability required to reset the restart streak")
		serviceLogRetentionBytes = flag.Int64("service-log-retention-bytes", l1.DefaultServiceLogRetentionBytes, "maximum retained raw log payload per active service")
		serviceLogRetentionAge   = flag.Duration("service-log-retention-age", l1.DefaultServiceLogRetentionAge, "maximum retained service log age")
		oneshotLogRetentionBytes = flag.Int64("oneshot-log-retention-bytes", l1.DefaultOneshotLogRetentionBytes, "maximum retained raw log payload per one-shot job")
		oneshotLogRetentionAge   = flag.Duration("oneshot-log-retention-age", l1.DefaultOneshotLogRetentionAge, "maximum retained one-shot log age, by each event's timestamp")
		logRetentionTotalBytes   = flag.Int64("log-retention-total-bytes", l1.DefaultLogRetentionTotalBytes, "cluster-wide ceiling on retained raw log payload across all jobs, one-shot and service")
		computerBackupCap        = flag.Int64("computer-backup-cap", 0, "maximum retained cold Backups per Computer; 0 disables creation")
		fabricName               = flag.String("fabric-name", "wefty://control-plane", "tsnet logical service name")
		stateDirectory           = flag.String("state-dir", "", "tsnet state directory")
		authKey                  = flag.String("auth-key", os.Getenv("TS_AUTHKEY"), "tsnet auth key")
		controlURL               = flag.String("control-url", os.Getenv("TS_CONTROL_URL"), "optional tsnet coordination URL")
		ephemeral                = flag.Bool("ephemeral", false, "register an ephemeral tsnet node")
		printEnrollmentURL       = flag.Bool("fabric-print-enrollment-url", os.Getenv("WEFTY_FABRIC_PRINT_ENROLLMENT_URL") == "1", "print the raw tsnet enrollment URL instead of the wefty-owned notice on first login (also WEFTY_FABRIC_PRINT_ENROLLMENT_URL=1)")
		readyFile                = flag.String("ready-file", "", "write listener metadata after the server is ready")
		initiateAdminBootstrap   = flag.Bool("initiate-admin-bootstrap", false, "create a short-lived local admin bootstrap challenge and exit")
		resetAdminPolicy         = flag.Bool("reset-admin-policy", false, "locally clear the admin roster, reopen bootstrap, audit the reset, and exit")
		rebindAdmin              = flag.String("rebind-admin", "", "locally rebind this administrator user ID; requires -admin-device-id; audit and exit")
		adminDeviceID            = flag.String("admin-device-id", "", "explicit person device ID for -rebind-admin, from the subject person's wefty whoami")
		allowPlainPersonIDs      = flag.Bool("allow-plain-person-identities", false, "DEVELOPMENT ONLY: allow self-asserted plain Fabric identities on person routes")
		automaticNodeAdmission   = flag.Bool("automatic-node-admission", false, "admit new authenticated agent Nodes with their reserved Pinned tag and default slots")
		runLedgerAddress         = flag.String("run-ledger", l1.DefaultRunLedgerAddress, "L3 run-ledger Fabric address; pass --run-ledger= for an installation that has no run ledger")
		runLedgerNodeID          = flag.String("run-ledger-node-id", "run-ledger", "authenticated opaque Fabric node ID allowed to request Computer scope proofs and classified as run-ledger job provenance")
		profilePath              = flag.String("profile", os.Getenv(connprofile.EnvironmentVariable), "connection profile that supplies the Fabric, listen and run-ledger addresses, the plain person identity rule and node admission not set by flags (default $"+connprofile.EnvironmentVariable+")")
	)
	flag.Var(nodeTagsFlag{policies: nodePolicies}, "node-tags", "authoritative routing tags as node-id=tag,tag (repeatable)")
	flag.Var(nodeSlotsFlag{policies: nodePolicies}, "node-max-oneshot-slots", "authoritative one-shot capacity as node-id=slots (repeatable)")
	flag.Var(nodeSlotsFlag{policies: nodePolicies, service: true}, "node-max-service-slots", "authoritative service capacity as node-id=slots (repeatable)")
	computerSettings := bindComputerStartupFlags(flag.CommandLine)
	flag.Parse()
	explicit := connprofile.ExplicitFlags(flag.CommandLine)
	rebindRequested := explicit["rebind-admin"] || explicit["admin-device-id"]
	if *conversionInventory {
		if *statePreflight || *initiateAdminBootstrap || *resetAdminPolicy || *printVersion || rebindRequested {
			return errors.New("-conversion-inventory is mutually exclusive with the other offline flags")
		}
		if !explicit["db"] || strings.TrimSpace(*databasePath) == "" || strings.TrimSpace(*conversionLedgerDB) == "" || strings.TrimSpace(*conversionNodeID) == "" {
			return errors.New("-conversion-inventory requires explicit -db, -conversion-ledger-db and -conversion-node-id; use only temporary copies")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		result, err := inventoryPlainConversion(ctx, *databasePath, *conversionLedgerDB, *conversionNodeID)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	if explicit["conversion-ledger-db"] || explicit["conversion-node-id"] {
		return errors.New("-conversion-ledger-db and -conversion-node-id require -conversion-inventory")
	}
	if rebindRequested {
		if !explicit["rebind-admin"] || !explicit["admin-device-id"] || strings.TrimSpace(*rebindAdmin) == "" || strings.TrimSpace(*adminDeviceID) == "" {
			return errors.New("-rebind-admin USER_ID requires an explicit -admin-device-id DEVICE_ID")
		}
		if *statePreflight || *initiateAdminBootstrap || *resetAdminPolicy || *printVersion {
			return errors.New("-rebind-admin is mutually exclusive with the other offline flags")
		}
	}
	if *printVersion {
		fmt.Println(version)
		return nil
	}
	if *statePreflight {
		store, err := l1.OpenStore(*databasePath, l1.StoreOptions{})
		if err != nil {
			return err
		}
		return store.Close()
	}
	var profile connprofile.Profile
	if err := applyConnectionProfile(*profilePath, connprofile.ExplicitFlags(flag.CommandLine), l1Options{
		fabricMode: fabricMode, plainFabricID: plainFabricID, listen: listenAddress, runLedger: runLedgerAddress,
		allowPlainPersonIDs: allowPlainPersonIDs, automaticNodeAdmission: automaticNodeAdmission, nodePolicies: nodePolicies,
		profile: &profile,
	}); err != nil {
		return err
	}
	if err := pathflags.Absolutize(
		pathflags.Flag{Name: "db", Value: databasePath},
		pathflags.Flag{Name: "state-dir", Value: stateDirectory},
		pathflags.Flag{Name: "ready-file", Value: readyFile},
	); err != nil {
		return err
	}
	storeOptions := l1.StoreOptions{
		LeaseDuration:                *leaseDuration,
		LateEvidenceWindow:           *lateEvidenceWindow,
		PrestartInfrastructureBudget: *prestartBudget,
		ServiceStabilityWindow:       *serviceStabilityWindow,
		ServiceLogRetentionBytes:     *serviceLogRetentionBytes,
		ServiceLogRetentionAge:       *serviceLogRetentionAge,
		OneshotLogRetentionBytes:     *oneshotLogRetentionBytes,
		OneshotLogRetentionAge:       *oneshotLogRetentionAge,
		LogRetentionTotalBytes:       *logRetentionTotalBytes,
		ComputerBackupCap:            *computerBackupCap,
	}
	if err := computerSettings.apply(&storeOptions); err != nil {
		return err
	}
	if *initiateAdminBootstrap && *resetAdminPolicy {
		return errors.New("-initiate-admin-bootstrap and -reset-admin-policy are mutually exclusive")
	}
	if *initiateAdminBootstrap || *resetAdminPolicy || rebindRequested {
		store, err := l1.OpenStore(*databasePath, storeOptions)
		if err != nil {
			return err
		}
		defer store.Close()
		if rebindRequested {
			policy, err := store.RebindAdminDevice(context.Background(), *rebindAdmin, *adminDeviceID)
			if err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(policy)
		}
		if *resetAdminPolicy {
			policy, err := store.ResetAdminPolicy(context.Background())
			if err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(policy)
		}
		challenge, err := store.InitiateAdminBootstrap(context.Background())
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(challenge)
	}

	if err := requireReachableRunLedger(*fabricMode, *runLedgerAddress); err != nil {
		return err
	}

	// Written unconditionally: an inherited WEFTY_FABRIC_PRINT_ENROLLMENT_URL=1
	// must not survive an explicit --fabric-print-enrollment-url=false (wefty
	// #498). The resolved boolean, not just the true case, always wins.
	if *printEnrollmentURL {
		_ = os.Setenv("WEFTY_FABRIC_PRINT_ENROLLMENT_URL", "1")
	} else {
		_ = os.Setenv("WEFTY_FABRIC_PRINT_ENROLLMENT_URL", "0")
	}
	config, err := fabricconfig.SavedService(profile, connprofile.ParticipantL1, fabricconfig.Config{
		Mode:           *fabricMode,
		PlainFabricID:  *plainFabricID,
		Identity:       fabric.Identity{NodeID: "control-plane"},
		Name:           *fabricName,
		StateDirectory: *stateDirectory,
		AuthKey:        *authKey,
		ControlURL:     *controlURL,
		Ephemeral:      *ephemeral,
		Logf:           log.Printf,
	}, connprofile.ExplicitFlags(flag.CommandLine))
	if err != nil {
		return err
	}
	*runLedgerNodeID, err = fabricconfig.TrustedServicePeer(profile, connprofile.ParticipantL3, *runLedgerNodeID, connprofile.ExplicitFlags(flag.CommandLine)["run-ledger-node-id"])
	if err != nil {
		return err
	}
	participant, closeFabric, err := fabricconfig.Open(context.Background(), config)
	if closeFabric != nil {
		defer closeFabric()
	}
	if err != nil {
		return err
	}
	store, err := l1.OpenStore(*databasePath, storeOptions)
	if err != nil {
		return err
	}
	defer store.Close()
	// An installation that names no run ledger has no Computer submission
	// tokens to revoke; it says so by passing --run-ledger= rather than by
	// holding an address that cannot answer.
	var computerTokenRevoker l1.ComputerTokenRevoker
	if strings.TrimSpace(*runLedgerAddress) != "" {
		revocationClient, err := l1.NewComputerTokenRevocationClient(participant, *runLedgerAddress)
		if err != nil {
			return err
		}
		defer revocationClient.CloseIdleConnections()
		computerTokenRevoker = revocationClient
	}
	server, err := l1.NewServer(participant, store, l1.ServerConfig{
		NodePolicies: nodePolicies, AllowSelfAssertedPersonIdentities: *allowPlainPersonIDs,
		AutomaticNodeAdmission: *automaticNodeAdmission,
		ComputerTokenRevoker:   computerTokenRevoker, RunLedgerNodeID: *runLedgerNodeID, RunLedgerAddress: *runLedgerAddress,
	})
	if err != nil {
		return err
	}
	listener, err := participant.Listen("tcp", *listenAddress)
	if err != nil {
		return err
	}
	if err := serviceready.Publish(*readyFile, serviceready.Metadata{Address: listener.Addr().String()}); err != nil {
		return err
	}

	log.Printf("listening on %s", listener.Addr())
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return server.Serve(ctx, listener)
}

// l1Options are the settings the connection profile may supply.
type l1Options struct {
	profile                                      *connprofile.Profile
	fabricMode, plainFabricID, listen, runLedger *string
	allowPlainPersonIDs                          *bool
	automaticNodeAdmission                       *bool
	nodePolicies                                 map[string]l1.NodePolicy
}

// applyConnectionProfile fills what the flags and environment left unset from
// the named connection profile. Node admission comes from the profile only
// when no node policy flag was passed: flags replace that policy whole.
func applyConnectionProfile(path string, explicit map[string]bool, options l1Options) error {
	profile, _, err := connprofile.Resolve(path, "")
	if err != nil {
		return err
	}
	if options.profile != nil {
		*options.profile = profile
	}
	settings := profile.L1()
	layer := connprofile.Layer{Explicit: explicit}
	layer.Fill(options.fabricMode, "fabric", "", settings.Fabric)
	layer.Fill(options.plainFabricID, "plain-fabric-id", "WEFTY_DEV_PLAIN_FABRIC_ID", settings.PlainFabricID)
	layer.Fill(options.listen, "listen", "", settings.Listen)
	layer.Fill(options.runLedger, "run-ledger", "", settings.RunLedger)
	layer.Enable(options.allowPlainPersonIDs, "allow-plain-person-identities", settings.AllowPlainPersonIdentities)
	layer.Enable(options.automaticNodeAdmission, "automatic-node-admission", settings.AutomaticNodeAdmission)
	if !explicit["node-tags"] && !explicit["node-max-oneshot-slots"] && !explicit["node-max-service-slots"] {
		for nodeID, policy := range settings.NodePolicies() {
			options.nodePolicies[nodeID] = policy
		}
	}
	return nil
}

// requireReachableRunLedger refuses a start that could never revoke Computer
// authority. Plain Fabric resolves a wefty:// logical name only inside the
// process that registered it, so the default run-ledger name is unreachable
// from a separate L1 process, and every authority-loss revocation fails for
// the life of the deployment. wefty #548 shipped exactly that: operator verbs
// that applied answered a scrubbed 500, and a node lost kind:oci because the
// same failure met its heartbeat. The address is knowable at start, so it is
// refused at start rather than on the first Computer that is stopped.
func requireReachableRunLedger(fabricMode, runLedgerAddress string) error {
	if !strings.EqualFold(strings.TrimSpace(fabricMode), "plain") {
		return nil
	}
	if strings.TrimSpace(runLedgerAddress) == "" {
		return nil
	}
	if !strings.HasPrefix(strings.ToLower(strings.TrimSpace(runLedgerAddress)), "wefty:") {
		return nil
	}
	return fmt.Errorf("-run-ledger=%s is a logical Fabric address that plain Fabric resolves only within one process; "+
		"pass the run ledger's host:port instead, or -run-ledger= if this installation has no run ledger", runLedgerAddress)
}
