package main

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	goversion "go/version"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/Derek-X-Wang/wefty/agent"
	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/fabric"
	"github.com/Derek-X-Wang/wefty/internal/agentinstall"
	"github.com/Derek-X-Wang/wefty/internal/connprofile"
	"github.com/Derek-X-Wang/wefty/internal/fabricconfig"
	"github.com/Derek-X-Wang/wefty/internal/hostboot"
	"github.com/Derek-X-Wang/wefty/internal/launchagent"
	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
	"github.com/Derek-X-Wang/wefty/internal/upgradecompat"
	"github.com/Derek-X-Wang/wefty/internal/upgradestate"
	"github.com/Derek-X-Wang/wefty/l1"
	"github.com/Derek-X-Wang/wefty/runner/ocicontrol"
)

const upgradeRemote = "https://github.com/Derek-X-Wang/wefty.git"
const upgradeSourceName = "upgrade-source.git"

// The renewal window starts just before L1 restarts. Only a node heartbeat
// newer than both restarts counts as renewal evidence, so the window holds the
// two restarts and then one full heartbeat interval. The installed node agent
// heartbeats every agent.DefaultHeartbeatInterval: setup's plist passes no
// --heartbeat-interval and the connection profile carries none. The window
// stays well under the 30 s lease (l1.DefaultLeaseDuration); a test holds it.
const (
	upgradeHeartbeatInterval = agent.DefaultHeartbeatInterval
	// upgradeReloadAllowance covers restarting L1 and the run ledger and
	// observing the node afterwards.
	upgradeReloadAllowance = 8 * time.Second
	upgradeRenewalWindow   = upgradeReloadAllowance + upgradeHeartbeatInterval
	// upgradeReplacementBudget bounds the replacement node agent's new boot
	// session and first heartbeat.
	upgradeReplacementBudget = 20 * time.Second
)

// These machine operations extend setupHost, rather than adding public flags.
// Tests use a local bare repository, a fake build, runner and clock.
type upgradeHost struct {
	rollingStep        func(string) error
	requestRolling     bool
	bootIdentity       func() (string, error)
	generationStore    func(setupPaths) agentinstall.Store
	generationRootStat func(string) (os.FileInfo, error)
	generations        func(context.Context, connprofile.Profile) (l1.NodeGenerationInventory, error)
	stageGeneration    func(context.Context, connprofile.Profile, contract.NodeRegistration) (l1.NodeGenerationInventory, error)
	promoteGeneration  func(context.Context, connprofile.Profile, l1.PromoteNodeGenerationRequest) (l1.NodeGenerationInventory, error)
	generationControl  func(context.Context, agentinstall.Store, agentinstall.ControlRequest) (json.RawMessage, error)

	writeDrain func(context.Context, string, *upgradeDrainReceipt) error
	remote     string
	// pin is the operator's --commit: a full lowercase commit that the fetched
	// main must contain. Empty means build the fetched main.
	pin string
	// Explicit opt-in signed release upgrade flags (inactive by default).
	requestRelease       bool
	releaseTag           string
	allowDowngrade       bool
	signedCandidateFloor string
	stageRelease         func(context.Context, releaseverify.StageRequest) (releaseverify.StagedRelease, error)
	build                func(context.Context, string, string, string, string) error
	command              func(context.Context, string, []string, string, ...string) ([]byte, error)
	observe              func(context.Context, connprofile.Profile) (l1.Node, error)
	setClaims            func(context.Context, connprofile.Profile, l1.NodeIntentRequest) (l1.Node, error)
	readNode             func(context.Context, connprofile.Profile) (l1.Node, error)
	readJob              func(context.Context, connprofile.Profile, string) (l1.Job, error)
	restartService       func(context.Context, connprofile.Profile, string, string) (l1.Job, error)
	recoverService       func(context.Context, connprofile.Profile, string, l1.ServiceRestartRequest) (l1.Job, error)
	interruptAttempt     func(context.Context, connprofile.Profile, string, l1.InterruptRestartableAttemptRequest) (l1.Job, error)
	now                  func() time.Time
	wait                 func(context.Context, time.Duration) error
}

type upgradeDrainCounts struct {
	WaitingNonrestartable int `json:"waiting_nonrestartable"`
	StoppingRestartable   int `json:"stopping_restartable"`
	RestartPending        int `json:"restart_pending"`
}

type upgradeReport struct {
	RecoveryState      string `json:"recovery_state,omitempty"`
	RecoveredOperation string `json:"recovered_operation_id,omitempty"`
	upgradeDrainCounts
	VersionWarnings   []statusReason         `json:"version_warnings,omitempty"`
	Version           string                 `json:"version"`
	LeaseRenewal      time.Duration          `json:"lease_renewal_ns"`
	Setup             setupReport            `json:"setup"`
	RunningWork       []l1.NodeActiveAttempt `json:"running_work"`
	AlreadyAt         bool                   `json:"already_at"`
	RestartedServices []string               `json:"restarted_services,omitempty"`
	ClaimsDisabled    bool                   `json:"claims_remain_disabled,omitempty"`
	// InterruptedDrainRecovered says this command first finished an earlier
	// upgrade's interrupted drain (#1655).
	InterruptedDrainRecovered bool `json:"interrupted_drain_recovered,omitempty"`
}

func executeUpgrade(ctx context.Context, options globalOptions, args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("upgrade", flag.ContinueOnError)
	flags.SetOutput(flagErrorOutput(stderr, options.jsonOutput))
	rolling := flags.Bool("rolling", false, "opt in to plain Mac rolling activation (temporary until attended acceptance)")
	yes := flags.Bool("yes", false, "replace the node agent even when work is running; one-shot attempts end")
	drainTimeout := flags.Duration("drain-timeout", upgradeDrainTimeout, "wait at most this long for one-shot attempts to finish")
	pin := flags.String("commit", "", "install exactly this full commit; refuse unless the fetched main contains it")
	useRelease := flags.Bool("release", false, "install a verified signed GitHub Release (fail closed; no source fallback)")
	releaseVersion := flags.String("version", "", "install a specific signed release tag (e.g. v0.2.0); implies --release")
	allowDowngrade := flags.Bool("allow-downgrade", false, "explicitly allow downgrading to an older signed release version")
	if err := parseCommandFlags(flags, args, false); err != nil {
		return flagUsageError(err)
	}
	if flags.NArg() != 0 {
		return usageError("usage: wefty upgrade [--rolling] [--yes] [--drain-timeout DURATION] [--commit SHA] [--release] [--version TAG] [--allow-downgrade]")
	}
	if *drainTimeout < upgradeDrainMinimum {
		return usageError("--drain-timeout must be at least 10s")
	}
	pinned := false
	versionFlagSet := false
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "commit" {
			pinned = true
		}
		if f.Name == "version" {
			versionFlagSet = true
		}
	})
	if pinned && !fullCommit(*pin) {
		return usageError("--commit must be a full 40- or 64-character lowercase hex commit")
	}
	wantRelease := *useRelease || versionFlagSet
	if versionFlagSet {
		if _, _, err := releaseverify.ParseReleaseTag(*releaseVersion); err != nil {
			return usageError(fmt.Sprintf("--version %q is not a valid release tag: %v", *releaseVersion, err))
		}
	}
	if wantRelease && pinned {
		return usageError("--release/--version cannot be combined with --commit")
	}
	if *allowDowngrade && !wantRelease {
		return usageError("--allow-downgrade requires --release or --version")
	}
	host, err := realSetupHost()
	if err != nil {
		return err
	}
	return executeUpgradeWithHost(ctx, withUpgradeReleaseFlags(withUpgradeFlags(host, *rolling, *pin), wantRelease, *releaseVersion, *allowDowngrade), options, *yes, stdout, stderr, *drainTimeout)
}

func withUpgradeReleaseFlags(host setupHost, requestRelease bool, releaseTag string, allowDowngrade bool) setupHost {
	if !requestRelease && releaseTag == "" && !allowDowngrade {
		return host
	}
	if host.upgrade == nil {
		host.upgrade = &upgradeHost{}
	}
	op := *host.upgrade
	op.requestRelease = requestRelease || releaseTag != ""
	op.releaseTag = releaseTag
	op.allowDowngrade = allowDowngrade
	host.upgrade = &op
	return host
}

// withUpgradeFlags records the requested flags on the host. A pin alone leaves
// every operation unset, so a fleet role still selects its own callbacks.
func withUpgradeFlags(host setupHost, rolling bool, pin string) setupHost {
	if rolling {
		op := upgradeOperations(host)
		op.requestRolling = true
		host.upgrade = &op
	}
	if pin != "" {
		if host.upgrade == nil {
			host.upgrade = &upgradeHost{}
		}
		op := *host.upgrade
		op.pin = pin
		host.upgrade = &op
	}
	return host
}

func executeUpgradeWithHost(ctx context.Context, host setupHost, options globalOptions, yes bool, stdout, stderr io.Writer, drainTimeout ...time.Duration) error {
	warnings := stderr
	if options.jsonOutput {
		warnings = io.Discard
	}
	report, err := runUpgrade(ctx, host, yes, warnings, drainTimeout...)
	if options.jsonOutput {
		if writeErr := writeJSON(stdout, report); writeErr != nil {
			return errors.Join(err, writeErr)
		}
		return err
	}
	if err != nil {
		return err
	}
	if report.RecoveredOperation != "" {
		_, err := fmt.Fprintf(stdout, "Rolling upgrade recovery: %s; operation %s.\n", report.RecoveryState, report.RecoveredOperation)
		return err
	}
	if report.AlreadyAt {
		return nil
	}
	nodeMessage := "Node agent replaced; services come back."
	if report.ClaimsDisabled {
		nodeMessage = "Node agent replaced; claims remain disabled; service restart requests wait for the operator to enable claims."
	}
	for _, service := range report.Setup.Services {
		if service.Label == (fleetServiceManager{host: host}).name(setupNodeAgentLabel) && service.Action == launchagent.Unchanged {
			nodeMessage = "Node agent unchanged."
		}
	}
	// The renewal line was already printed when it was observed, so a later
	// node agent failure still shows it. The summary does not repeat it.
	_, err = fmt.Fprintf(stdout, "Installed version: %s\n%s\nwaiting_nonrestartable=%d stopping_restartable=%d restart_pending=%d\n", report.Version, nodeMessage, report.WaitingNonrestartable, report.StoppingRestartable, report.RestartPending)
	return err
}

func upgradeOperations(host setupHost) upgradeHost {
	operations := upgradeHost{}
	if host.upgrade != nil {
		operations = *host.upgrade
	}
	if operations.bootIdentity == nil {
		operations.bootIdentity = hostboot.Identity
	}
	if operations.generations == nil {
		operations.generations = func(ctx context.Context, p connprofile.Profile) (l1.NodeGenerationInventory, error) {
			return generationUpgradeControl(ctx, host, operations, p, "generation_inventory", nil)
		}
	}
	if operations.stageGeneration == nil {
		operations.stageGeneration = func(ctx context.Context, p connprofile.Profile, r contract.NodeRegistration) (l1.NodeGenerationInventory, error) {
			return generationUpgradeControl(ctx, host, operations, p, "stage_generation", r)
		}
	}
	if operations.promoteGeneration == nil {
		operations.promoteGeneration = func(ctx context.Context, p connprofile.Profile, r l1.PromoteNodeGenerationRequest) (l1.NodeGenerationInventory, error) {
			return generationUpgradeControl(ctx, host, operations, p, "promote_generation", r)
		}
	}
	if operations.generationControl == nil {
		operations.generationControl = requestGenerationControl
	}
	if operations.remote == "" {
		operations.remote = upgradeRemote
	}
	if operations.command == nil {
		operations.command = runUpgradeCommand
	}
	if operations.build == nil {
		operations.build = func(ctx context.Context, source, destination, commit, loginPATH string) error {
			goBinary, err := findUpgradeTool(loginPATH, "go")
			if err != nil {
				return err
			}
			if err := checkUpgradeGo(ctx, operations, source, destination, goBinary, upgradeBuildEnvironment(loginPATH)); err != nil {
				return err
			}
			_, err = operations.command(ctx, source, upgradeBuildEnvironment(loginPATH), goBinary, "build", "-trimpath", "-ldflags=-X main.version="+commit, "-o", destination+string(filepath.Separator), "./cmd/wefty", "./cmd/wefty-l1", "./cmd/wefty-l3", "./cmd/wefty-agent")
			return err
		}
	}
	if operations.observe == nil {
		operations.observe = observeUpgradeNode
	}
	if operations.setClaims == nil {
		operations.setClaims = setUpgradeClaims
	}
	if operations.readNode == nil {
		operations.readNode = readUpgradeIntent
	}
	if operations.readJob == nil {
		operations.readJob = observeUpgradeJob
	}
	if operations.restartService == nil {
		operations.restartService = restartUpgradeService
	}
	if operations.recoverService == nil {
		operations.recoverService = recoverUpgradeService
	}
	if operations.interruptAttempt == nil {
		operations.interruptAttempt = interruptUpgradeAttempt
	}
	if operations.now == nil {
		operations.now = time.Now
	}
	if operations.wait == nil {
		operations.wait = waitForContext
	}
	return operations
}

func upgradeEnvironment(loginPATH string) []string {
	environment := slices.DeleteFunc(slices.Clone(os.Environ()), func(value string) bool { return strings.HasPrefix(value, "PATH=") })
	return append(environment, "PATH="+loginPATH)
}

func upgradeBuildEnvironment(loginPATH string) []string {
	environment := slices.DeleteFunc(upgradeEnvironment(loginPATH), func(value string) bool {
		key, _, _ := strings.Cut(value, "=")
		return slices.Contains([]string{"GOOS", "GOARCH", "GOFLAGS", "CGO_ENABLED"}, key)
	})
	return append(environment, "GOOS="+runtime.GOOS, "GOARCH="+runtime.GOARCH, "GOFLAGS=", "CGO_ENABLED=0")
}

func findUpgradeTool(loginPATH, name string) (string, error) {
	for _, directory := range filepath.SplitList(loginPATH) {
		if !filepath.IsAbs(directory) {
			continue
		}
		path := filepath.Join(directory, name)
		if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() && info.Mode().Perm()&0o111 != 0 {
			return path, nil
		}
	}
	return "", fmt.Errorf("%s is missing from the node agent's recorded login-shell PATH; run wefty setup after installing it", name)
}

// checkUpgradeGo refuses before the build when the recorded go cannot build
// the fetched source's go.mod version (#1727). An older go still passes when
// its GOTOOLCHAIN policy (auto, the default, or path) lets the build switch
// toolchains itself; only a policy that forbids the switch, such as local or
// a pinned older version, refuses.
func checkUpgradeGo(ctx context.Context, operations upgradeHost, source, directory, goBinary string, environment []string) error {
	payload, err := os.ReadFile(filepath.Join(source, "go.mod"))
	if err != nil {
		return fmt.Errorf("read the source's go.mod: %w", err)
	}
	need := ""
	for _, line := range strings.Split(string(payload), "\n") {
		if fields := strings.Fields(line); len(fields) >= 2 && fields[0] == "go" {
			need = "go" + fields[1]
			break
		}
	}
	if !goversion.IsValid(need) {
		return errors.New("the source's go.mod names no valid go version")
	}
	// Run outside the source, so its go.mod cannot switch toolchains here.
	output, err := operations.command(ctx, directory, environment, goBinary, "env", "-json", "GOVERSION", "GOTOOLCHAIN")
	if err != nil {
		return err
	}
	var goEnv struct{ GOVERSION, GOTOOLCHAIN string }
	if err := json.Unmarshal(output, &goEnv); err != nil {
		return fmt.Errorf("read go env output: %w", err)
	}
	have, _, _ := strings.Cut(goEnv.GOVERSION, " ")
	// A development toolchain has no comparable version; the build decides.
	if !goversion.IsValid(have) || goversion.Compare(have, need) >= 0 {
		return nil
	}
	mode := goEnv.GOTOOLCHAIN
	if _, suffix, found := strings.Cut(mode, "+"); found {
		mode = suffix
	}
	if mode == "auto" || mode == "path" {
		return nil
	}
	return fmt.Errorf("this commit needs Go %s, but the go on the node agent's recorded login-shell PATH is %s and GOTOOLCHAIN=%s does not allow another toolchain; install Go %s or newer there, or allow GOTOOLCHAIN=auto, then rerun wefty upgrade", strings.TrimPrefix(need, "go"), strings.TrimPrefix(have, "go"), goEnv.GOTOOLCHAIN, strings.TrimPrefix(need, "go"))
}

func runUpgradeCommand(ctx context.Context, directory string, environment []string, name string, args ...string) ([]byte, error) {
	command := exec.CommandContext(ctx, name, args...)
	command.Dir, command.Env, command.WaitDelay = directory, environment, time.Second
	output, err := command.Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return nil, fmt.Errorf("%s failed: %w: %s", filepath.Base(name), err, strings.TrimSpace(string(exit.Stderr)))
		}
		return nil, err
	}
	return output, nil
}

func runUpgrade(ctx context.Context, host setupHost, yes bool, warnings io.Writer, drainTimeout ...time.Duration) (result upgradeReport, resultErr error) {
	if host.euid == 0 {
		return upgradeReport{}, errors.New("wefty upgrade must run as the owner, never as root")
	}
	if host.goos != "darwin" && host.goos != "linux" {
		return upgradeReport{}, fmt.Errorf("wefty upgrade supports macOS and Linux fleet installs; this machine runs %s", host.goos)
	}
	if !filepath.IsAbs(host.home) {
		return upgradeReport{}, errors.New("wefty upgrade needs an absolute home folder")
	}
	home, err := filepath.EvalSymlinks(host.home)
	if err != nil {
		return upgradeReport{}, err
	}
	host.home = home
	paths, issues := resolveFleetMaintenancePaths(home, host)
	if len(issues) > 0 {
		return upgradeReport{}, issues[0].err
	}
	operations := upgradeOperations(host)
	store := upgradeGenerationStore(host, paths, operations)
	if err := store.RefusePendingMaintenance("upgrade"); err != nil {
		return result, maintenanceError(err)
	}
	role, err := selectUpgradeRole(paths)
	if err != nil {
		return upgradeReport{}, err
	}
	automaticRolling := false
	if !operations.requestRolling && host.goos == "darwin" && role == "" {
		if _, statErr := operations.statGenerationRoot(store.Root()); statErr == nil {
			profile, err := connprofile.Read(paths.profile)
			if err != nil {
				return result, err
			}
			config, err := ocicontrol.ReadInstalledConfig(paths.nodeConfig)
			if err != nil {
				return result, err
			}
			if profile.Fabric == "plain" && config.ControlSocket == "" {
				// Interrupted rolling receipts own recovery, including incomplete first
				// enrollment. Fresh automatic activation requires a validated catalog.
				if !hasInterruptedRolling(paths) {
					if _, err := readUpgradeCatalog(store); err != nil {
						return result, err
					}
				}
				operations.requestRolling = true
				automaticRolling = true
			}
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return result, statErr
		}
	}
	if !operations.requestRolling && !hasInterruptedRolling(paths) {
		if err := refuseGenerationMaintenance(host, paths, "upgrade"); err != nil {
			return result, err
		}
	}
	if operations.requestRolling || hasInterruptedRolling(paths) {
		profile, err := connprofile.Read(paths.profile)
		if err != nil {
			return result, err
		}
		config, err := ocicontrol.ReadInstalledConfig(paths.nodeConfig)
		if err != nil {
			return result, err
		}
		installation := upgradecompat.PlainMac
		switch {
		case host.goos == "linux":
			installation = upgradecompat.Linux
		case role != "" || profile.Fabric != "plain":
			installation = upgradecompat.FleetMac
		case config.ControlSocket != "":
			installation = upgradecompat.OCIMac
		}
		if installation != upgradecompat.PlainMac {
			return result, refuseUnsupportedRolling(ctx, host, paths, operations, profile, installation)
		}
		if config.NodeID != profile.Identities.Node {
			return result, rollingRefused(upgradecompat.InvalidInventory, "installed node and connection profile differ")
		}
	}
	if role != "" {
		return runFleetUpgrade(ctx, host, paths, role, yes, warnings, drainTimeout...)
	}
	if host.goos == "linux" {
		return upgradeReport{}, errors.New("plain upgrade is Mac-only; on Linux use wefty setup --role control-plane or --role join --join-code CODE")
	}
	if err := refuseRecordedFleetRole(paths, "upgrade"); err != nil {
		return upgradeReport{}, err
	}
	unlock, err := lockSetup(paths, true)
	if err != nil {
		return result, err
	}
	defer unlock()
	if err := store.RefusePendingMaintenance("upgrade"); err != nil {
		return result, maintenanceError(err)
	}
	// Revalidate fresh rolling activation under the installation lock before
	// stale staging cleanup or legacy drain/service/admission recovery. An
	// interrupted rolling receipt retains its own reconstruction protocol.
	if operations.requestRolling && !hasInterruptedRolling(paths) {
		store = upgradeGenerationStore(host, paths, operations)
		if _, err := operations.statGenerationRoot(store.Root()); err == nil {
			if _, err := readUpgradeCatalog(store); err != nil {
				return result, err
			}
		} else if automaticRolling || !errors.Is(err, os.ErrNotExist) {
			return result, &upgradeCatalogFault{Cause: err}
		}
	}
	if !operations.requestRolling && !hasInterruptedRolling(paths) {
		if err := refuseGenerationMaintenance(host, paths, "upgrade"); err != nil {
			return result, err
		}
	}
	var forwardAdmission *upgradeDrainReceipt
	var forwardFrom string
	if hasInterruptedRolling(paths) {
		if operations.requestRelease {
			return result, refuseInterruptedRolling(paths)
		}
		prior, err := readUpgradeRolling(paths)
		if err != nil {
			return result, err
		}
		if operations.requestRolling && prior.RecoveryState == "rollback_refused" {
			boot, err := operations.bootIdentity()
			if err != nil {
				return result, err
			}
			if !hostboot.SameBoot(boot, prior.SystemBootID) {
				return recoverRollingUpgrade(ctx, host, operations, paths, warnings)
			}
			forwardAdmission, err = prepareFurtherRolling(ctx, host, operations, paths, prior, warnings)
			if err != nil {
				return result, err
			}
			forwardFrom = prior.OperationID
		} else {
			return recoverRollingUpgrade(ctx, host, operations, paths, warnings)
		}
	}
	if forwardFrom == "" {
		if err := refuseInterruptedRolling(paths); err != nil {
			return result, err
		}
	}
	if !operations.requestRelease {
		if err := cleanStaleUpgradeDirs(paths.data, ""); err != nil {
			return result, err
		}
	}
	profile, err := connprofile.Read(paths.profile)
	if err != nil {
		return upgradeReport{}, fmt.Errorf("upgrade requires an installed stack; run wefty setup first: %w", err)
	}
	config, err := ocicontrol.ReadInstalledConfig(paths.nodeConfig)
	if err != nil {
		return upgradeReport{}, err
	}
	if profile.Fabric != "plain" || config.ControlSocket != "" || config.NodeID != profile.Identities.Node {
		return upgradeReport{}, errors.New("upgrade requires setup's plain-process node and matching connection profile")
	}
	var recovered, drain *upgradeDrainReceipt
	// Registered first so it runs last, after drain cleanup and the run hint,
	// and before a recovery error returns.
	defer func() {
		result, resultErr = settleUpgradeRecovery(result, resultErr, recovered, drain != nil)
	}()
	defer func() {
		resultErr = upgradeDrainRunHint(ctx, operations, profile, resultErr)
	}()
	if forwardFrom == "" && !operations.requestRelease {
		if recovered, err = recoverUpgradeDrain(ctx, operations, paths, profile, warnings); err != nil {
			return result, err
		}
	}
	nodePlist := filepath.Join(paths.launchAgents, setupNodeAgentLabel+".plist")
	if operations.requestRolling {
		if _, statErr := os.Lstat(filepath.Join(paths.data, agentinstall.Directory)); statErr == nil {
			catalog, readErr := readUpgradeCatalog(upgradeGenerationStore(host, paths, operations))
			if readErr != nil {
				return result, generationControlTransportError(readErr)
			}
			nodePlist = catalog.Generations[catalog.Primary].Plist
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return result, statErr
		}
	}
	plist, err := os.ReadFile(nodePlist)
	if err != nil {
		return upgradeReport{}, err
	}
	loginPATH, err := recordedNodePATH(plist)
	if err != nil {
		return upgradeReport{}, err
	}
	var rolling *rollingUpgrade
	var enrollGeneration bool
	defer func() {
		if drain != nil {
			if (rolling != nil || enrollGeneration) && resultErr != nil {
				probe, cancel := context.WithTimeout(context.WithoutCancel(ctx), upgradeMutationBudget)
				node, err := operations.readNode(probe, profile)
				cancel()
				if err == nil {
					result.ClaimsDisabled = !node.ClaimsEnabled
				}
				return
			}
			if rolling != nil {
				rolling.receipt.RecoveryDrain = drain
				if err := rolling.persist("admission_settling"); err != nil {
					resultErr = err
					return
				}
			}
			restoreErr := finishUpgradeDrain(ctx, operations, paths, profile, drain, false, warnings)
			resultErr = upgradeDrainResult(resultErr, restoreErr, !drain.claimsDisabled)
			result.RestartedServices = slices.Clone(drain.restarted)
			result.ClaimsDisabled = drain.claimsDisabled
			result.upgradeDrainCounts = drain.counts
			if rolling != nil && restoreErr == nil {
				resultErr = rolling.persist("complete")
			} else if enrollGeneration && restoreErr == nil && resultErr == nil {
				r, err := readUpgradeRolling(paths)
				if err != nil {
					resultErr = err
				} else {
					resultErr = writeUpgradeRolling(paths, r, "complete")
				}
			}
		}
	}()
	// Refuse linked work folders, even links to another folder inside home.
	checkDataPaths := []string{paths.data}
	if !operations.requestRelease {
		checkDataPaths = append(checkDataPaths, filepath.Join(paths.data, upgradeSourceName))
	}
	for _, path := range checkDataPaths {
		if info, err := os.Lstat(path); err == nil && (!info.IsDir() || info.Mode()&os.ModeSymlink != 0) {
			return upgradeReport{}, fmt.Errorf("upgrade source path %s must be a real folder", path)
		} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return upgradeReport{}, err
		}
	}
	var curVer, floor string
	if operations.requestRelease {
		if err := verifyUpgradeDataDir(paths.data); err != nil {
			return upgradeReport{}, err
		}
		curVer, floor, err = readSignedUpgradeReceipt(paths)
		if err != nil {
			return upgradeReport{}, fmt.Errorf("verified release upgrade failed; %s: %w", upgradeStackUnchanged, err)
		}
		recoveryFloor, err := readSignedUpgradeRecoveryFloor(paths)
		if err != nil {
			return upgradeReport{}, fmt.Errorf("verified release upgrade failed; %s: %w", upgradeStackUnchanged, err)
		}
		floor = higherReleaseTag(floor, recoveryFloor)
	}
	stage, err := os.MkdirTemp(paths.data, ".upgrade-")
	if err != nil {
		return upgradeReport{}, err
	}
	defer func() {
		if err := os.RemoveAll(stage); err != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("remove upgrade staging folder %s: %w", stage, err))
		}
	}()
	preparation, cancelPreparation := context.WithTimeout(ctx, 15*time.Minute)
	defer cancelPreparation()
	var commit, destination, skillsDir, nextFloor string
	if operations.requestRelease {
		staged, err := stageReleaseUpgrade(preparation, operations, stage, "legacy-plain", curVer, floor)
		if err != nil {
			return upgradeReport{}, fmt.Errorf("verified release upgrade failed; %s: %w", upgradeStackUnchanged, err)
		}
		commit = staged.Verified.Manifest.Version
		destination = staged.BinariesDir
		skillsDir = staged.SkillsDir
		nextFloor = nextAntiDowngradeFloor(floor, commit, operations.allowDowngrade)
		operations.signedCandidateFloor = higherReleaseTag(higherReleaseTag(floor, curVer), commit)
	} else {
		source := filepath.Join(stage, "source")
		destination = filepath.Join(stage, "binaries")
		skillsDir = filepath.Join(source, "skills")
		for _, folder := range []string{source, destination} {
			if err := os.Mkdir(folder, 0o700); err != nil {
				return upgradeReport{}, err
			}
		}
		commit, err = fetchUpgradeSource(preparation, operations, paths, source, loginPATH, warnings)
		if err != nil {
			return upgradeReport{}, fmt.Errorf("upgrade fetch failed; %s: %w", upgradeStackUnchanged, err)
		}
		if err := operations.build(preparation, source, destination, commit, loginPATH); err != nil {
			return upgradeReport{}, fmt.Errorf("upgrade build failed; %s: %w", upgradeStackUnchanged, err)
		}
	}
	for _, name := range setupBinaries {
		if _, err := executableDigest(filepath.Join(destination, name)); err != nil {
			return upgradeReport{}, err
		}
		output, err := operations.command(preparation, stage, upgradeEnvironment(loginPATH), filepath.Join(destination, name), "--version")
		if err != nil || strings.TrimSpace(string(output)) != commit {
			return upgradeReport{}, fmt.Errorf("upgrade version check failed for %s: expected %s, got %q (%v); %s", name, commit, strings.TrimSpace(string(output)), err, upgradeStackUnchanged)
		}
	}
	if operations.requestRelease {
		// Validate plain profile readability on all staged binaries before any
		// stale cleanup, drain recovery, or AlreadyAt return (both nonrolling and rolling).
		if err := checkRollingProfiles(preparation, operations, paths, destination, loginPATH); err != nil {
			return upgradeReport{}, fmt.Errorf("upgrade profile preflight failed; %s: %w", upgradeStackUnchanged, err)
		}
		if operations.requestRolling {
			if _, err := inspectUpgradeProtocols(preparation, operations, filepath.Join(destination, "wefty-agent"), loginPATH); err != nil {
				return upgradeReport{}, err
			}
		}
	}
	if !operations.requestRelease && upgradeAlreadyInstalled(paths, destination, commit) {
		_, err := fmt.Fprintln(warnings, "already at "+commit)
		return upgradeReport{Version: commit, AlreadyAt: true}, err
	}
	live := []string{filepath.Join(paths.data, "l1.sqlite"), filepath.Join(paths.data, "l3.sqlite")}
	for index, path := range live {
		temporary := filepath.Join(stage, fmt.Sprintf("preflight-%d.sqlite", index))
		if err := upgradestate.Snapshot(preparation, path, temporary); err != nil {
			return upgradeReport{}, fmt.Errorf("upgrade state snapshot failed; %s: %w", upgradeStackUnchanged, err)
		}
		name := []string{"wefty-l1", "wefty-l3"}[index]
		if _, err := operations.command(preparation, stage, upgradeEnvironment(loginPATH), filepath.Join(destination, name), "--state-preflight", "--db="+temporary); err != nil {
			return upgradeReport{}, fmt.Errorf("upgrade state preflight failed for %s; %s: %w", name, upgradeStackUnchanged, err)
		}
	}
	var skillRoot *os.Root
	if operations.requestRelease {
		_, skillRoot, err = validateStagedReleaseSkills(paths, skillsDir)
		if err != nil {
			return upgradeReport{}, fmt.Errorf("upgrade skill validation failed; %s: %w", upgradeStackUnchanged, err)
		}
		defer skillRoot.Close()
	} else {
		skillRoot, err = os.OpenRoot(skillsDir)
		if err != nil {
			return upgradeReport{}, fmt.Errorf("upgrade skill source: %w", err)
		}
		defer skillRoot.Close()
	}
	if operations.requestRelease {
		if upgradeAlreadyInstalled(paths, destination, commit) {
			hasDrain, drainErr := hasUpgradeDrainReceipt(paths)
			if drainErr != nil {
				return upgradeReport{}, drainErr
			}
			if hasDrain && forwardFrom == "" {
				if recovered, err = recoverUpgradeDrain(ctx, operations, paths, profile, warnings); err != nil {
					return upgradeReport{}, err
				}
			}
			_, err := fmt.Fprintln(warnings, "already at "+commit)
			return upgradeReport{Version: commit, AlreadyAt: true}, err
		}
		// All signature, archive, version, profile/state preflight, and skill
		// checks succeeded; only now perform stale scratch cleanup and drain recovery.
		if err := cleanStaleUpgradeDirs(paths.data, filepath.Base(stage)); err != nil {
			return result, err
		}
		if forwardFrom == "" {
			if recovered, err = recoverUpgradeDrain(ctx, operations, paths, profile, warnings); err != nil {
				return result, err
			}
		}
	}
	baseline, err := operations.observe(ctx, profile)
	if err != nil {
		return result, upgradeObservationError(ctx, host, err)
	}
	result = upgradeReport{Version: commit, RunningWork: slices.Clone(baseline.ActiveAttempts)}
	if operations.requestRolling {
		rolling, enrollGeneration, err = prepareRollingUpgrade(ctx, host, operations, paths, profile, baseline, destination, commit, loginPATH)
		if err != nil {
			return result, err
		}
		if rolling != nil {
			rolling.receipt.ForwardFromOperation = forwardFrom
			rolling.receipt.ForwardAdmission = forwardAdmission
		}
		if enrollGeneration {
			if _, err = fmt.Fprintln(warnings, "Rolling unavailable: legacy_primary; draining once to install the first generation. Later --rolling upgrades preserve compatible one-shots."); err != nil {
				return result, err
			}
		}
	}
	var before []string
	var saved []setupFile
	activated := false
	nodeStageBegan := false
	written := map[string]string{}
	report := result
	var started, controlsRestarted time.Time
	var controlCtx context.Context
	var cancelControls context.CancelFunc
	defer func() {
		if cancelControls != nil {
			cancelControls()
		}
	}()
	request := setupRequest{
		from:                  destination,
		installedVersion:      commit,
		antiDowngradeFloor:    nextFloor,
		preserveUpgradeSource: operations.requestRelease,
		skillSource:           skillRoot.FS(),
		deferNodeBinary:       true,
		deferSkills:           true,
		lockHeld:              true,
	}
	if rolling != nil || enrollGeneration {
		request.rollingCompletion = func(files []setupFile) error {
			var target *upgradeRollingReceipt
			if rolling != nil {
				target = &rolling.receipt
			} else {
				var err error
				target, err = readUpgradeRolling(paths)
				if err != nil {
					return err
				}
			}
			root, err := os.OpenRoot(paths.home)
			if err != nil {
				return err
			}
			defer root.Close()
			for _, f := range files {
				completion := rollingCompletionFile{Path: filepath.Join(f.folder, f.name), Payload: f.payload, Mode: uint32(f.mode)}
				previous, readErr := readRollingCompletionFile(root, completion)
				if errors.Is(readErr, os.ErrNotExist) {
					completion.PreviouslyMissing = true
				} else if readErr != nil {
					return generationControlTransportError(readErr)
				} else {
					completion.PreviousDigest = payloadDigest(previous)
				}
				target.CompletionFiles = append(target.CompletionFiles, completion)
			}
			if rolling != nil {
				return rolling.persist("installation_writing")
			}
			return writeLegacyRolling(paths, operations, target, target.Phase)
		}
	}
	if rolling != nil || enrollGeneration {
		request.activateGeneration = func(serviceCtx context.Context, base launchagent.Agent) (launchagent.Action, error) {
			if rolling != nil {
				return rolling.activate(serviceCtx, base, filepath.Join(destination, "wefty-agent"), commit, drain)
			}
			return enrollUpgradeGeneration(serviceCtx, host, operations, paths, profile, base, filepath.Join(destination, "wefty-agent"), commit, drain)
		}
	}
	request.wroteFile = func(name string, payload []byte) {
		if name != filepath.Join(paths.configRel, setupManifestName) {
			written[name] = payloadDigest(payload)
		}
	}
	request.beforeWrites = func() error {
		// Setup has validated all destinations and captured the login shell.
		// Only now close admission; build/preflight failures never drain.
		current, err := operations.observe(ctx, profile)
		if err != nil {
			return upgradeObservationError(ctx, host, err)
		}
		for _, attempt := range current.ActiveAttempts {
			recordUpgradeWork(&report.RunningWork, attempt)
		}
		bound := upgradeDrainTimeout
		if len(drainTimeout) > 0 {
			bound = drainTimeout[0]
		}
		if rolling != nil {
			if err := rolling.closeAdmission(ctx, current, bound, &drain, &report.RunningWork); err != nil {
				return err
			}
			baseline, err = operations.observe(ctx, profile)
			if err != nil {
				return err
			}
			return nil
		}
		var deadline time.Time
		current, deadline, err = waitUpgradeGap(ctx, operations, profile, current, yes, bound, warnings, &report.RunningWork, &report.upgradeDrainCounts)
		if err != nil {
			return err
		}
		if enrollGeneration {
			boot, err := operations.bootIdentity()
			if err != nil {
				return err
			}
			receipt := upgradeRollingReceipt{DrainIntentSequenced: true, SignedRelease: operations.requestRelease, CandidateFloor: operations.signedCandidateFloor, Version: 1, Protocol: 1, OperationID: rand.Text(), NodeID: profile.Identities.Node, SystemBootID: boot, Preserved: slices.Clone(report.RunningWork), BinaryDigests: map[string]string{}}
			for _, name := range setupBinaries {
				digest, err := executableDigest(filepath.Join(destination, name))
				if err != nil {
					return err
				}
				receipt.BinaryDigests[name] = digest
			}
			receipt.Candidate.Version = commit
			receipt.Candidate.Digest = strings.TrimPrefix(receipt.BinaryDigests["wefty-agent"], "sha256:")
			if err = writeLegacyRolling(paths, operations, &receipt, "legacy_admission_closing"); err != nil {
				return err
			}
		}
		drainHost := operations
		if enrollGeneration {
			write := drainHost.writeDrain
			drainHost.writeDrain = func(ctx context.Context, config string, drain *upgradeDrainReceipt) error {
				receipt, err := readUpgradeRolling(paths)
				if err != nil {
					return err
				}
				receipt.RecoveryDrain = drain
				if err = writeLegacyRolling(paths, operations, receipt, receipt.Phase); err != nil {
					return err
				}
				if write != nil {
					return write(ctx, config, drain)
				}
				return writeUpgradeDrain(config, drain)
			}
		}
		drain, err = beginUpgradeDrain(ctx, drainHost, paths, profile, current, bound, deadline)
		if err != nil {
			return err
		}
		current, err = waitUpgradeDrain(ctx, operations, profile, drain, yes, bound, warnings, &report.RunningWork)
		if err != nil {
			return err
		}
		baseline = current
		for _, path := range live {
			value, err := upgradestate.Fingerprint(ctx, path)
			if err != nil {
				return err
			}
			before = append(before, value)
		}
		saved, err = saveUpgradeInstall(paths, request.skillSource)
		if err != nil {
			return err
		}
		activated = true
		return nil
	}
	request.serviceContext = func(index int) context.Context {
		if index == 0 {
			started = operations.now()
			controlCtx, cancelControls = context.WithTimeout(ctx, upgradeRenewalWindow)
		}
		if index < 2 {
			return controlCtx
		}
		nodeStageBegan = true
		return ctx
	}
	request.beforeService = func(index int) error {
		if index != 2 {
			return nil
		}
		if rolling != nil {
			current, err := operations.observe(ctx, profile)
			if err != nil {
				return err
			}
			return checkRollingUpgradeReplacement(current, drain)
		}
		current, err := operations.observe(ctx, profile)
		if err != nil {
			return err
		}
		for _, attempt := range current.ActiveAttempts {
			recordUpgradeWork(&report.RunningWork, attempt)
		}
		if err := checkUpgradeReplacement(current, drain, yes); err != nil {
			return err
		}
		drain.OldBoot = current.BootSessionID
		for _, attempt := range current.ActiveAttempts {
			if attempt.Class == contract.JobClassService {
				drain.Services = append(drain.Services, attempt)
			} else if yes {
				if _, err := fmt.Fprintf(warnings, "Ending one-shot job %s attempt %s (--yes).\n", attempt.JobID, attempt.AttemptID); err != nil {
					return err
				}
				if !slices.ContainsFunc(report.RunningWork, func(old l1.NodeActiveAttempt) bool { return old.AttemptID == attempt.AttemptID }) {
					report.RunningWork = append(report.RunningWork, attempt)
				}
			}
		}
		return writeUpgradeDrain(paths.config, drain)
	}
	request.afterService = func(index int, action launchagent.Action) error {
		if index == 1 {
			controlsRestarted = operations.now()
			var elapsed time.Duration
			var err error
			if rolling != nil {
				elapsed, err = rolling.waitControlRenewal(controlCtx, baseline, started, controlsRestarted)
			} else {
				elapsed, err = waitUpgradeRenewal(controlCtx, operations, profile, baseline, started, controlsRestarted)
			}
			report.LeaseRenewal = elapsed
			if err != nil {
				return err
			}
			if rolling != nil {
				if err := rolling.persist("control_plane_renewed"); err != nil {
					return err
				}
			}
			if _, err := fmt.Fprintf(warnings, "Successful node lease renewal after control-plane restart: %s (window %s).\n", elapsed, upgradeRenewalWindow); err != nil {
				return err
			}
		}
		if index == 2 {
			if rolling != nil {
				return rolling.persist("installation_completing")
			}
			// Bootstrapping is not health. Require the replacement node agent to
			// register a new boot and heartbeat; the CLI also probes the run ledger.
			if err := waitUpgradeReplacement(ctx, operations, profile, baseline.BootSessionID, commit, action); err != nil {
				return err
			}
			return nil
		}
		return nil
	}
	report.Setup, err = runSetup(ctx, host, request)
	if err == nil && (rolling != nil || enrollGeneration) {
		catalog, readErr := readUpgradeCatalog(upgradeGenerationStore(host, paths, operations))
		if readErr != nil {
			err = generationControlTransportError(readErr)
		} else {
			primary := catalog.Generations[catalog.Primary]
			for i := range report.Setup.Services {
				if report.Setup.Services[i].Label == setupNodeAgentLabel {
					report.Setup.Services[i].Label = primary.Label
					report.Setup.Services[i].Plist = primary.Plist
				}
			}
		}
	}
	for _, note := range report.Setup.Notes {
		if _, writeErr := fmt.Fprintln(warnings, "Warning:", note); writeErr != nil {
			err = errors.Join(err, writeErr)
		}
	}
	if err == nil {
		if rolling != nil {
			err = rolling.persist("installation_complete")
		}
		return report, err
	}
	if rolling != nil {
		return report, fmt.Errorf("rolling activation interrupted; receipts retained for generation-aware recovery: %w", err)
	}
	if enrollGeneration {
		return report, fmt.Errorf("generation enrollment interrupted; retained generation catalog requires recovery: %w", err)
	}
	if !activated {
		return report, err
	}
	recovery, cancelRecovery := context.WithTimeout(context.WithoutCancel(ctx), time.Duration(setupNodeAgentExitTimeout+90)*time.Second)
	defer cancelRecovery()
	recoveryErr := recoverUpgrade(recovery, host, paths, live, before, saved, nodeStageBegan, written, commit)
	return report, fmt.Errorf("upgrade activation failed: %w; %v", err, recoveryErr)
}

func upgradeAlreadyInstalled(paths setupPaths, staged, commit string) bool {
	payload, err := os.ReadFile(filepath.Join(paths.config, setupManifestName))
	var receipt setupManifest
	if err != nil || json.Unmarshal(payload, &receipt) != nil || receipt.Version != 1 || receipt.InstalledVersion != commit {
		return false
	}
	for _, name := range setupBinaries {
		installed, err := executableDigest(filepath.Join(paths.bin, name))
		if err != nil || installed != receipt.Files[filepath.Join(paths.binRel, name)] {
			return false
		}
		built, err := executableDigest(filepath.Join(staged, name))
		if err != nil || built != installed {
			return false
		}
	}
	return true
}

func upgradeObservationError(ctx context.Context, host setupHost, cause error, fleet ...bool) error {
	if len(fleet) > 0 && fleet[0] {
		return fmt.Errorf("cannot list running work; check the local client service and fleet L1; repair the client service or start L1 on its control plane: %w", cause)
	}
	manager := launchagent.Manager{Run: host.launchctl, UID: host.uid}
	_, err := manager.Run(ctx, launchagent.Launchctl, "print", fmt.Sprintf("gui/%d/%s", host.uid, setupL1Label))
	if errors.Is(err, launchagent.ErrServiceNotFound) {
		return fmt.Errorf("L1 is down; run ~/.local/bin/wefty setup to start it: %w", cause)
	}
	return fmt.Errorf("cannot list running work; check L1; if L1 is down, run ~/.local/bin/wefty setup to start it: %w", cause)
}

// upgradePinError refuses a --commit that the fetched main does not contain.
type upgradePinError struct{ Commit, Main string }

func (e *upgradePinError) Error() string {
	return fmt.Sprintf("commit %s is not on main (fetched main is %s)", e.Commit, e.Main)
}

func fullCommit(commit string) bool {
	if len(commit) != 40 && len(commit) != 64 {
		return false
	}
	for _, ch := range commit {
		if !(ch >= '0' && ch <= '9' || ch >= 'a' && ch <= 'f') {
			return false
		}
	}
	return true
}

// gitAnswerNo reports a Git exit status of 1: rev-parse --verify --quiet for a
// missing commit and merge-base --is-ancestor for a non-ancestor answer this way.
func gitAnswerNo(err error) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) && exit.ExitCode() == 1
}

func fetchUpgradeSource(ctx context.Context, operations upgradeHost, paths setupPaths, source, loginPATH string, warnings ...io.Writer) (string, error) {
	git, err := findUpgradeTool(loginPATH, "git")
	if err != nil {
		return "", err
	}
	clone := filepath.Join(paths.data, upgradeSourceName)
	environment := upgradeEnvironment(loginPATH)
	run := func(args ...string) ([]byte, error) {
		return operations.command(ctx, paths.data, environment, git, append([]string{"-c", "core.hooksPath=/dev/null"}, args...)...)
	}
	info, statErr := os.Lstat(clone)
	if statErr == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("upgrade source path %s must be a real folder", clone)
		}
		output, err := run("--git-dir="+clone, "rev-parse", "--is-bare-repository")
		valid := err == nil && strings.TrimSpace(string(output)) == "true"
		if valid {
			_, err = run("--git-dir="+clone, "rev-parse", "--verify", "refs/heads/main^{commit}")
			valid = err == nil
		}
		if !valid {
			payload, readErr := os.ReadFile(filepath.Join(paths.config, setupManifestName))
			var receipt setupManifest
			if readErr != nil || json.Unmarshal(payload, &receipt) != nil || receipt.Version != 1 || !receipt.UpgradeSource {
				return "", fmt.Errorf("refusing to delete invalid source clone %s: setup receipt lacks upgrade_source ownership evidence; inspect the folder and move it aside before rerunning upgrade", clone)
			}
			for _, writer := range warnings {
				if _, err := fmt.Fprintf(writer, "Removing invalid wefty-owned source clone %s; re-cloning.\n", clone); err != nil {
					return "", err
				}
			}
			if err := os.RemoveAll(clone); err != nil {
				return "", err
			}
			statErr = fs.ErrNotExist
		}
	}
	if errors.Is(statErr, fs.ErrNotExist) {
		if _, err := run("clone", "--bare", "--single-branch", "--branch", "main", operations.remote, clone); err != nil {
			return "", err
		}
	} else if statErr != nil {
		return "", statErr
	}
	if _, err := run("--git-dir="+clone, "fetch", "--no-tags", operations.remote, "+refs/heads/main:refs/heads/main"); err != nil {
		return "", err
	}
	output, err := run("--git-dir="+clone, "rev-parse", "refs/heads/main^{commit}")
	if err != nil {
		return "", err
	}
	commit := strings.TrimSpace(string(output))
	if !fullCommit(commit) {
		return "", errors.New("source did not report a full commit")
	}
	if pin := operations.pin; pin != "" {
		// The clone holds only main's history, so a pin it lacks, or one that
		// a rewritten main no longer reaches, is not on main.
		// The pin must name the commit itself: an annotated tag object that
		// peels to a contained commit is still refused.
		contained := false
		if resolved, err := run("--git-dir="+clone, "rev-parse", "--verify", "--quiet", pin+"^{commit}"); err == nil && strings.TrimSpace(string(resolved)) == pin {
			_, err = run("--git-dir="+clone, "merge-base", "--is-ancestor", pin, commit)
			if err != nil && !gitAnswerNo(err) {
				return "", err
			}
			contained = err == nil
		} else if err != nil && !gitAnswerNo(err) {
			return "", err
		}
		if !contained {
			return "", &upgradePinError{Commit: pin, Main: commit}
		}
		commit = pin
	}
	archive, err := run("--git-dir="+clone, "archive", "--format=tar", commit)
	if err != nil {
		return "", err
	}
	root, err := os.OpenRoot(source)
	if err != nil {
		return "", err
	}
	defer root.Close()
	reader := tar.NewReader(bytes.NewReader(archive))
	for {
		entry, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", err
		}
		name := filepath.FromSlash(strings.TrimSuffix(entry.Name, "/"))
		if !filepath.IsLocal(name) {
			return "", fmt.Errorf("unsafe source path %q", name)
		}
		switch entry.Typeflag {
		case tar.TypeXGlobalHeader:
			continue // git archive records its commit in a global PAX header.
		case tar.TypeDir:
			err = root.MkdirAll(name, 0o700)
		case tar.TypeReg:
			if err = root.MkdirAll(filepath.Dir(name), 0o700); err != nil {
				return "", err
			}
			var file *os.File
			file, err = root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, os.FileMode(entry.Mode)&0o777)
			if err == nil {
				_, err = io.Copy(file, reader)
				err = errors.Join(err, file.Close())
			}
		default:
			return "", fmt.Errorf("upgrade source contains unsupported linked or special entry %s", name)
		}
		if err != nil {
			return "", err
		}
	}
	return commit, nil
}

func observeUpgradeNode(ctx context.Context, profile connprofile.Profile) (l1.Node, error) {
	participant, closeFabric, err := fabricconfig.Open(ctx, fabricconfig.Config{Mode: "plain", PlainFabricID: profile.PlainFabricID, Identity: fabric.Identity{NodeID: profile.Identities.CLI, Tags: []string{l1.DefaultClientPrincipalTag}}})
	if closeFabric != nil {
		defer closeFabric()
	}
	if err != nil {
		return l1.Node{}, err
	}
	clients, err := newAPIClients(participant, profile.L1Address, profile.L3Address)
	if err != nil {
		return l1.Node{}, err
	}
	defer clients.close()
	probe, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	var node l1.Node
	if err := clients.l1.do(probe, http.MethodGet, "/v1/nodes/"+url.PathEscape(profile.Identities.Node), nil, nil, &node, http.StatusOK); err != nil {
		return node, err
	}
	var runs any
	if err := clients.l3.do(probe, http.MethodGet, "/v1/runs?limit=1", nil, nil, &runs, http.StatusOK); err != nil {
		return node, err
	}
	return node, nil
}

// Cancellation alone caps an attempt lease. Read its job through the existing
// public client instead of adding a persisted renewal timestamp to L1.
func observeUpgradeJob(ctx context.Context, profile connprofile.Profile, jobID string) (l1.Job, error) {
	participant, closeFabric, err := fabricconfig.Open(ctx, fabricconfig.Config{Mode: "plain", PlainFabricID: profile.PlainFabricID, Identity: fabric.Identity{NodeID: profile.Identities.CLI, Tags: []string{l1.DefaultClientPrincipalTag}}})
	if closeFabric != nil {
		defer closeFabric()
	}
	if err != nil {
		return l1.Job{}, err
	}
	clients, err := newAPIClients(participant, profile.L1Address, profile.L3Address)
	if err != nil {
		return l1.Job{}, err
	}
	defer clients.close()
	probe, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	var job l1.Job
	err = clients.l1.do(probe, http.MethodGet, "/v1/jobs/"+url.PathEscape(jobID), nil, nil, &job, http.StatusOK)
	return job, err
}

func waitUpgradeRenewal(ctx context.Context, operations upgradeHost, profile connprofile.Profile, baseline l1.Node, started, restarted time.Time) (time.Duration, error) {
	var lastErr error
	// Anchor renewal evidence after the restarts using L1 values. The CLI
	// clock measures only the wait budget, never the age of an L1 timestamp.
	var firstHeartbeat *time.Time
	firstExpiry := map[string]time.Time{}
	for operations.now().Sub(started) < upgradeRenewalWindow && ctx.Err() == nil {
		node, err := operations.observe(ctx, profile)
		if err == nil {
			if firstHeartbeat == nil {
				at := node.LastHeartbeatAt
				firstHeartbeat = &at
			}
			for _, a := range node.ActiveAttempts {
				if _, observed := firstExpiry[a.AttemptID]; !observed {
					firstExpiry[a.AttemptID] = a.LeaseExpiresAt
				}
			}
		}
		if err == nil && node.BootSessionID == baseline.BootSessionID && node.AuthorityGeneration == baseline.AuthorityGeneration && node.LastHeartbeatAt.After(*firstHeartbeat) {
			renewed := true
			for _, old := range baseline.ActiveAttempts {
				for _, current := range node.ActiveAttempts {
					if current.AttemptID == old.AttemptID && !current.LeaseExpiresAt.After(firstExpiry[current.AttemptID]) {
						job, readErr := observeUpgradeJob(ctx, profile, old.JobID)
						if readErr != nil || job.Outcome != contract.JobOutcomeCanceled {
							renewed = false
						}
						if readErr != nil {
							lastErr = readErr
						}
					}
				}
			}
			elapsed := operations.now().Sub(started)
			if renewed && elapsed < upgradeRenewalWindow && ctx.Err() == nil {
				return elapsed, nil
			}
		}
		if err != nil {
			lastErr = err
		}
		if err := operations.wait(ctx, 100*time.Millisecond); err != nil {
			lastErr = err
			break
		}
	}
	return operations.now().Sub(started), fmt.Errorf("no successful node lease renewal within %s after restarting L1 and the run ledger (last observation: %v)", upgradeRenewalWindow, lastErr)
}

func waitUpgradeReplacement(ctx context.Context, operations upgradeHost, profile connprofile.Profile, oldBoot, commit string, action launchagent.Action) error {
	if action == launchagent.Unchanged {
		return nil
	}
	budget, cancel := context.WithTimeout(ctx, upgradeReplacementBudget)
	defer cancel()
	started := operations.now()
	for operations.now().Sub(started) < upgradeReplacementBudget && budget.Err() == nil {
		node, err := operations.observe(budget, profile)
		if err == nil && node.BootSessionID != "" && node.BootSessionID != oldBoot && node.AgentVersion == commit && node.State == contract.NodeAlive && node.LastHeartbeatAt.After(started) {
			return nil
		}
		if err := operations.wait(budget, 100*time.Millisecond); err != nil {
			break
		}
	}
	return fmt.Errorf("replacement node agent did not become healthy within %s", upgradeReplacementBudget)
}

// Save installation files only. No database copy is ever kept for rollback.
func saveUpgradeInstall(paths setupPaths, skillSource fs.FS) ([]setupFile, error) {
	names := []string{filepath.Join(paths.configRel, connprofile.FileName), filepath.Join(paths.configRel, "node.json"), filepath.Join(paths.configRel, setupManifestName)}
	for _, name := range setupBinaries {
		names = append(names, filepath.Join(paths.binRel, name))
	}
	for _, label := range []string{setupL1Label, setupL3Label, setupNodeAgentLabel} {
		names = append(names, filepath.Join(paths.launchAgentsRel, label+".plist"))
	}
	for _, source := range []fs.FS{nil, skillSource} {
		files, err := setupSkillFilesFrom(paths, source)
		if err != nil {
			return nil, err
		}
		for _, file := range files {
			names = append(names, filepath.Join(file.folder, file.name))
		}
	}
	root, err := os.OpenRoot(paths.home)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	var saved []setupFile
	slices.Sort(names)
	for index, name := range names {
		if index > 0 && name == names[index-1] {
			continue
		}
		info, err := root.Lstat(name)
		if errors.Is(err, fs.ErrNotExist) {
			saved = append(saved, setupFile{folder: filepath.Dir(name), name: filepath.Base(name)})
			continue
		}
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("upgrade refuses non-regular installed file %s", name)
		}
		payload, err := root.ReadFile(name)
		if err != nil {
			// Setup repairs an unreadable plain receipt; it is not a rollback
			// authority. Every other installed file still requires a snapshot.
			if name == filepath.Join(paths.configRel, setupManifestName) && canRepairPlainSetupReceipt(paths) {
				continue
			}
			return nil, err
		}
		saved = append(saved, setupFile{folder: filepath.Dir(name), name: filepath.Base(name), payload: payload, mode: info.Mode().Perm()})
	}
	return saved, nil
}

func recoverUpgrade(ctx context.Context, host setupHost, paths setupPaths, live, before []string, saved []setupFile, nodeStageBegan bool, written map[string]string, candidateVersion string) error {
	manager := launchagent.Manager{Run: host.launchctl, UID: host.uid, UnloadBound: time.Duration(setupNodeAgentExitTimeout+15) * time.Second}
	// Quiesce database writers. Preserve the old node agent unless replacement began.
	var stopErrors []error
	labels := []string{setupL3Label, setupL1Label}
	if nodeStageBegan {
		labels = append([]string{setupNodeAgentLabel}, labels...)
	}
	for _, label := range labels {
		if err := manager.Unload(ctx, label); err != nil {
			stopErrors = append(stopErrors, err)
		}
	}
	usedSource := host.upgrade == nil || !host.upgrade.requestRelease
	if len(stopErrors) != 0 {
		return fmt.Errorf("could not stop the stack; rollback refused: %w; receipt refresh: %v; run the newly installed ~/.local/bin/wefty setup to bring the new version up", errors.Join(stopErrors...), refreshPartialUpgradeReceipt(paths, written, candidateVersion, usedSource))
	}
	for index, path := range live {
		after, err := upgradestate.Fingerprint(ctx, path)
		if err != nil || after != before[index] {
			receiptErr := refreshPartialUpgradeReceipt(paths, written, candidateVersion, usedSource)
			return fmt.Errorf("L1 and the run ledger stopped; live database format changed or could not be read; old binaries were not restored; databases were not restored (fingerprint error: %v; receipt: %v); run the newly installed ~/.local/bin/wefty setup to bring the new version up", err, receiptErr)
		}
	}
	root, err := os.OpenRoot(paths.home)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, file := range saved {
		if file.mode == 0 {
			if err := root.Remove(filepath.Join(file.folder, file.name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
			continue
		}
		if _, err := convergeHomeFile(root, file); err != nil {
			return fmt.Errorf("binary rollback failed; stack stopped: %w", err)
		}
	}
	folder, err := root.OpenRoot(paths.launchAgentsRel)
	if err != nil {
		return err
	}
	defer folder.Close()
	for _, label := range []string{setupL1Label, setupL3Label, setupNodeAgentLabel} {
		payload, err := folder.ReadFile(label + ".plist")
		if err != nil {
			return err
		}
		if _, err := manager.Converge(ctx, folder, filepath.Join(paths.launchAgents, label+".plist"), label, payload); err != nil {
			return fmt.Errorf("old binary restart failed: %w", err)
		}
	}
	return errors.New("schema fingerprints unchanged; old installation files restored and services reloaded; live databases preserved")
}

func refreshPartialUpgradeReceipt(paths setupPaths, written map[string]string, candidateVersion string, usedSource bool) error {
	root, err := os.OpenRoot(paths.home)
	if err != nil {
		return err
	}
	defer root.Close()
	payload, err := root.ReadFile(filepath.Join(paths.configRel, setupManifestName))
	if err != nil {
		return err
	}
	var manifest setupManifest
	if err := json.Unmarshal(payload, &manifest); err != nil {
		return err
	}
	manifest.AntiDowngradeFloor = higherReleaseTag(
		higherReleaseTag(manifest.AntiDowngradeFloor, manifest.InstalledVersion),
		candidateVersion,
	)
	manifest.InstalledVersion = ""
	if usedSource {
		manifest.UpgradeSource = true
	}
	if manifest.Files == nil {
		manifest.Files = map[string]string{}
	}
	for name, digest := range written {
		manifest.Files[name] = digest
	}
	payload, err = json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	_, err = convergeHomeFile(root, setupFile{folder: paths.configRel, name: setupManifestName, payload: append(payload, '\n'), mode: 0o600})
	return err
}

func installedStackVersion(nodeConfigPath string) string {
	if nodeConfigPath == "" {
		nodeConfigPath = defaultNodeConfigPath()
	}
	if nodeConfigPath == "" {
		return ""
	}
	path := filepath.Join(filepath.Dir(nodeConfigPath), setupManifestName)
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 1<<20 {
		return ""
	}
	payload, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	var manifest setupManifest
	if json.Unmarshal(payload, &manifest) != nil || manifest.Version != 1 {
		return ""
	}
	return manifest.InstalledVersion
}
