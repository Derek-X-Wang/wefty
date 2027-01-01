package main

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/fabric/local"
	"github.com/Derek-X-Wang/wefty/internal/connprofile"
	"github.com/Derek-X-Wang/wefty/internal/execsweep"
	"github.com/Derek-X-Wang/wefty/internal/fabricconfig"
	"github.com/Derek-X-Wang/wefty/l1"
	"github.com/Derek-X-Wang/wefty/l3"
	"golang.org/x/term"
)

//go:embed exec_wrapper.sh
var execWrapper string

var execCleanupScript = execsweep.Script

// The interval is fixed in production. Tests shorten it at this workload seam
// while still executing the shipped wrapper through L1 and the node agent.
var execHeartbeatSeconds = "60"
var execPollInterval = time.Second

// execHeartbeatTick bounds how long the wrapper's liveness loop takes to see
// that the command ended, which delays the end of every run by up to one tick.
const execHeartbeatTick = 0.5

// execHeartbeatSchedule splits the heartbeat period into ticks of at most
// execHeartbeatTick seconds.
func execHeartbeatSchedule() (tick string, ticks int) {
	period, err := strconv.ParseFloat(execHeartbeatSeconds, 64)
	if err != nil || period <= execHeartbeatTick {
		return execHeartbeatSeconds, 1
	}
	return strconv.FormatFloat(execHeartbeatTick, 'f', -1, 64), int(math.Ceil(period / execHeartbeatTick))
}

// Outlast the phase-1 service restart, which must complete in under 30 seconds.
var execReadRecoveryBudget = 40 * time.Second

// A busy service is still there, so a read that follows a live run gives it
// longer than a restart needs. Under sustained host load one production read
// stayed unanswered for the whole restart window while the run went on (#1629).
var execReadOverloadBudget = 5 * time.Minute

// The gap between reads of a busy service doubles from the poll interval up to
// this many poll intervals.
const execReadOverloadGapLimit = 10

var execCancelSettlementBudget = l1.CancelSettlementTimeout

type execParams struct {
	execCapture
	Argv        []string `json:"argv"`
	ExecVersion int      `json:"exec_version,omitempty"`
	Restartable bool     `json:"restartable,omitempty"`
}

func executeExec(ctx context.Context, clients *apiClients, jsonOutput bool, args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("exec", flag.ContinueOnError)
	flags.SetOutput(flagErrorOutput(stderr, jsonOutput))
	var tags stringListFlag
	var maxRuntime time.Duration
	var targetNode, targetSeat string
	var keepRunning, detach, restartable bool
	flags.BoolVar(&keepRunning, "keep-running", false, "stopping ends only watching; the run continues")
	flags.BoolVar(&restartable, "restartable", false, "restart interrupted commands from the same frozen inputs (up to ten restarts)")
	flags.BoolVar(&detach, "detach", false, "return the run ID after acceptance without watching")
	flags.BoolVar(&jsonOutput, "json", jsonOutput, "stream one JSON event per line")
	flags.StringVar(&targetNode, "node", "", "run on this owned Node ID (default: this machine)")
	flags.StringVar(&targetSeat, "seat", "", "run in this Seat's folder and environment, without capturing or copying a checkout")
	flags.Var(&tags, "tag", "additional tag that narrows the selected node's Pinned run (repeatable)")
	flags.DurationVar(&maxRuntime, "max-runtime", 0, "runtime cap; Seat commands require a positive limit (default: cluster setting, shipped as 1h); plain exec has no cap by default")
	flags.Usage = func() {
		fmt.Fprintln(flags.Output(), "Usage: wefty exec [--tag TAG] [--max-runtime D] [--restartable] [--keep-running | --detach] [--json] -- <command...>\nFreeze the checkout and local changes; run on this machine's node by default. Use --node NODE for another owned node.\nStream output; exit 0 on pass, 10 on command failure, or 13 for unavailable evidence/restart limit. Stopping cancels the run unless --keep-running is set.")
		fmt.Fprintln(flags.Output(), "Usage: wefty exec --seat SEAT_ID [--max-runtime D] [--keep-running | --detach] [--json] -- <command...>\nInside a checkout, syncs work before the command and starts in the same relative folder. Outside a checkout, runs in the Seat's folder. Dependencies stay; the caller's checkout wins.\nEvery Seat command has a limit (cluster default, shipped as 1h); use a positive --max-runtime for a longer limit. --node, --tag and --restartable do not fit a Seat Run.")
		flags.PrintDefaults()
	}
	if err := parseCommandFlags(flags, args, false); err != nil {
		return flagUsageError(err)
	}
	separator := len(args) - flags.NArg() - 1
	if separator < 0 || flags.NArg() == 0 || args[separator] != "--" {
		return usageError("usage: wefty exec [--node NODE] [--tag TAG] [--max-runtime D] [--restartable] [--keep-running | --detach] [--json] -- <command...>; or wefty exec --seat SEAT_ID -- <command...>")
	}
	if keepRunning && detach {
		return usageError("--keep-running and --detach are alternatives")
	}
	argv := flags.Args()
	for _, arg := range argv {
		if strings.ContainsRune(arg, 0) {
			return usageError("command arguments cannot contain NUL")
		}
	}
	set := make(map[string]bool)
	flags.Visit(func(f *flag.Flag) { set[f.Name] = true })
	if set["seat"] {
		if !seatCLIIdentifier.MatchString(targetSeat) {
			return usageError("--seat requires a valid Seat ID (seat_<32 lowercase hex>)")
		}
		for _, refusal := range []struct{ flag, reason string }{
			{"node", "the Seat decides the node"},
			{"tag", "the Seat decides placement"},
			{"restartable", "Seat state cannot be replayed"},
		} {
			if set[refusal.flag] {
				return usageError(fmt.Sprintf("--%s cannot be used with --seat: %s", refusal.flag, refusal.reason))
			}
		}
		if set["max-runtime"] && maxRuntime <= 0 {
			return usageError("a Seat command always has a limit; use a positive --max-runtime for a longer limit")
		}
	}
	seconds := int(maxRuntime / time.Second)
	if maxRuntime%time.Second != 0 {
		seconds++
	}
	if maxRuntime < 0 {
		return usageError("--max-runtime must not be negative")
	}
	if err := contract.ValidateLimitSeconds("limits.max_runtime_seconds", seconds); err != nil {
		return usageError(err.Error())
	}
	// Refuse oversized argv before doing a potentially expensive capture.
	preliminary, _ := json.Marshal(execParams{Argv: argv})
	if len(preliminary) > l3.MaxDispatchedRunParamsBytes {
		return usageError("exec params exceed the 64 KiB mailbox limit")
	}
	if clients.l3.address == "" {
		return usageError("this command requires --l3, which is not configured")
	}
	if set["seat"] {
		return executeSeatExec(ctx, clients, targetSeat, argv, seconds, keepRunning, detach, jsonOutput, stdout, stderr)
	}
	// Only exec restores default signal handling after the first signal.
	// A second Ctrl-C exits immediately; a later exec sweeps abandoned captures.
	ctx, stopSignalContext := execSignalContext(ctx)
	defer stopSignalContext()
	// Temp deletion must not delay submission. A later sweep finishes any
	// allocation left when this command exits or its context is cancelled.
	ownerRoot, err := execStorageRoot()
	if err != nil {
		return err
	}
	ownerRoots := []string{ownerRoot}
	if execStorageGOOS == "darwin" && os.Getenv("WEFTY_EXEC_STORAGE_ROOT") == "" {
		ownerRoots = append(ownerRoots, filepath.Join(os.TempDir(), "wefty-exec"))
	}
	go func() {
		_ = execsweep.SweepTempDirs(ctx, ownerRoots)
	}()
	if err := sweepExecStorage(ctx, clients, stderr); err != nil {
		return err
	}
	node, err := resolveLocalNodeRecord(ctx, clients)
	if err != nil {
		return err
	}
	node, crossNode, err := selectExecNode(ctx, clients, node, targetNode)
	if err != nil {
		return err
	}
	if restartable && !node.Capabilities[l1.CapabilityOneshotRestartable] {
		return &apiResponseError{Service: "L1", StatusCode: http.StatusConflict, APIError: contract.APIError{Code: contract.ErrorConflict, Retryable: true, Message: fmt.Sprintf("node %q needs an upgrade before restartable exec (missing %s)", node.NodeID, l1.CapabilityOneshotRestartable)}}
	}
	carried := l1NormalizedTags(node.AuthoritativeTags)
	var missing []string
	for _, tag := range l1NormalizedTags(tags) {
		if !slices.Contains(carried, tag) {
			missing = append(missing, tag)
		}
	}
	if len(missing) > 0 {
		if crossNode {
			return usageError(fmt.Sprintf("selected node %q does not carry tag(s) %s; selected node carries tag(s) %s", node.NodeID, strings.Join(missing, ", "), strings.Join(carried, ", ")))
		}
		return usageError(fmt.Sprintf("this machine's node does not carry tag(s) %s; exec runs on this machine's node, so --tag is rarely needed; this machine's node carries tag(s) %s", strings.Join(missing, ", "), strings.Join(carried, ", ")))
	}
	resolvedTags, err := pinnedImageTags(tags, node.NodeID, true)
	if err != nil {
		if crossNode {
			return usageError("exec --tag conflicts with the selected node's stable-node tag")
		}
		return usageError("exec --tag conflicts with this machine's stable-node tag")
	}
	cwd, err := os.Getwd()
	if err != nil {
		return err
	}
	capture, err := captureExecWithWait(ctx, cwd, clients.wait)
	if err != nil {
		return err
	}
	execVersion := 1
	if crossNode || restartable {
		capture, err = uploadExecBundle(ctx, clients, capture)
		if err != nil {
			return errorsWithCleanup(err, capture.Storage)
		}
		execVersion = 2
	}
	params, err := json.Marshal(execParams{execCapture: capture, Argv: argv, ExecVersion: execVersion, Restartable: restartable})
	if err != nil {
		return errorsWithCleanup(err, capture.Storage)
	}
	if len(params) > l3.MaxDispatchedRunParamsBytes {
		return errorsWithCleanup(usageError("exec params exceed the 64 KiB mailbox limit"), capture.Storage)
	}
	key, err := ensureIdempotencyKey("")
	if err != nil {
		return errorsWithCleanup(err, capture.Storage)
	}
	script := buildExecWrapper(capture, argv)
	if crossNode || restartable {
		script, err = buildExecBundleWrapper(capture, argv)
		if err != nil {
			return errorsWithCleanup(err, capture.Storage)
		}
	}
	digest := sha256.Sum256([]byte(script))
	mode := uint32(0700)
	request := l3.CreateRunRequest{Restartable: restartable, Params: params, Tags: resolvedTags, InlineScript: &l3.InlineScriptInput{Content: script, SHA256: hex.EncodeToString(digest[:]), Interpreter: []string{"/bin/bash"}, Mode: &mode}}
	if seconds > 0 {
		request.Limits = &contract.RunLimits{MaxRuntimeSeconds: seconds}
	}
	if ctx.Err() != nil {
		return errorsWithCleanup(ctx.Err(), capture.Storage)
	}
	writeExecIgnoredDependencyNotice(ctx, stderr, &capture)
	// Submission follows the caller's cancellation. If an acknowledgement is
	// lost, bounded retries reuse the same frozen request and random key.
	// After a signal, recovery is read-only: it must never create a new run.
	submitCtx, stop := context.WithTimeout(ctx, 30*time.Second)
	accepted, uncertain, err := submitExecRun(submitCtx, clients, request, key, stderr)
	stop()
	if err != nil {
		if !uncertain {
			return errorsWithCleanup(err, capture.Storage)
		}
		if ctx.Err() != nil {
			recovered, recoverErr := recoverExecAcceptance(clients, capture.Storage)
			if recoverErr == nil {
				retireSubmittedExecCapture(capture, recovered, stderr)
				if detach {
					return printExecDetached(stdout, jsonOutput, recovered)
				}
				if keepRunning {
					return endExecObservation(clients, capture, contract.RunRecord{RunID: recovered}, jsonOutput, stdout, stderr, ctx.Err())
				}
				return cancelExecObservation(clients, capture, recovered, jsonOutput, stdout, stderr, ctx.Err())
			}
		}
		fmt.Fprintf(stderr, "wefty: snapshot retained at %s (key %s)\n", capture.Storage, key)
		return &unavailableError{cause: fmt.Errorf("exec submission could not be confirmed (key %s); snapshot retained at %s: %w", key, capture.Storage, err)}
	}
	runID := accepted.RunID
	retireSubmittedExecCapture(capture, runID, stderr)
	observeNodeID := node.NodeID
	if crossNode {
		// Caller load cannot describe the other Node.
		observeNodeID = ""
	}
	return observeSubmittedExecRun(ctx, clients, runID, observeNodeID, capture, keepRunning, detach, jsonOutput, stdout, stderr)
}

// Captured commands and Seat commands share watching, signal and exit policy.
func observeSubmittedExecRun(ctx context.Context, clients *apiClients, runID, observeNodeID string, capture execCapture, keepRunning, detach, jsonOutput bool, stdout, stderr io.Writer) error {
	var err error
	if detach {
		if err = printExecDetached(stdout, jsonOutput, runID); err == nil {
			writeExecAcceptanceHint(ctx, stderr, jsonOutput, runID)
		}
		return err
	}
	if _, err = fmt.Fprintf(stderr, "wefty: run %s\n", runID); err != nil {
		return endExecObservation(clients, capture, contract.RunRecord{RunID: runID}, jsonOutput, stdout, stderr, err)
	}
	writeExecAcceptanceHint(ctx, stderr, jsonOutput, runID)
	if ctx.Err() != nil {
		if keepRunning {
			return endExecObservation(clients, capture, contract.RunRecord{RunID: runID}, jsonOutput, stdout, stderr, ctx.Err())
		}
		return cancelExecObservation(clients, capture, runID, jsonOutput, stdout, stderr, ctx.Err())
	}
	record, err := observeExecRunOutput(ctx, clients, runID, observeNodeID, jsonOutput, stdout, stderr)
	if err != nil && !runIsTerminal(record.Status) {
		if ctx.Err() != nil && !keepRunning {
			return cancelExecObservation(clients, capture, runID, jsonOutput, stdout, stderr, ctx.Err())
		}
		if record.RunID == "" {
			record.RunID = runID
		}
		return endExecObservation(clients, capture, record, jsonOutput, stdout, stderr, err)
	}
	if err != nil && (jsonOutput || ctx.Err() == nil) {
		fmt.Fprintf(stderr, "wefty: warning: could not drain logs for terminal run %s: %v\n", runID, err)
	}
	result := reportExecFinished(ctx, clients, record, capture, jsonOutput, stdout, stderr)
	if capture.Storage != "" {
		if err = cleanupExecStorage(capture.Storage); err != nil {
			fmt.Fprintf(stderr, "wefty: warning: %v\n", err)
		}
	}
	return result
}

type execAcceptanceRouteKey struct{}

const standardExecDisplayToken = `"$HOME/.local/bin/wefty"`

// Both streams must belong to a terminal. Verify the binary against the
// current PATH, then pin its canonical path: the caller's next command may
// have a different PATH altogether.
func directExecTerminalBinary(stdout, stderr io.Writer) string {
	if stdout != os.Stdout || stderr != os.Stderr || !term.IsTerminal(int(os.Stdout.Fd())) || !term.IsTerminal(int(os.Stderr.Fd())) {
		return ""
	}
	account, err := user.Current()
	if err != nil || !execAcceptanceCallerContext(os.Getenv("HOME"), account.HomeDir, os.Getuid(), os.Geteuid(), os.Getenv) {
		return ""
	}
	binary, err := os.Executable()
	if err != nil {
		return ""
	}
	lookup, err := exec.LookPath("wefty")
	if err != nil || filepath.Base(os.Args[0]) != "wefty" {
		return ""
	}
	return execAcceptanceDisplayBinary(verifiedExecBinary(binary, lookup), account.HomeDir)
}

// These are recognizable cases where even a terminal does not establish the
// caller's ordinary local account. This is not a general wrapper detector.
func execAcceptanceCallerContext(home, accountHome string, uid, effectiveUID int, getenv func(string) string) bool {
	if !filepath.IsAbs(home) || home != accountHome || uid == 0 || uid != effectiveUID {
		return false
	}
	for _, name := range []string{"SUDO_USER", "SUDO_UID", "SUDO_COMMAND", "SSH_CONNECTION", "SSH_CLIENT", "SSH_TTY"} {
		if getenv(name) != "" {
			return false
		}
	}
	return true
}

func verifiedExecBinary(binary, lookup string) string {
	if !filepath.IsAbs(binary) || !filepath.IsAbs(lookup) {
		return ""
	}
	canonical, err := filepath.EvalSymlinks(binary)
	if err != nil || !filepath.IsAbs(canonical) {
		return ""
	}
	actual, err := os.Stat(binary)
	if err != nil || !actual.Mode().IsRegular() || actual.Mode().Perm()&0111 == 0 {
		return ""
	}
	found, err := os.Stat(lookup)
	if err != nil || !os.SameFile(actual, found) {
		return ""
	}
	resolved, err := os.Stat(canonical)
	if err != nil || !os.SameFile(actual, resolved) {
		return ""
	}
	return canonical
}

// Only the exact canonical setup installation has a fixed, public HOME-relative
// spelling. Emit the literal shell token, never the caller's actual home path.
func execAcceptanceDisplayBinary(binary, home string) string {
	if filepath.IsAbs(home) && filepath.Clean(home) == home && binary == filepath.Join(home, ".local", "bin", "wefty") {
		return standardExecDisplayToken
	}
	if safeExecDisplayPath(binary, home) {
		return binary
	}
	return ""
}

// Other installation paths must be conventional public locations. Arbitrary
// checkout paths, private symlink targets and other paths under HOME are omitted.
func safeExecDisplayPath(binary, home string) bool {
	switch binary {
	case "/usr/bin/wefty", "/usr/local/bin/wefty", "/opt/homebrew/bin/wefty", "/opt/local/bin/wefty":
	default:
		return false
	}
	if home == "" {
		return true
	}
	relative, err := filepath.Rel(home, binary)
	return err == nil && (relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)))
}

// The default profile and its client participant are selected for both exec
// and cancel. Reproduce safe explicit endpoint flags; a named profile, custom
// socket, legacy embedded tsnet state, or any other selector cannot be exposed.
// Clear routing environment variables in the copyable command so a wrapper
// that removed an override from its own environment cannot redirect cancellation.
func execAcceptanceCancelPrefix(options globalOptions, config fabricconfig.Config, getenv func(string) string, binary string) string {
	if (binary != standardExecDisplayToken && !safeExecDisplayPath(binary, "")) || options.jsonOutput || options.profilePath != "" || config.AuthKey != "" || config.Ephemeral ||
		(config.Mode != "plain" && config.ExpectedIdentity == nil) ||
		options.l1Address == "" || options.l3Address == "" {
		return ""
	}
	environment := []struct{ name, flag string }{
		{connprofile.EnvironmentVariable, "profile"},
		{l1AddressEnv, "l1"},
		{l3AddressEnv, "l3"},
		{local.SocketEnvironment, ""},
		{"WEFTY_DEV_PLAIN_USER_ID", ""},
		{"WEFTY_DEV_PLAIN_DEVICE_ID", ""},
		{"WEFTY_DEV_PLAIN_FABRIC_ID", ""},
		{"TS_AUTHKEY", ""},
		{"TS_CONTROL_URL", ""},
	}
	command := "/usr/bin/env"
	for _, variable := range environment {
		// The existing resolver deliberately never reads the join credential
		// for enrolled participants. Preserve that boundary here as well.
		ignoredCredential := variable.name == "TS_AUTHKEY" && config.ExpectedIdentity != nil
		if !ignoredCredential && getenv(variable.name) != "" && !options.explicitFlags[variable.flag] {
			return ""
		}
		command += " -u " + variable.name
	}
	if binary == standardExecDisplayToken {
		command += " " + standardExecDisplayToken
	} else {
		command += " " + quoteExecShellArgument(binary)
	}
	for name := range options.explicitFlags {
		switch name {
		case "profile", "fabric", "l1", "l3":
		default:
			return ""
		}
	}
	if options.explicitFlags["fabric"] {
		if config.Mode != "plain" && config.Mode != "tsnet" {
			return ""
		}
		command += " --fabric=" + config.Mode
	}
	for _, endpoint := range []struct{ flag, address, standard string }{
		{"l1", options.l1Address, l3.DefaultL1Address},
		{"l3", options.l3Address, l3.DefaultL3Address},
	} {
		if !options.explicitFlags[endpoint.flag] {
			continue
		}
		// Literal loopback addresses and the public logical defaults contain
		// no private host names, credentials or arbitrary shell text.
		address, err := netip.ParseAddrPort(endpoint.address)
		if endpoint.address != endpoint.standard && (err != nil || !address.Addr().IsLoopback() || address.Addr().Zone() != "" || address.Port() == 0) {
			return ""
		}
		command += " --" + endpoint.flag + "=" + quoteExecShellArgument(endpoint.address)
	}
	return command + " cancel"
}

func writeExecAcceptanceHint(ctx context.Context, stderr io.Writer, jsonOutput bool, runID string) {
	prefix, _ := ctx.Value(execAcceptanceRouteKey{}).(string)
	if prefix == "" || jsonOutput || ctx.Err() != nil {
		return
	}
	// New Run IDs are typed, lowercase hexadecimal handles. Other values may
	// be interpreted as Job IDs by cancel, or contain arbitrary text.
	id, ok := strings.CutPrefix(runID, "run_")
	if !ok || len(id) != 32 || strings.ToLower(id) != id {
		return
	}
	if _, err := hex.DecodeString(id); err != nil {
		return
	}
	// This optional notice never changes the observation or exit policy.
	fmt.Fprintf(stderr, "wefty: cancel only on the same machine, as the same user, with the same HOME and unchanged connection config. Run `%s %s`\n", prefix, runID)
}

func quoteExecShellArgument(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'"
}

func buildExecWrapper(capture execCapture, argv []string) string {
	return buildExecWrapperFromTemplate(execWrapper, capture, argv)
}

// Adapt only a trusted template, before shell-quoting caller data into it.
func buildExecWrapperFromTemplate(template string, capture execCapture, argv []string) string {
	quote := quoteExecShellArgument
	var input strings.Builder
	tick, ticks := execHeartbeatSchedule()
	fmt.Fprintf(&input, "storage=%s\nfolder=%s\nheartbeat_tick=%s\nheartbeat_ticks=%d\ncommand=()\n", quote(capture.Storage), quote(capture.Folder), quote(tick), ticks)
	if capture.Storage != "" {
		input.WriteString("exec_sweep_notebook=${WEFTY_EXEC_SWEEP_NOTEBOOK:-}\n")
	} else {
		input.WriteString("exec_sweep_notebook=''\n")
	}
	// Scalar assignment avoids Bash 3.2 compound-array parsing of control bytes.
	for i, arg := range argv {
		fmt.Fprintf(&input, "command[%d]=%s\n", i, quote(arg))
	}
	script := strings.Replace(template, "__WEFTY_EXEC_CLEANUP__", execCleanupScript, 1)
	return strings.Replace(script, "__WEFTY_EXEC_INPUT__", input.String(), 1)
}

func submitExecRun(ctx context.Context, clients *apiClients, request l3.CreateRunRequest, key string, stderr io.Writer, seatCredential ...string) (acceptedOutput, bool, error) {
	var accepted acceptedOutput
	var err error
	uncertain := false
	announcedRecovery := false
	for attempt := 0; attempt < 4; attempt++ {
		if ctx.Err() != nil {
			return accepted, uncertain, ctx.Err()
		}
		accepted, err = clients.submitRun(ctx, request, key, seatCredential...)
		if err == nil && accepted.RunID != "" {
			return accepted, false, nil
		}
		var response *apiResponseError
		if !errors.As(err, &response) {
			uncertain = true
			if err == nil {
				err = fmt.Errorf("submission acknowledgement has no run ID")
			}
		}
		// L3 can commit the run and then fail its response read. A server
		// internal error therefore leaves acceptance uncertain too.
		if response != nil && response.StatusCode >= 500 && response.APIError.Code != contract.ErrorUnavailable {
			uncertain = true
		}
		if uncertain && !announcedRecovery {
			fmt.Fprintf(stderr, "wefty: submission reply lost; recovering acceptance for key %s\n", key)
			announcedRecovery = true
		}
		if ctx.Err() != nil {
			return accepted, uncertain, ctx.Err()
		}
		if response != nil && response.StatusCode < 500 && !isRetryableL1Answer(err) {
			return accepted, uncertain, err
		}
		if attempt < 3 {
			if e := clients.wait(ctx, readRetryBackoff(attempt)); e != nil {
				return accepted, uncertain, e
			}
		}
	}
	return accepted, uncertain, err
}

// The capture's random private path identifies this call in its immutable
// params. An interrupted POST may have committed; find it with public reads
// rather than resubmitting after the caller has asked to stop.
func recoverExecAcceptance(clients *apiClients, storage string) (string, error) {
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	for {
		record, found, err := findExecAcceptance(ctx, clients, storage)
		if err != nil {
			return "", err
		}
		if found {
			return record.RunID, nil
		}
		if err := clients.wait(ctx, 100*time.Millisecond); err != nil {
			return "", err
		}
	}
}

// One complete public-read pass is shared by lost-reply recovery and the
// storage sweep. A successful miss is distinct from an unverifiable capture.
func findExecAcceptance(ctx context.Context, clients *apiClients, storage string) (contract.RunRecord, bool, error) {
	cursor := ""
	for {
		page, err := clients.listRunsPage(ctx, "", 100, cursor, true)
		if err != nil {
			return contract.RunRecord{}, false, err
		}
		for _, run := range page.Runs {
			record, err := clients.getRun(ctx, run.RunID)
			if err != nil {
				return contract.RunRecord{}, false, err
			}
			var params execParams
			if json.Unmarshal(record.Params, &params) == nil && params.Storage == storage {
				return record, true, nil
			}
		}
		if page.NextCursor == "" {
			return contract.RunRecord{}, false, nil
		}
		cursor = page.NextCursor
	}
}

// execSignalContext returns the context exec observes. When the CLI carries
// a signal reset, exec sees cancellation only after default signal handling
// is back. Every stop path prints feedback, and a reset that lagged behind it
// would let the first signal's handler swallow a second Ctrl-C.
func execSignalContext(parent context.Context) (context.Context, context.CancelFunc) {
	reset, ok := parent.Value(execSignalResetKey{}).(context.CancelFunc)
	if !ok {
		return parent, func() {}
	}
	ctx, cancel := context.WithCancelCause(context.WithoutCancel(parent))
	go func() {
		select {
		case <-parent.Done():
			reset()
			cancel(context.Cause(parent))
		case <-ctx.Done():
		}
	}()
	return ctx, func() { cancel(context.Canceled) }
}

func cancelExecRun(clients *apiClients, runID, storage string, cause error, stderr io.Writer, retainedAt ...string) error {
	retained := storage
	if len(retainedAt) > 0 {
		retained = retainedAt[0]
	}
	// Feedback must precede the network call, including a stalled L3.
	fmt.Fprintf(stderr, "wefty: cancelling run %s\n", runID)
	ctx, stop := context.WithTimeout(context.Background(), execCancelSettlementBudget)
	defer stop()
	var record contract.RunRecord
	// A run cancel that committed but whose post-change read expired is
	// resent once (#1558): L3 and L1 answer a repeat with the cancelled run.
	_, err := clients.l3.mutate(ctx, resendRunCancel(runID), http.MethodPost, "/v1/runs/"+url.PathEscape(runID)+"/cancel", nil, &record, http.StatusOK)
	if err != nil {
		if retained != "" {
			fmt.Fprintf(stderr, "wefty: snapshot retained at %s\n", retained)
		}
		return fmt.Errorf("could not confirm cancellation of run %s%s: %w", runID, execRetainedSuffix(retained), err)
	}
	// L1 reserves cancellation independently of the eventual process result.
	// Terminal observation below serves only storage cleanup, not the verdict.
	fmt.Fprintf(stderr, "wefty: cancelled run %s\n", runID)
	for !runIsTerminal(record.Status) {
		if err = clients.wait(ctx, 100*time.Millisecond); err != nil {
			break
		}
		record, err = readExec(ctx, clients, nil, func(readCtx context.Context) (contract.RunRecord, error) {
			return clients.getRun(readCtx, runID)
		})
		if err != nil {
			break
		}
	}
	if err != nil {
		fmt.Fprintf(stderr, "wefty: warning: could not confirm run %s ended%s: %v\n", runID, execRetainedSuffix(retained), err)
	} else if storage != "" {
		if err = cleanupExecStorage(storage); err != nil {
			fmt.Fprintf(stderr, "wefty: warning: %v\n", err)
		}
	}
	return fmt.Errorf("cancelled run %s: %w", runID, cause)
}

func execRetainedSuffix(storage string) string {
	if storage == "" {
		return ""
	}
	return "; snapshot retained at " + storage
}

func printExecDetached(stdout io.Writer, jsonOutput bool, runID string) error {
	if jsonOutput {
		return writeJSONLine(stdout, struct {
			RunID string `json:"run_id"`
		}{runID})
	}
	_, err := fmt.Fprintln(stdout, runID)
	return err
}
