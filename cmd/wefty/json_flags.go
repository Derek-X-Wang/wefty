package main

import (
	"fmt"
	"strconv"
	"strings"
)

// Value-taking flags protect their next argument from global --json extraction
// and help routing. Linux privilege bypass uses the actual command parse.
// Keep this vocabulary in sync with command registrations (including authoring
// and platform-specific commands); TestJSONValueFlagVocabulary checks it.
const jsonValueFlags = `o button dy dx screenshot agent-path allowed-mount-root argv auth-key backup-cap cap
computer-default-image computer-shared-seat-limit computer-seat-memory-bytes computer-dedicated-cap
host-vm-idle-wait host-vm-minimum-free-bytes
seat-start-wait computer-idle-wait seat-idle-wait seat-warning-wait seat-command-max-runtime
capability claims-enabled class commit control-url coordinator-url cpu-millicores cursor device-id dir disk-bytes drain-timeout
envelope-schema envelope-schema-file evidence-file fabric fabric-id fabric-name
file follow-for from oci-config helper-checksum idempotency-key image install-manifest instance-key
intent-file intent-revision interpreter join-code key kind l1 l3 lang limit local-port manifest
manifest-digest max-cost max-inflight max-runtime memory-bytes memory-capacity-bytes
memory-reserve-bytes mode mount name network node node-config node-id operator-user origin
out outcome params params-file path payload-file payload-json-file permission
plain-device-id plain-fabric-id plain-identity plain-user-id policy-revision
poll-interval probe-archive probe-digest probe-reference profile published-port ready-file reason
reference restart revision role runtime-handler script session-token-file setup-state
seat seat-limit idle-action computer socket state state-dir status step storage-generation storage-id submit-intent-revision
submitter summary tag tail timeout unit-directory version wait wait-timeout workflow-ref
vm-memory vm-cpus vm-disk window working-directory`

func removeBoolFlag(args []string, name string) ([]string, bool, error) {
	valueFlags := make(map[string]bool)
	for _, valueFlag := range strings.Fields(jsonValueFlags) {
		valueFlags[valueFlag] = true
	}
	filtered := make([]string, 0, len(args))
	enabled := false
	// --wait is boolean on grant/revoke, but takes a duration on storage commands.
	// Track the first two positional command words while protecting flag values.
	var command []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			filtered = append(filtered, args[i:]...)
			break
		}
		if arg == name {
			enabled = true
			continue
		}
		if value, ok := strings.CutPrefix(arg, name+"="); ok {
			parsed, err := strconv.ParseBool(value)
			if err != nil {
				return nil, true, fmt.Errorf("invalid boolean value %q for %s", value, name)
			}
			enabled = parsed
			continue
		}
		filtered = append(filtered, arg)
		if flagArgumentTakesValue(arg, command, valueFlags) && i+1 < len(args) {
			i++
			filtered = append(filtered, args[i])
		} else if !strings.HasPrefix(arg, "-") && len(command) < 2 {
			command = append(command, arg)
			if len(command) == 2 && command[0] == "seat" && isSeatScreenCommand(command[1]) {
				count := seatScreenPositionals(command[1])
				for count > 0 && i+1 < len(args) {
					i++
					filtered = append(filtered, args[i])
					count--
				}
			}
		}
	}
	return filtered, enabled, nil
}

// --wait is boolean on grant/revoke and takes a duration elsewhere.
// --computer is boolean on services create and takes a name on seat request.
func flagArgumentTakesValue(arg string, command []string, valueFlags map[string]bool) bool {
	flagName := strings.TrimLeft(arg, "-")
	if flagName == "wait" && len(command) >= 2 && command[0] == "services" && (command[1] == "grant" || command[1] == "revoke") {
		return false
	}
	if flagName == "computer" && len(command) >= 2 && command[0] == "services" && command[1] == "create" {
		return false
	}
	return strings.HasPrefix(arg, "-") && valueFlags[flagName]
}
