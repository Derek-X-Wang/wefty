# Existing Linux authority and older plain Mac — historical receipt

This records one attended conversion of an earlier plain Mac into an existing
Linux authority, at deployed revision `6533c44f`, as the operator reported it.
It changes no joining guidance and establishes no support or acceptance for
this combination. Companion to the
[fleet cutover runbook note](../runbooks/fleet-cutover.md#historical-receipt-older-plain-mac-into-a-linux-authority).

## Reported observations

| Observation | Result in that one run |
| --- | --- |
| Conversion and join | Completed. That join was machine-only; no person identity was enrolled. |
| Admission | Claims enabled. First-registration timing was not verified. |
| First self-check and smoke | Passed (exit 0). |
| Workload | One local task and one explicitly targeted remote task each exited 0; uncommitted files carried over. |
| Status | Exit 12 at first: a completed `upgrade-rolling.json` still referred to the archived generation. Recovered after the operator moved that stale completion record aside. |
| Doctor | Refused with exit 12 because of the existing configuration directory mode (`0755` instead of `0700`). Doctor acceptance is failed. |
| Remote disconnect | NOT-RUN. |
| Reboot | NOT-RUN. |
| Unattended acceptance | NOT-RUN. |

The receipt does not establish the installed binaries' full provenance, the
older plain version, history integrity or both peer directions.

## Source follow-up

A source follow-up merged after the attended run. It was **not deployed** on
the joined Mac, so it changes none of the results above.

- Status and doctor can read a proven, converted rolling receipt as history.
  See the [plain Node upgrade contract](../contracts/plain-node-upgrade.md).
- A conversion can set its own separate configuration directory to `0700`. It
  does **not** repair the configuration directory of an already converted
  installation. See the
  [installation service plan](../contracts/installation-service-plan.md).
