#!/usr/bin/env python3
"""Drop proven macOS services from a segment's list of new processes.

Reads "PID START COMMAND" lines (ps lstart, single spaces) and prints every line
that is not proven harmless, with the reason. launchd starts each service in a
coalition of its own; a fork or exec child keeps its parent's coalition even
after setsid, reparenting to launchd or an environment scrub. A new process is
dropped only if the kernel puts it in another coalition AND its executable is a
known root-owned Apple service file. Anything unreadable or ambiguous is kept.
This reads no arguments or environment and never signals a process.
"""

import ctypes
import os
import stat
import struct
import sys
import time

# From XNU's sys/proc_info.h and sys/proc_info_private.h. A size mismatch
# makes the read fail, which keeps the process on the list.
PROC_PIDTBSDINFO, BSDINFO_SIZE, START_OFFSET = 3, 136, 120
PROC_PIDCOALITIONINFO, COALITIONINFO_SIZE = 20, 40
SF_RESTRICTED = 0x00080000

# The service locations seen in macos-contract job 160727963739. General tool
# directories such as /bin and /usr/bin are deliberately absent.
SYSTEM_SERVICE_ROOTS = (
    "/System/Library/",
    "/System/Cryptexes/App/",
    "/System/Volumes/Preboot/Cryptexes/App/",
    "/System/iOSSupport/System/Library/",
    "/usr/libexec/",
)
# Exact files only: the app extensions are those seen left over in
# macos-contract jobs 161219677632 and 161223701422.
SYSTEM_SERVICE_FILES = (
    "/usr/bin/ssh-agent",
    "/System/Applications/Calendar.app/Contents/Extensions/CalendarIntentsExtension.appex/Contents/MacOS/CalendarIntentsExtension",
    "/System/Applications/Messages.app/Contents/Extensions/MessagesActionExtension.appex/Contents/MacOS/MessagesActionExtension",
    "/System/Applications/TV.app/Contents/PlugIns/TVCacheExtension.appex/Contents/MacOS/TVCacheExtension",
    "/System/Applications/Music.app/Contents/PlugIns/MusicCacheExtension.appex/Contents/MacOS/MusicCacheExtension",
    "/System/Applications/Mail.app/Contents/PlugIns/MailCacheDelete.appex/Contents/MacOS/MailCacheDelete",
)
# Installed with Xcode, outside the protected system volume.
_SIMULATOR = "/Library/Developer/PrivateFrameworks/CoreSimulator.framework/Versions/A/XPCServices/"
SIMULATOR_SERVICE_FILES = tuple(
    f"{_SIMULATOR}{name}.xpc/Contents/MacOS/{name}"
    for name in (
        "com.apple.CoreSimulator.CoreSimulatorService",
        "SimLaunchHost.arm64",
        "SimulatorTrampoline",
    )
)


class Kernel:
    def __init__(self):
        self.lib = ctypes.CDLL("/usr/lib/libproc.dylib")
        self.lib.proc_pidinfo.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int]
        self.lib.proc_pidpath.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32]

    def _info(self, pid, flavor, size):
        buffer = ctypes.create_string_buffer(size)
        return buffer.raw if self.lib.proc_pidinfo(pid, flavor, 0, buffer, size) == size else None

    def birth(self, pid):
        """Start time as (seconds, microseconds)."""
        raw = self._info(pid, PROC_PIDTBSDINFO, BSDINFO_SIZE)
        return struct.unpack_from("=QQ", raw, START_OFFSET) if raw else None

    def coalition(self, pid):
        raw = self._info(pid, PROC_PIDCOALITIONINFO, COALITIONINFO_SIZE)
        return (struct.unpack_from("=Q", raw)[0] or None) if raw else None

    def path(self, pid):
        """The executable the kernel is running, not the claimed argv[0]."""
        buffer = ctypes.create_string_buffer(4096)
        size = self.lib.proc_pidpath(pid, buffer, len(buffer))
        return os.fsdecode(buffer.raw[:size]) if size > 0 else None

    def file(self, path):
        """(resolved path, mode, owner, file flags)"""
        info = os.lstat(path)
        return os.path.realpath(path), info.st_mode, info.st_uid, info.st_flags


def is_apple_service_file(kernel, path):
    system = path.startswith(SYSTEM_SERVICE_ROOTS) or path in SYSTEM_SERVICE_FILES
    if not system and path not in SIMULATOR_SERVICE_FILES:
        return False
    try:
        resolved, mode, owner, flags = kernel.file(path)
    except OSError:
        return False
    return (
        resolved == path
        and stat.S_ISREG(mode)
        and owner == 0
        and not mode & (stat.S_IWGRP | stat.S_IWOTH)
        and (not system or bool(flags & SF_RESTRICTED))
    )


def keep_reason(kernel, segment, pid, started):
    """Why a new process must stay on the list, or None if proven harmless."""
    birth = kernel.birth(pid)
    if birth is None:
        return "unreadable"
    if " ".join(time.strftime("%a %b %d %H:%M:%S %Y", time.localtime(birth[0])).split()) != started:
        return "pid-reused"
    coalition = kernel.coalition(pid)
    if coalition is None:
        return "unreadable"
    if coalition == segment:
        return "segment-owned"
    path = kernel.path(pid)
    if path is None:
        return "unreadable"
    if not is_apple_service_file(kernel, path):
        return "not-apple-service"
    # Every fact above must describe one process, not two that shared a PID.
    if (kernel.coalition(pid), kernel.path(pid), kernel.birth(pid)) != (coalition, path, birth):
        return "changed"
    return None


def main(kernel, lines, output, log):
    segment = kernel.coalition(os.getpid())
    if segment is None or segment != kernel.coalition(os.getppid()):
        raise SystemExit("cannot read the macOS segment's own coalition")
    excluded = 0
    for line in lines:
        line = line.rstrip("\n")
        fields = line.split(None, 6)
        if len(fields) == 7 and fields[0].isdecimal():
            started = " ".join(fields[1:3] + [fields[3].zfill(2)] + fields[4:6])
            reason = keep_reason(kernel, segment, int(fields[0]), started)
        else:
            reason = "malformed"
        if reason is None:
            excluded += 1
        else:
            print(f"{line} [{reason}]", file=output)
    if excluded:
        print(f"Excluded {excluded} new macOS services started outside the segment.", file=log)


if __name__ == "__main__":
    main(Kernel(), sys.stdin, sys.stdout, sys.stderr)
