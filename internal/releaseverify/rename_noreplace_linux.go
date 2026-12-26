//go:build linux

package releaseverify

import (
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

// renameDirNoReplace atomically promotes src to dst only if dst does not exist
// (including existing empty directories, files, or symlinks).
func renameDirNoReplace(src, dst string) error {
	err := unix.Renameat2(unix.AT_FDCWD, src, unix.AT_FDCWD, dst, unix.RENAME_NOREPLACE)
	if errors.Is(err, unix.EEXIST) {
		return fmt.Errorf("%w: %s", ErrStageExists, dst)
	}
	return err
}
