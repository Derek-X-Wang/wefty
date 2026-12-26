//go:build darwin

package releaseverify

import (
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

// renameDirNoReplace atomically promotes src to dst only if dst does not exist
// (including existing empty directories, files, or symlinks).
func renameDirNoReplace(src, dst string) error {
	err := unix.RenamexNp(src, dst, unix.RENAME_EXCL)
	if errors.Is(err, unix.EEXIST) {
		return fmt.Errorf("%w: %s", ErrStageExists, dst)
	}
	return err
}
