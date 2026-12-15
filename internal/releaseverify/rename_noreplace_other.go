//go:build !darwin && !linux

package releaseverify

import "fmt"

func renameDirNoReplace(_, _ string) error {
	return fmt.Errorf("%w: race-safe no-replace directory promotion is only supported on linux and darwin", ErrUnsupportedPlatform)
}
