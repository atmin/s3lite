//go:build !windows

package s3lite

import "os"

// syncDir flushes the entries of dir to stable storage, so a rename inside dir
// survives a power loss.
func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
