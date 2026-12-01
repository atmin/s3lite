//go:build windows

package s3lite

// syncDir reports that Windows cannot sync a directory. So a refresh on Windows
// writes no replica position, and the position sidecar stays empty.
func syncDir(string) error {
	return errDirSyncUnsupported
}
