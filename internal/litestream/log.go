// From litestream v0.5.18, changed by s3lite: see internal/litestream/UPSTREAM.

package litestream

const (
	LogKeySystem    = "system"
	LogKeySubsystem = "subsystem"
	LogKeyDB        = "db"
)

const (
	LogSystemStore  = "store"
	LogSystemServer = "server"
)

const (
	LogSubsystemCompactor = "compactor"
	LogSubsystemWALReader = "wal-reader"
)
