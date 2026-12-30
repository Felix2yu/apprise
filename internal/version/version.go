package version

import "fmt"

const (
	Title     = "Apprise"
	License   = "BSD 2-Clause"
	Copyright = "Copyright (C) 2026 Chris Caron <lead2gold@gmail.com>"
)

// Version follows the upstream unraid/apprise-go release with a fork revision
// suffix (X.Y.Z-N); N resets to 1 when upstream publishes a new X.Y.Z.
// Override at build time with: -ldflags "-X github.com/unraid/apprise-go/internal/version.Version=1.2.3"
var Version = "0.4.3-1"

// UpstreamVersion tracks the caronc/apprise release version we are compatible with.
// Override at build time with: -ldflags "-X github.com/unraid/apprise-go/internal/version.UpstreamVersion=1.2.3"
var UpstreamVersion = "2.4.0"

func Message() string {
	return fmt.Sprintf("%s v%s\n%s\nThis code is licensed under the %s License.", Title, Version, Copyright, License)
}
