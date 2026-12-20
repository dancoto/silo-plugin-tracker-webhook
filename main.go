package main

import (
	_ "embed"

	"github.com/Silo-Server/silo-plugin-sdk/pkg/pluginsdk/runtime"
	"github.com/dancoto/silo-plugin-tracker-webhook/forwarder"
)

// version is set at build time with -ldflags "-X main.version=...".
var version string

//go:embed manifest.json
var manifestJSON []byte

func main() {
	server := forwarder.NewServer(forwarder.Options{
		Version: version,
	})
	runtime.ServeManifestWithOptions(
		manifestJSON,
		version,
		runtime.CapabilityServers{
			EventConsumer: server,
		},
		runtime.WithConfigure(server.Configure),
		runtime.WithConfigurationChecks(server),
	)
}
