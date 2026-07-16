package broker

import (
	"testing"

	"github.com/alecthomas/assert/v2"
)

func TestStartServersClosesEarlierListenersOnError(t *testing.T) {
	path := testSocketPath(t)
	registry := newRegistry(nil, "", testLogger())

	servers, err := startServers([]string{path, path}, registry, testLogger())
	assert.Error(t, err)
	assert.True(t, servers == nil)

	server, err := newUnixIPCServer(path, registry, testLogger())
	assert.NoError(t, err)
	assert.NoError(t, server.close())
}
