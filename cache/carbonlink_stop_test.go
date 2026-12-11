package cache

import (
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestStopCarbonLink(t *testing.T) {
	assert := assert.New(t)

	addr := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)}
	cache := New()

	for i := 0; i < 10; i++ {
		listener := NewCarbonlinkListener(cache)
		assert.NoError(listener.Listen(addr))
		addr = listener.Addr().(*net.TCPAddr) // listen same port in next iteration
		listener.Stop()
	}
}
