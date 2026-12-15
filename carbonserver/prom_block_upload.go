package carbonserver

import (
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/go-graphite/go-carbon/internal/blockupload"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

// ListenPromBlockUpload binds only the block-upload routes to the explicitly
// configured endpoint. The caller closes the listener before the uploader.
func ListenPromBlockUpload(addr string, uploader *blockupload.Server) (*http.Server, error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle(blockupload.Path, uploader)
	server := &http.Server{Addr: listener.Addr().String(), Handler: mux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			zapwriter.Logger("carbonserver").Error("serve Prometheus block uploads", zap.Error(err))
		}
	}()
	return server, nil
}
