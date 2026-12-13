package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const (
	partManifestLimit = 64 << 20
	partBufferSize    = 64 << 10
	partDefaultRate   = 128 << 20
)

func partSyncMain(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(args) == 0 {
		return errors.New("usage: storectl sync --parts serve|copy [flags]")
	}
	switch args[0] {
	case "serve":
		return partServeMain(ctx, args[1:])
	case "copy":
		return partCopyMain(ctx, args[1:])
	case "-h", "-help", "--help":
		fmt.Fprintln(os.Stderr, "usage: storectl sync --parts serve|copy [flags]")
		return flag.ErrHelp
	default:
		return fmt.Errorf("unknown part sync action %q (want serve or copy)", args[0])
	}
}

func partServeMain(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("sync --parts serve", flag.ContinueOnError)
	graphite := f.String("native-root", "", "offline sealed Graphite owner root")
	prom := f.String("prom-block", "", "offline committed Prometheus block directory")
	tenant := f.String("tenant", "", "tenant of the Prometheus block")
	listen := f.String("listen", "127.0.0.1:0", "IP address and port for the snapshot server")
	tokenPath := f.String("token-file", "", "bearer token file (required with TLS)")
	cert := f.String("tls-cert", "", "server certificate (required off loopback)")
	key := f.String("tls-key", "", "server private key (required off loopback)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || (*graphite == "") == (*prom == "") || (*prom == "") != (*tenant == "") {
		return errors.New("serve requires either --native-root or --prom-block with --tenant")
	}
	host, _, err := net.SplitHostPort(*listen)
	if err != nil {
		return err
	}
	ip := net.ParseIP(host)
	if ip == nil || (*cert == "") != (*key == "") || (*cert == "" && !ip.IsLoopback()) {
		return errors.New("listen requires an explicit IP and TLS certificate/key off loopback")
	}
	token, err := partToken(*tokenPath)
	if err != nil {
		return err
	}
	if *cert != "" && token == "" {
		return errors.New("TLS snapshot server requires --token-file")
	}
	path := *graphite
	if *prom != "" {
		path = *prom
	}
	source, err := openPartSource(ctx, path, *tenant)
	if err != nil {
		return err
	}
	defer source.root.Close()
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer ln.Close()
	srv := &http.Server{
		Handler: source.handler(token), ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout: time.Minute, BaseContext: func(net.Listener) context.Context { return ctx },
	}
	stopServer := context.AfterFunc(ctx, func() { _ = srv.Close() })
	defer stopServer()
	fmt.Fprintf(os.Stderr, "part snapshot listening on %s digest=%s files=%d\n", ln.Addr(), source.digest, len(source.manifest.Files))
	if *cert == "" {
		err = srv.Serve(ln)
	} else {
		err = srv.ServeTLS(ln, *cert, *key)
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func partCopyMain(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("sync --parts copy", flag.ContinueOnError)
	var p placementFlags
	p.bind(f)
	from := f.String("from", "", "snapshot server URL (HTTPS or loopback HTTP)")
	target := f.String("target", "", "new offline repository path (reuse the same path to resume)")
	dest := f.String("destination", "", "explicit destination store incarnation in the placement map")
	tokenPath := f.String("token-file", "", "snapshot bearer token file")
	streams := f.Int("streams", 4, "parallel files (1..64)")
	rate := f.Int("bytes-per-second", partDefaultRate, "aggregate receive cap in bytes/s (positive)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *from == "" || *target == "" || *dest == "" {
		return errors.New("copy requires --from, --target, --destination and placement flags")
	}
	doc, err := p.open()
	if err != nil {
		return err
	}
	base, err := partSourceURL(*from)
	if err != nil {
		return err
	}
	token, err := partToken(*tokenPath)
	if err != nil {
		return err
	}
	if base.Scheme == "https" && token == "" {
		return errors.New("HTTPS part copy requires --token-file")
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	tr.DisableCompression = true
	tr.ResponseHeaderTimeout = 2 * time.Minute
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	out, err := receivePartSnapshot(ctx, client, base.String(), token, *target, *streams, *rate, func(s partSnapshot) (partPlacement, error) {
		return mapPartKeys(doc, p.replica, p.namespace, *dest, s)
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(out)
}

func partSourceURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Path != "" && u.Path != "/") || u.RawPath != "" {
		return nil, errors.New("invalid part source URL")
	}
	ip := net.ParseIP(u.Hostname())
	if u.Scheme != "https" && (u.Scheme != "http" || ip == nil || !ip.IsLoopback()) {
		return nil, errors.New("part source requires HTTPS or loopback HTTP")
	}
	u.Path = ""
	return u, nil
}

func partToken(path string) (string, error) {
	if path == "" {
		return "", nil
	}
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(b))
	if len(token) < 32 || len(b) > 4096 || strings.ContainsAny(token, " \t\r\n") {
		return "", errors.New("invalid part token: use at least 32 characters without whitespace")
	}
	return token, nil
}

func partAuthorized(r *http.Request, token string) bool {
	return token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) == 1
}

func syncPartDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

// Install each receipt through the same write/sync/rename sequence as data.
func writePartReceipt(path string, data []byte) error {
	stage := path + ".partial"
	if err := os.Remove(stage); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.OpenFile(stage, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	return syncPartDir(filepath.Dir(path))
}
