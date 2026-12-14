// Copyright 2026 New Relic Corporation. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package localmetrics

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"time"

	"github.com/newrelic/infrastructure-agent/pkg/config"
	"golang.org/x/net/netutil"
)

const path = "/v1/metrics/latest"

func readToken(file string) (string, error) {
	if file == "" {
		return "", nil
	}
	f, err := os.Open(file)
	if err != nil {
		return "", err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, 1025))
	token := strings.TrimSpace(string(b))
	if err != nil || len(b) > 1024 || len(token) < 32 || strings.ContainsAny(token, " \r\n\t") {
		return "", errors.New("invalid local metrics token file")
	}
	return token, nil
}

func (c *Cache) Serve(ctx context.Context, cfg *config.Config) (err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("local metrics server stopped unexpectedly")
		}
	}()
	address := cfg.LocalMetricsAddress
	if address == "" {
		address = "127.0.0.1:18083"
	}
	addr, err := netip.ParseAddrPort(address)
	if err != nil || addr.Port() == 0 {
		return errors.New("local metrics requires IP:port")
	}
	// These servers may start later. Never take their configured port.
	port := int(addr.Port())
	if (cfg.StatusServerEnabled && port == cfg.StatusServerPort) ||
		(cfg.HTTPServerEnabled && port == cfg.HTTPServerPort) ||
		(cfg.TCPServerEnabled && port == cfg.TCPServerPort) {
		return errors.New("local metrics port reserved by another agent server")
	}
	token, err := readToken(cfg.LocalMetricsTokenFile)
	if err != nil {
		return err
	}
	if token == "" && !addr.Addr().IsLoopback() {
		return errors.New("local metrics requires a token outside loopback")
	}
	ln, err := net.Listen("tcp", addr.String())
	if err != nil {
		return err
	}
	return c.serve(ctx, ln, token)
}

func (c *Cache) serve(ctx context.Context, ln net.Listener, token string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	srv := &http.Server{
		Handler:        c.handler(token),
		ReadTimeout:    3 * time.Second,
		WriteTimeout:   5 * time.Second,
		IdleTimeout:    5 * time.Second,
		MaxHeaderBytes: 8192,
	}
	go c.Run(ctx)
	stop := context.AfterFunc(ctx, func() { _ = srv.Close() })
	defer stop()
	err := srv.Serve(netutil.LimitListener(ln, 16))
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (c *Cache) handler(token string) http.Handler {
	// Limit snapshot generation even with persistent clients.
	var next time.Time
	slot := make(chan struct{}, 1)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.URL.Path != path {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if token != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		select {
		case slot <- struct{}{}:
		default:
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		now := time.Now()
		if now.Before(next) {
			<-slot
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		next = now.Add(50 * time.Millisecond)
		<-slot
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(c.snapshot(now))
	})
}
