// Copyright 2026 New Relic Corporation. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package localmetrics

import (
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/newrelic/infrastructure-agent/pkg/config"
)

func TestServerAccess(t *testing.T) {
	c := New()
	lanErr := c.Serve(t.Context(), localTestConfig("0.0.0.0:18083", false))
	if lanErr == nil {
		t.Fatal("missing LAN token accepted")
	}
	statusErr := c.Serve(t.Context(), localTestConfig("", true))
	if statusErr == nil {
		t.Fatal("status port occupied")
	}
	file := t.TempDir() + "/token"
	token := strings.Repeat("a", 32)
	if err := os.WriteFile(file, []byte(token+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := readToken(file)
	if err != nil || got != token {
		t.Fatal("token file")
	}
	c.update([]byte(system))
	h := c.handler(token)
	for _, tc := range []struct {
		method, url, auth string
		code              int
	}{
		{"GET", path, "", 401},
		{"GET", path, "Bearer bad", 401},
		{"POST", path, "", 405},
		{"GET", "/v1/status", "", 404},
		{"GET", path, "Bearer " + token, 200},
	} {
		req := httptest.NewRequest(tc.method, tc.url, nil)
		req.Header.Set("Authorization", tc.auth)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.code || strings.Contains(w.Body.String(), "secret") {
			t.Fatal(w.Code, w.Body.String())
		}
	}
}

func localTestConfig(address string, statusEnabled bool) *config.Config {
	cfg := config.NewConfig()
	cfg.LocalMetricsAddress = address
	cfg.StatusServerEnabled = statusEnabled
	cfg.StatusServerPort = 18083
	return cfg
}

func TestLocalMetricsConfigPrivate(t *testing.T) {
	t.Parallel()

	cfg := config.NewConfig()

	if cfg.LocalMetricsEnabled {
		t.Fatal("local metrics enabled by default")
	}
	cfg.LocalMetricsEnabled = true

	fields, err := cfg.PublicFields()
	if err != nil {
		t.Fatal(err)
	}

	for key := range fields {
		if strings.HasPrefix(key, "local_metrics_") {
			t.Fatal("local configuration included in inventory", key)
		}
	}
}
