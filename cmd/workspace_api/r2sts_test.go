package main

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/r2sts"
)

func TestMountR2STS(t *testing.T) {
	usable := core.S3Config{
		Endpoint: "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
		Bucket:   "b", AccessKeyID: "i", SecretAccessKey: "s",
	}
	for name, tt := range map[string]struct {
		enabled    string
		s3         core.S3Config
		wantErr    bool
		wantStatus int
	}{
		"off by default":      {s3: usable, wantStatus: http.StatusNotFound},
		"only true turns on":  {enabled: "1", s3: usable, wantStatus: http.StatusNotFound},
		"off needs no config": {wantStatus: http.StatusNotFound},
		"on":                  {enabled: "true", s3: usable, wantStatus: http.StatusForbidden},
		"on without a bucket": {enabled: "true", wantErr: true, wantStatus: http.StatusNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			mux := http.NewServeMux()
			getenv := func(key string) string { return map[string]string{"R2_STS_ENABLED": tt.enabled}[key] }
			if err := mountR2STS(mux, getenv, tt.s3, slog.New(slog.DiscardHandler)); (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, want one: %v", err, tt.wantErr)
			}
			r := httptest.NewRequest(http.MethodPost, r2sts.Path, http.NoBody)
			r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			if w.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d", w.Code, tt.wantStatus)
			}
		})
	}
}
