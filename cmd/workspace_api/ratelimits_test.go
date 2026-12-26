package main

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

func TestLoadTokenRateLimits(t *testing.T) {
	quiet := slog.New(slog.DiscardHandler)
	t.Run("defaults", func(t *testing.T) {
		l := loadTokenRateLimits(envFunc(nil), quiet)
		if l == nil {
			t.Fatal("limits are off by default")
		}
		got, want := l.Limits(), workspace.DefaultTokenRateLimits()
		for _, c := range workspace.RateClasses {
			if got.Budgets[c] != want.Budgets[c] {
				t.Errorf("%s = %+v, want %+v", c, got.Budgets[c], want.Budgets[c])
			}
		}
	})
	t.Run("off", func(t *testing.T) {
		if l := loadTokenRateLimits(envFunc(map[string]string{"ACCESS_TOKEN_RATE_LIMITS": " OFF "}), quiet); l != nil {
			t.Error("ACCESS_TOKEN_RATE_LIMITS=off left limits on")
		}
	})
	t.Run("overrides and bad values", func(t *testing.T) {
		var logs bytes.Buffer
		l := loadTokenRateLimits(envFunc(map[string]string{
			"ACCESS_TOKEN_RATE_QUERY_PER_MINUTE": "12",
			"ACCESS_TOKEN_RATE_QUERY_BURST":      "3",
			"ACCESS_TOKEN_RATE_TRIGGER_BURST":    "lots",
			"ACCESS_TOKEN_RATE_WRITE_PER_MINUTE": "0",
			"ACCESS_TOKEN_RATE_READ_PER_MINUTE":  "-5",
			"ACCESS_TOKEN_RATE_OWNER_FACTOR":     "3",
			"ACCESS_TOKEN_RATE_WRITE_BURST":      "NaN",
		}), slog.New(slog.NewTextHandler(&logs, nil)))
		got, def := l.Limits(), workspace.DefaultTokenRateLimits()
		if b := got.Budgets[workspace.RateQuery]; b.PerMinute != 12 || b.Burst != 3 {
			t.Errorf("query = %+v", b)
		}
		if got.Budgets[workspace.RateTrigger] != def.Budgets[workspace.RateTrigger] {
			t.Errorf("trigger = %+v, want the default for an unparsable burst", got.Budgets[workspace.RateTrigger])
		}
		if got.Budgets[workspace.RateWrite].Burst != def.Budgets[workspace.RateWrite].Burst {
			t.Error("a NaN burst was taken")
		}
		if got.Budgets[workspace.RateWrite].PerMinute != 0 {
			t.Error("WRITE_PER_MINUTE=0 did not leave writes unlimited")
		}
		if got.Budgets[workspace.RateRead] != def.Budgets[workspace.RateRead] {
			t.Error("a negative rate was taken")
		}
		if got.OwnerFactor != 3 {
			t.Errorf("owner factor %v", got.OwnerFactor)
		}
		if n := strings.Count(logs.String(), "invalid rate limit env"); n != 3 {
			t.Errorf("%d warnings, want 3:\n%s", n, logs.String())
		}
	})
}
