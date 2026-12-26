package main

import (
	"log/slog"
	"strconv"
	"strings"

	"github.com/fairtier/workspace-api/workspace"
)

// loadTokenRateLimits reads the access tokens' rate limits (docs/mcp.md §
// "Rate limits"): what one credential may spend per class, and how much more
// all of one person's together may.
//
//	ACCESS_TOKEN_RATE_LIMITS=off      no limits at all (any other value,
//	                                  or unset: limited)
//	ACCESS_TOKEN_RATE_<CLASS>_PER_MINUTE
//	                                  average calls a minute per
//	                                  credential; 0 leaves the class
//	                                  unlimited
//	ACCESS_TOKEN_RATE_<CLASS>_BURST   calls at once after a quiet spell
//	ACCESS_TOKEN_RATE_OWNER_FACTOR    a person's cap over all their
//	                                  credentials, as a multiple of one's
//
// <CLASS> is READ, QUERY, TRIGGER or WRITE. A value that does not parse, is
// negative, not finite or above a million is warned about and the default
// kept. Nil when off.
func loadTokenRateLimits(getenv func(string) string, logger *slog.Logger) *workspace.TokenRateLimiter {
	if strings.EqualFold(strings.TrimSpace(getenv("ACCESS_TOKEN_RATE_LIMITS")), "off") {
		logger.Warn("access token rate limits are off (ACCESS_TOKEN_RATE_LIMITS=off)")
		return nil
	}
	limits := workspace.DefaultTokenRateLimits()
	number := func(name string, fallback float64) float64 {
		v := strings.TrimSpace(getenv(name))
		if v == "" {
			return fallback
		}
		n, err := strconv.ParseFloat(v, 64)
		if err != nil || !(n >= 0) || n > 1e6 { // NaN, Inf and nonsense too
			logger.Warn("invalid rate limit env, using the default", "name", name, "value", v, "default", fallback)
			return fallback
		}
		return n
	}
	attrs := make([]any, 0, len(workspace.RateClasses)+1)
	for _, class := range workspace.RateClasses {
		prefix := "ACCESS_TOKEN_RATE_" + strings.ToUpper(string(class))
		b := limits.Budgets[class]
		b.PerMinute = number(prefix+"_PER_MINUTE", b.PerMinute)
		b.Burst = int(number(prefix+"_BURST", float64(b.Burst)))
		limits.Budgets[class] = b
		attrs = append(attrs, string(class), strconv.FormatFloat(b.PerMinute, 'g', -1, 64)+"/min burst "+strconv.Itoa(b.Burst))
	}
	limits.OwnerFactor = number("ACCESS_TOKEN_RATE_OWNER_FACTOR", limits.OwnerFactor)
	l := workspace.NewTokenRateLimiter(limits, logger)
	attrs = append(attrs, "owner_factor", l.Limits().OwnerFactor)
	logger.Info("access token rate limits", attrs...)
	return l
}
