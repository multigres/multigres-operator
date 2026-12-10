package main

import (
	"strings"

	"github.com/multigres/multigres-operator/pkg/resolver"
)

// parseTrustedCIDRs splits the operator flag and applies the same validation
// as spec.postgresProxy.trustedCIDRs.
func parseTrustedCIDRs(value string) ([]string, error) {
	var cidrs []string
	for entry := range strings.SplitSeq(value, ",") {
		if entry = strings.TrimSpace(entry); entry != "" {
			cidrs = append(cidrs, entry)
		}
	}
	if err := resolver.ValidateTrustedProxyCIDRs(cidrs); err != nil {
		return nil, err
	}
	return cidrs, nil
}
