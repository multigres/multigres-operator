package main

import (
	"fmt"
	"net/netip"
	"strings"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
)

// parseTrustedCIDRs splits a comma-separated CIDR list and applies the rules
// the API enforces on spec.postgresProxy.trustedCIDRs: each entry parses as a
// CIDR, no two entries name the same network, and there are at most
// MaxTrustedCIDRs. The operator copies this list onto Cells, TableGroups and
// Shards, so an entry the API would reject must fail operator startup instead
// of failing reconciliation of every cluster that inherits it.
func parseTrustedCIDRs(value string) ([]string, error) {
	var cidrs []string
	firstIndex := make(map[netip.Prefix]int)
	for entry := range strings.SplitSeq(value, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		prefix, err := netip.ParsePrefix(entry)
		if err != nil {
			return nil, fmt.Errorf("%q is not an IPv4 or IPv6 CIDR: %w", entry, err)
		}
		network := prefix.Masked()
		if first, found := firstIndex[network]; found {
			return nil, fmt.Errorf(
				"%q is the same network as %q (%s)",
				entry,
				cidrs[first],
				network,
			)
		}
		firstIndex[network] = len(cidrs)
		cidrs = append(cidrs, entry)
	}
	if len(cidrs) > multigresv1alpha1.MaxTrustedCIDRs {
		return nil, fmt.Errorf(
			"%d CIDRs given, at most %d are allowed", len(cidrs), multigresv1alpha1.MaxTrustedCIDRs,
		)
	}
	return cidrs, nil
}
