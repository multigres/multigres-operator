package main

import (
	"fmt"
	"net/netip"
	"strings"
)

// parseTrustedCIDRs splits a comma-separated CIDR list and checks each entry
// with the parser multigateway uses, so a bad default fails at operator
// startup instead of crash-looping every gateway it reaches.
func parseTrustedCIDRs(value string) ([]string, error) {
	var cidrs []string
	for entry := range strings.SplitSeq(value, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if _, err := netip.ParsePrefix(entry); err != nil {
			return nil, fmt.Errorf("%q is not an IPv4 or IPv6 CIDR: %w", entry, err)
		}
		cidrs = append(cidrs, entry)
	}
	return cidrs, nil
}
