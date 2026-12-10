package main

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseTrustedCIDRs(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		value   string
		want    []string
		wantErr bool
	}{
		"empty":         {value: ""},
		"blank entries": {value: " , "},
		"single IPv6":   {value: "2600:1f18::/64", want: []string{"2600:1f18::/64"}},
		"mixed and spaced": {
			value: "10.0.0.0/8, fd00::/8",
			want:  []string{"10.0.0.0/8", "fd00::/8"},
		},
		"bare address":   {value: "10.0.0.1", wantErr: true},
		"not an address": {value: "10.0.0.0/8,edge", wantErr: true},
		"leading zero":   {value: "10.0.0.0/08", wantErr: true},
		"duplicate":      {value: "fd00::/8,fd00::/8", wantErr: true},
		"same network":   {value: "10.0.0.0/8,10.1.2.3/8", wantErr: true},
		"mapped IPv4":    {value: "::ffff:192.0.2.0/120", want: []string{"::ffff:192.0.2.0/120"}},
		"mapped duplicate": {
			value: "192.0.2.0/24, ::ffff:192.0.2.1/120", wantErr: true,
		},
		"at the limit":   {value: cidrList(32), want: strings.Split(cidrList(32), ",")},
		"over the limit": {value: cidrList(33), wantErr: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := parseTrustedCIDRs(tc.value)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// cidrList returns n distinct /24 networks, comma-separated.
func cidrList(n int) string {
	cidrs := make([]string, n)
	for i := range cidrs {
		cidrs[i] = fmt.Sprintf("10.0.%d.0/24", i)
	}
	return strings.Join(cidrs, ",")
}
