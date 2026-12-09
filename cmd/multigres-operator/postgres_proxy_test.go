package main

import (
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
