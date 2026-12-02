/*
Copyright 2025.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	"slices"
	"testing"
)

func TestPostgresProxyConfigArgs(t *testing.T) {
	on, off := true, false
	tests := map[string]struct {
		cfg  *PostgresProxyConfig
		want []string
	}{
		"nil":         {cfg: nil},
		"empty":       {cfg: &PostgresProxyConfig{}},
		"offload off": {cfg: &PostgresProxyConfig{TLSOffload: &off}},
		"offload on": {
			cfg:  &PostgresProxyConfig{TLSOffload: &on},
			want: []string{"--pg-tls-offload"},
		},
		"one CIDR": {
			cfg:  &PostgresProxyConfig{TrustedCIDRs: []string{"10.0.0.0/8"}},
			want: []string{"--pg-trusted-proxy-cidrs=10.0.0.0/8"},
		},
		"CIDRs without offload": {
			cfg: &PostgresProxyConfig{
				TLSOffload:   &off,
				TrustedCIDRs: []string{"10.0.0.0/8", "fd00::/8"},
			},
			want: []string{"--pg-trusted-proxy-cidrs=10.0.0.0/8,fd00::/8"},
		},
		"offload and CIDRs": {
			cfg: &PostgresProxyConfig{
				TLSOffload:   &on,
				TrustedCIDRs: []string{"10.0.0.10/32", "fd00::10/128"},
			},
			want: []string{
				"--pg-tls-offload",
				"--pg-trusted-proxy-cidrs=10.0.0.10/32,fd00::10/128",
			},
		},
		"CIDRs out of order are sorted": {
			cfg: &PostgresProxyConfig{
				TrustedCIDRs: []string{"fd00::10/128", "192.168.0.0/16", "10.0.0.10/32"},
			},
			want: []string{"--pg-trusted-proxy-cidrs=10.0.0.10/32,192.168.0.0/16,fd00::10/128"},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			if got := tc.cfg.Args(); !slices.Equal(got, tc.want) {
				t.Errorf("Args() = %q, want %q", got, tc.want)
			}
			if got, want := tc.cfg.TLSOffloadEnabled(), slices.Contains(
				tc.want,
				"--pg-tls-offload",
			); got != want {
				t.Errorf("TLSOffloadEnabled() = %v, want %v", got, want)
			}
		})
	}
}

// trustedCIDRs is a set, so a reordered list must render the same flag.
// Otherwise a reorder-only apply rolls the gateway Deployment and replaces
// the Lite pod.
func TestPostgresProxyConfigArgsIgnoresCIDROrder(t *testing.T) {
	stored := []string{"fd00::/8", "10.0.0.0/8"}
	a := &PostgresProxyConfig{TrustedCIDRs: stored}
	b := &PostgresProxyConfig{TrustedCIDRs: []string{"10.0.0.0/8", "fd00::/8"}}
	if got, want := a.Args(), b.Args(); !slices.Equal(got, want) {
		t.Errorf("reordered CIDRs render %q, want %q", got, want)
	}
	if !slices.Equal(stored, []string{"fd00::/8", "10.0.0.0/8"}) {
		t.Errorf("Args() reordered the spec's CIDRs in place: %q", stored)
	}
}
