package toposerver

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func prefixGrant(name string, clusters []client.ObjectKey, prefixes ...string) etcdIdentityGrant {
	grant := etcdIdentityGrant{Name: name, Clusters: clusters}
	for _, prefix := range prefixes {
		grant.Permissions = append(grant.Permissions, etcdPrefixPermission(prefix))
	}
	return grant
}

func TestReconcileEtcdAuthIsolatesIdentityFailuresOnceActive(t *testing.T) {
	grants := []etcdIdentityGrant{
		prefixGrant("bad", nil, "/bad/"),
		prefixGrant("good", nil, "/good/"),
	}
	for _, active := range []bool{true, false} {
		t.Run(map[bool]string{true: "active", false: "bootstrap"}[active], func(t *testing.T) {
			c := newFakeEtcdAuth()
			c.enabled = active
			c.failRoles = map[string]bool{"bad": true}
			result, err := reconcileEtcdAuth(t.Context(), c, grants, nil, authPassOptions{
				continueOnError: active,
			})
			if !active {
				require.Error(t, err)
				require.False(t, c.enabled)
				require.NotContains(t, c.users, "good")
				return
			}
			require.NoError(t, err)
			require.Contains(t, result.failed, "bad")
			require.Len(t, c.roles["good"], 1)
			require.Equal(t, []string{"good"}, c.users["good"])
		})
	}
}

func TestReconcileEtcdAuthBoundsEachIdentity(t *testing.T) {
	c := newFakeEtcdAuth()
	c.enabled = true
	c.blockRoles = map[string]bool{"slow": true}
	start := time.Now()
	result, err := reconcileEtcdAuth(t.Context(), c, []etcdIdentityGrant{
		prefixGrant("slow", nil, "/slow/"),
		prefixGrant("fast", nil, "/fast/"),
	}, nil, authPassOptions{continueOnError: true, identityTimeout: 50 * time.Millisecond})
	require.NoError(t, err)
	require.Less(t, time.Since(start), 5*time.Second)
	require.ErrorIs(t, result.failed["slow"], context.DeadlineExceeded)
	require.Len(t, c.roles["fast"], 1, "a slow identity must not starve the ones after it")
}
