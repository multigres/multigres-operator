package shard

import (
	"embed"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

// Refresh these lists with scripts/refresh-multigres-flags.sh against the
// candidate Multigres checkout before testing an updated runtime contract.
//
//go:embed testdata/multigres-flags/*.txt
var multigresFlagFiles embed.FS

func requireAcceptedMultigresFlags(t *testing.T, c corev1.Container) {
	t.Helper()
	binary := c.Name
	switch c.Name {
	case "postgres":
		binary = "pgctld"
	case PgBackRestSidecarContainerName:
		binary = "pgbackrestd"
	case "postgres-exporter":
		return
	}
	data, err := multigresFlagFiles.ReadFile("testdata/multigres-flags/" + binary + ".txt")
	require.NoError(t, err)
	accepted := strings.Fields(string(data))
	for _, arg := range c.Args {
		if strings.HasPrefix(arg, "--") {
			flag, _, _ := strings.Cut(arg, "=")
			require.Contains(t, accepted, flag, "%s does not list %s", binary, flag)
		}
	}
}
