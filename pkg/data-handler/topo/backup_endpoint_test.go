package topo

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
)

func TestBackupEndpointProblem(t *testing.T) {
	t.Parallel()
	cfg := &api.BackupConfig{Type: api.BackupTypeS3, S3: &api.S3BackupConfig{}}
	for _, endpoint := range []string{"", "s3.storage.local", "s3.storage.local:9000", "[::1]:9000", "https://s3.storage.local:9000/", "HTTPS://s3.storage.local"} {
		cfg.S3.Endpoint = endpoint
		require.Empty(t, BackupEndpointProblem(cfg), "%q", endpoint)
	}
	for _, endpoint := range []string{"http://USER:SECRET@s3.storage.local", "ftp://s3.storage.local", "https:///path", "https://%SECRET", "https://s3.storage.local:99999", "https://s3.storage.local/SECRET", "s3.storage.local/SECRET", "s3.storage.local:abc"} {
		cfg.S3.Endpoint = endpoint
		problem := BackupEndpointProblem(cfg)
		assert.NotEmpty(t, problem, "%q", endpoint)
		assert.NotContains(t, problem, "SECRET")
		assert.NotContains(t, problem, endpoint)
	}
}
