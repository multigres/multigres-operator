package topo

import (
	"github.com/multigres/multigres/go/common/backup/s3endpoint"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
)

// BackupEndpointProblem is a report-only diagnostic for the active S3 location.
// Keep the AWS default and do not expose the endpoint or parser errors.
func BackupEndpointProblem(cfg *api.BackupConfig) string {
	if cfg == nil || cfg.Type != api.BackupTypeS3 || cfg.S3 == nil || cfg.S3.Endpoint == "" {
		return ""
	}
	if _, err := s3endpoint.Host(cfg.S3.Endpoint); err != nil {
		return "s3 endpoint must be host[:port] or an HTTPS URL without credentials, a non-root path, a query or a fragment; if set, the port must be 1-65535"
	}
	return ""
}
