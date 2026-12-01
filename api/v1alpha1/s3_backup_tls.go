package v1alpha1

// S3CAFilePath is where the pgBackRest sidecar mounts the S3 CA bundle.
// The effective database backup location stores this path as ca_file in topology.
const S3CAFilePath = "/etc/pgbackrest/s3-ca/ca.crt"

// DefaultS3CAKey is the key read from the Secret or ConfigMap of an
// S3CAReference that names none.
const DefaultS3CAKey = "ca.crt"

// KeyOrDefault is the key the reference reads.
func (r *S3CAKeyReference) KeyOrDefault() string {
	if r.Key == "" {
		return DefaultS3CAKey
	}
	return r.Key
}

// SkipsTLSVerification reports whether the configuration requests skipping
// S3 certificate verification: verifyTLS is explicitly false.
func (c *S3BackupConfig) SkipsTLSVerification() bool {
	return c != nil && c.VerifyTLS != nil && !*c.VerifyTLS
}

// inheritTLSTrust applies to c, which holds what a level inherits, how the
// level's own block child says the endpoint's certificate is verified. A CA
// and verifyTLS: false exclude each other, so each replaces the other: a CA
// below turns an inherited verifyTLS: false back on, and verifyTLS: false
// below drops an inherited CA. verifyTLS: true says "verify" and no more: it
// replaces an inherited false and keeps an inherited CA, which is what the
// endpoint is verified with. A block that sets neither inherits both.
func (c *S3BackupConfig) inheritTLSTrust(child *S3BackupConfig) {
	switch {
	case child.CA != nil:
		c.CA = child.CA.DeepCopy()
		c.VerifyTLS = nil
		if child.VerifyTLS != nil {
			c.VerifyTLS = new(*child.VerifyTLS)
		}
	case child.SkipsTLSVerification():
		c.CA, c.VerifyTLS = nil, new(false)
	case child.VerifyTLS != nil:
		c.VerifyTLS = new(true)
	}
}
