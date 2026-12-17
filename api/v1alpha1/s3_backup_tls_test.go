package v1alpha1

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestS3TrustMergeAndRoundTrip(t *testing.T) {
	t.Parallel()
	ca := &S3CAReference{ConfigMap: &S3CAKeyReference{Name: "private-ca"}}
	require.Equal(t, "ca.crt", ca.ConfigMap.KeyOrDefault())
	for _, tc := range []struct {
		name          string
		parent, child S3BackupConfig
		wantCA        *S3CAReference
		wantVerify    *bool
	}{
		{"inherit private CA", S3BackupConfig{CA: ca}, S3BackupConfig{}, ca, nil},
		{"inherit skip", S3BackupConfig{VerifyTLS: new(false)}, S3BackupConfig{}, nil, new(false)},
		{"skip replaces CA", S3BackupConfig{CA: ca}, S3BackupConfig{VerifyTLS: new(false)}, nil, new(false)},
		{"CA replaces skip", S3BackupConfig{VerifyTLS: new(false)}, S3BackupConfig{CA: ca}, ca, nil},
		{"verify replaces skip", S3BackupConfig{VerifyTLS: new(false)}, S3BackupConfig{VerifyTLS: new(true)}, nil, new(true)},
		{"verify keeps CA", S3BackupConfig{CA: ca}, S3BackupConfig{VerifyTLS: new(true)}, ca, new(true)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.parent.Bucket, tc.parent.Region = "my-bucket", "us-east-1"
			parent := &BackupConfig{Type: BackupTypeS3, S3: &tc.parent}
			child := &BackupConfig{S3: &tc.child}
			merged := MergeBackupConfig(child, parent)
			raw, err := json.Marshal(merged)
			require.NoError(t, err)
			var got BackupConfig
			require.NoError(t, json.Unmarshal(raw, &got))
			require.Equal(t, tc.wantCA, got.S3.CA)
			require.Equal(t, tc.wantVerify, got.S3.VerifyTLS)
			require.Equal(t, "my-bucket", got.S3.Bucket)
			if merged.S3.CA != nil {
				require.NotSame(t, tc.wantCA, merged.S3.CA)
				require.NotSame(t, tc.wantCA.ConfigMap, merged.S3.CA.ConfigMap)
			}
		})
	}
}
