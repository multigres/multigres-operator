//go:build e2e

package framework

import (
	"os/exec"
	"testing"
)

// PrepareStaticRWXHostPath creates a namespaced directory in the Kind node.
func (c *Cluster) PrepareStaticRWXHostPath(
	t *testing.T,
	namespace, operation, value string,
) string {
	t.Helper()
	path := "/var/local/multigres-e2e-rwx/" + namespace
	node := c.Name + "-control-plane"
	for _, args := range [][]string{{"mkdir", "-p", path}, {operation, value, path}} {
		// #nosec G204 G702 -- Only test fixtures supply the arguments for the local Kind node.
		output, err := exec.CommandContext(t.Context(), "docker", append([]string{"exec", node}, args...)...).
			CombinedOutput()
		if err != nil {
			t.Fatalf("%s static RWX hostPath: %v\n%s", args[0], err, output)
		}
	}
	return path
}
