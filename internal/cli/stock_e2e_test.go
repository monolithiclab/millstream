//go:build e2e

package cli

import (
	"strings"
	"testing"

	"github.com/monolithiclab/millstream/internal/stock"
)

// Test_stockConformance: every stock action passes the protocol conformance suite, run as this test binary's action
// subcommand (TestMain), as the engine runs it as the millstream binary's.
func Test_stockConformance(t *testing.T) {
	t.Parallel()
	for _, name := range stock.Names() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			out, errOut := mustRun(t, 0, "test", "action", "millstream/"+name, "--conformance")
			if !strings.Contains(out, "PASS ready (R19):") || !strings.Contains(errOut, "millstream/"+name+": conformant") {
				t.Errorf("stdout:\n%s\nstderr: %s", out, errOut)
			}
		})
	}
}
