package cli

import (
	"strings"
	"testing"
)

// Test_actionUnknown: millstream action with an unknown name is a usage error that lists the stock actions.
func Test_actionUnknown(t *testing.T) {
	t.Parallel()
	if _, errOut := mustRun(t, exitUsage, "action", "nope"); !strings.Contains(errOut,
		"http-fetch, sink-file, sink-webhook") {
		t.Errorf("stderr %q", errOut)
	}
}
