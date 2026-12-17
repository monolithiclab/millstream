package conformance

import (
	"encoding/json"
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/monolithiclab/millstream/internal/runtime/exec"
	"github.com/monolithiclab/millstream/internal/runtime/exec/exectest"
)

// The suite against the in-process fake action (exec.FuncLauncher, an exec.Starter): a conformant mode passes every
// check, and each violation fails the check that owns it, skipping those that need it. The real-process twin, through
// millstream test action --conformance, is in the cli package's e2e tests, with the other violations.
func TestRunInProcess(t *testing.T) {
	t.Parallel()
	tests := []struct {
		mode string
		want map[string]string // check to status and a part of its reason
	}{
		{"keyed", map[string]string{
			CheckReady: Pass, CheckUnknownKeys: Pass, CheckAuditItem: Pass, CheckFraming: Pass, CheckItemAnswer: Pass,
			CheckKeyedOutputs: Pass + " 3 outputs with distinct keys", CheckIdleSilence: Pass,
			CheckMalformedConfig: Pass, CheckShutdown: Pass,
		}},
		{"rules", map[string]string{ // abstaining on its input, as an action a fallback backs may
			CheckItemAnswer: Pass + " abstain: no rule", CheckAuditItem: Pass + " abstain", CheckFraming: Pass,
			CheckKeyedOutputs: Skip,
		}},
		{"garbage", map[string]string{
			CheckFraming: Fail + " malformed line", CheckItemAnswer: Fail + " protocol violation",
			CheckIdleSilence: Skip + " needs item-answer", CheckShutdown: Pass,
			CheckAuditItem: Skip + " needs unknown-keys",
		}},
		{"lateMetric", map[string]string{ // ignored by the engine until the next item is answered
			CheckIdleSilence: Pass, CheckUnknownKeys: Pass, CheckAuditItem: Pass + " 1 metric(s) ignored",
		}},
		{"unstartable", map[string]string{ // every process fails to start
			CheckReady: Fail, CheckAuditItem: Skip + " needs unknown-keys", CheckUnknownKeys: Fail,
		}},
	}
	for _, tt := range tests {
		t.Run(tt.mode, func(t *testing.T) {
			t.Parallel()
			var launcher exec.Launcher = exec.FuncLauncher{F: exectest.Serve}
			if tt.mode == "unstartable" {
				launcher = exec.ExecLauncher{} // of an action without a command
			}
			results := Run(t.Context(), Target{
				Spec:     exec.Spec{Action: "fake", Version: "1.0.0", Config: map[string]any{"mode": tt.mode, "n": 3}},
				Launcher: launcher, Input: json.RawMessage(`{"abstain":true}`),
				ConfigSchema: json.RawMessage(`{"type":"object","properties":{"greeting":{"type":"string"}}}`),
				Timeout:      5 * time.Second, IdleWindow: time.Millisecond,
			})
			got := map[string]Result{}
			for _, r := range results {
				got[r.Name] = r
				if !slices.Equal(r.Rules, Rules[r.Name]) || len(r.Rules) == 0 {
					t.Errorf("%s carries the rules %v, want %v", r.Name, r.Rules, Rules[r.Name])
				}
			}
			for check, want := range tt.want {
				status, reason, _ := strings.Cut(want, " ")
				if r := got[check]; r.Status != status || !strings.Contains(r.Reason, reason) {
					t.Errorf("%s = %s %q, want %s with %q", check, r.Status, r.Reason, status, reason)
				}
			}
			if Failed(results) != (tt.mode == "garbage" || tt.mode == "unstartable") {
				t.Errorf("Failed = %v for %+v", Failed(results), results)
			}
		})
	}
}

// pageRule is a rule of the protocol page (its number, its text, the checks it names), checkName a check in it, and
// tableRow a row of the page's table of checks.
var (
	pageRule  = regexp.MustCompile(`(?ms)^- \*\*R(\d+)\*\* \((?:action|engine|action, engine)\) (.*?)\*(Not checked|Checks: [^*]+)\.\*$`)
	checkName = regexp.MustCompile("`([a-z-]+)`")
	tableRow  = regexp.MustCompile("(?m)^\\| `([a-z-]+)` \\| (R[0-9R, ]+) \\|")
)

// TestRulesMatchPage: the page numbers its rules from R1 without a gap, each naming the checks that test it or saying that
// none does, and those, the page's table of checks and Rules are the same map.
func TestRulesMatchPage(t *testing.T) {
	t.Parallel()
	page, err := os.ReadFile("../../docs/reference/action-protocol.md")
	if err != nil {
		t.Fatal(err)
	}
	stated := map[string][]int{}
	rules := pageRule.FindAllStringSubmatch(string(page), -1)
	numbers := make([]int, len(rules))
	for i, m := range rules {
		n, _ := strconv.Atoi(m[1]) // digits
		numbers[i] = n
		if strings.Contains(m[2], "\n- **R") {
			t.Errorf("R%s names no check and does not say so", m[1])
		}
		for _, c := range checkName.FindAllStringSubmatch(m[3], -1) {
			stated[c[1]] = append(stated[c[1]], n)
		}
	}
	slices.Sort(numbers)
	for i, n := range numbers {
		if n != i+1 {
			t.Fatalf("the page's rules are %v: want each number from 1 once", numbers)
		}
	}
	for _, ns := range stated {
		slices.Sort(ns)
	}
	if n := strings.Count(string(page), "\n- **R"); n != len(rules) || n == 0 {
		t.Errorf("%d rules on the page, %d well formed", n, len(rules))
	}
	if !maps.EqualFunc(stated, Rules, slices.Equal) {
		t.Errorf("the page's rules name the checks %v, the suite has %v", stated, Rules)
	}
	table := map[string]string{}
	for _, m := range tableRow.FindAllStringSubmatch(string(page), -1) {
		table[m[1]] = m[2]
	}
	for check := range Rules {
		if want := (Result{Rules: Rules[check]}).RuleList(); table[check] != want {
			t.Errorf("the page's table gives %s the rules %q, want %q", check, table[check], want)
		}
	}
	if len(table) != len(Rules) {
		t.Errorf("the page's table has %d checks, the suite %d", len(table), len(Rules))
	}
}
