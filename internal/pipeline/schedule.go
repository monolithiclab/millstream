package pipeline

import (
	"fmt"
	"strings"

	"github.com/robfig/cron/v3"
)

// cronParser reads the standard five fields and descriptors (@daily), with a CRON_TZ= prefix for the zone.
var cronParser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)

// Schedule parses the trigger's schedule in its zone: for Check, and for the engine's scheduler.
func (c CronSpec) Schedule() (cron.Schedule, error) {
	src := c.Expr
	if c.TZ != "" {
		src = "CRON_TZ=" + c.TZ + " " + src
	}
	if zoned := strings.HasPrefix(src, "TZ=") || strings.HasPrefix(src, "CRON_TZ="); zoned && !strings.Contains(src, " ") {
		return nil, fmt.Errorf("parse %q: a zone without a schedule", src) // the parser panics on it
	}
	s, err := cronParser.Parse(src)
	if err != nil {
		return nil, fmt.Errorf("parse %q: %w", src, err)
	}
	return s, nil
}
