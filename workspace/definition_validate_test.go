package workspace

import (
	"strings"
	"testing"
)

// A schedule the schema refuses is refused with the validator's reason, the
// one the API's save gives, not the pattern's "does not have the expected
// form": an @shortcut names the five-field expression to write instead.
func TestDefinitionFile_ScheduleRefusedWithTheValidatorsReason(t *testing.T) {
	const pipeline = "display_name: Orders\nsource_type: sql_database\ndataset_name: orders\nenabled: true\nschedule: %s\n"
	const transformation = "display_name: Marts\nenabled: true\nschedule: %s\n"
	cases := []struct {
		schedule, want string
	}{
		{"'@daily'", `@daily shortcuts are not supported; use "0 0 * * *" instead`},
		{"'@HOURLY'", `@HOURLY shortcuts are not supported; use "0 * * * *" instead`},
		{"'@reboot'", "@reboot shortcuts are not supported; use a five-field cron expression"},
		{"'0 0 6 * * *'", "schedule must be a five-field cron expression, got 6 fields"},
		{"'0 25 * * *'", `schedule hour field "25": 25 is outside 0-23`},
	}
	for _, kind := range []struct {
		name    string
		content string
		parse   func(string) (string, error)
	}{
		{"pipeline", pipeline, func(c string) (string, error) { _, r, err := parsePipelineFile(c); return r, err }},
		{"transformation", transformation, func(c string) (string, error) { _, r, err := parseTransformationFile(c); return r, err }},
	} {
		for _, tc := range cases {
			t.Run(kind.name+" "+tc.schedule, func(t *testing.T) {
				reason, err := kind.parse(strings.Replace(kind.content, "%s", tc.schedule, 1))
				if err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(reason, tc.want) {
					t.Errorf("reason = %q, want it to contain %q", reason, tc.want)
				}
				if strings.Contains(reason, "expected form") {
					t.Errorf("reason = %q gives the pattern's message", reason)
				}
			})
		}
	}

	// Anything else the schema refuses keeps the schema's own message.
	_, reason, err := parsePipelineFile(strings.Replace(pipeline, "%s", "'0 6 * * *'", 1) + "dataset_nam: x\n")
	if err != nil || !strings.Contains(reason, "dataset_nam is not allowed") {
		t.Errorf("reason = %q, %v; want the unknown key named", reason, err)
	}
}
