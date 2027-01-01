package workspace

import (
	"regexp"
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
		{"'0 0 */3 * *,1'", `schedule day of week field "*,1": * already means every value`},
		{"'0 0 * * 7/2'", `schedule day of week field "7/2": a step follows * or a range`},
		{"'+5 0 * * *'", `schedule minute field "+5": "+5" is not a number`},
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

// The published pattern and ValidateCronSchedule take the same schedules,
// but for a range that runs backwards (definitionSchemaGaps): the worker
// holds every schedule to the pattern alone.
func TestCronPattern_AgreesWithTheValidator(t *testing.T) {
	re := regexp.MustCompile(cronPattern())
	for _, s := range []string{
		"", " ", "0 * * * *", "*/15 2-4 1,15 jan-mar mon-fri", "0 0 * * 7", "05 00 01 * *",
		"*/20,5 0 1 * *", "0 0 1,15 * mon", "0 0 */10 * 1-7/2", "0 0 * * 5-7", "0 0 1-31/02 * *",
		"0 0 */3 * *,1", "* * *,1 * *", "*,*/5 * * * *", "0 0 * * 7/2", "5/10 * * * *", "jan/2 * * * *",
		"+5 * * * *", "*/+5 * * * *", "0 0 1-+3 * *", "*/0 * * * *", "-1 * * * *", "0 0 * * 8",
		"0 0 * * FRİ", "0 0 * * FRI", "0 0 * * 1/2",
	} {
		if got, want := re.MatchString(s), ValidateCronSchedule(trimSchedule(s)) == nil; got != want {
			t.Errorf("%q: pattern takes it = %v, validator takes it = %v", s, got, want)
		}
	}
}
