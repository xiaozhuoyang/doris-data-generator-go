package factory

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"
	"time"

	"doris-data-generator-go/config"
)

func TestGenerateBatch(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	fields := map[string]config.FieldConfig{
		"id":   config.NewFieldConfig("BIGINT"),
		"name": config.NewFieldConfig("VARCHAR"),
		"msg": func() config.FieldConfig {
			field := config.NewFieldConfig("VARCHAR")
			field.LogType = "nginx_access"
			return field
		}(),
	}
	length := 8
	nameField := fields["name"]
	nameField.Length = &length
	fields["name"] = nameField

	factory := NewDataFactory(cfg, fields)
	rows := factory.GenerateBatch([]config.Column{
		{Name: "id", Type: "BIGINT"},
		{Name: "name", Type: "VARCHAR", TypeParams: map[string]int{"length": 8}},
		{Name: "msg", Type: "VARCHAR"},
	}, 5)

	if len(rows) != 5 {
		t.Fatalf("expected 5 rows, got %d", len(rows))
	}
	if rows[0]["id"] == nil || rows[0]["name"] == nil || rows[0]["msg"] == nil {
		t.Fatalf("unexpected empty row: %#v", rows[0])
	}
}

func TestWeightedStringGeneration(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	field := config.NewFieldConfig("VARCHAR")
	field.ValuesWithWeights = []config.WeightedValue{{Value: "active", Weight: 1}, {Value: "inactive", Weight: 0}}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{"status": field})

	value := factory.GenerateValue("status", "VARCHAR", field, nil)
	if value != "active" {
		t.Fatalf("expected active, got %v", value)
	}
}

func TestIDReuseGeneratesRepeatedValues(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	field := config.NewFieldConfig("VARCHAR")
	field.IDReuse = &config.IDReuseConfig{
		Enabled:      true,
		PoolSize:     2,
		ReuseRatio:   1,
		HotRatio:     1,
		HotReuseRate: 1,
		Format:       "chat_%d",
		Distribution: "hot",
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{"chat_id": field})

	seen := map[string]int{}
	for idx := 0; idx < 20; idx++ {
		value := factory.GenerateValue("chat_id", "STRING", field, nil)
		text, ok := value.(string)
		if !ok {
			t.Fatalf("expected string, got %#v", value)
		}
		if !strings.HasPrefix(text, "chat_") {
			t.Fatalf("expected chat_ prefix, got %q", text)
		}
		seen[text]++
	}
	if len(seen) > 2 {
		t.Fatalf("expected values to come from a 2-item reuse pool, got %#v", seen)
	}
	hasRepeat := false
	for _, count := range seen {
		if count > 1 {
			hasRepeat = true
		}
	}
	if !hasRepeat {
		t.Fatalf("expected at least one repeated reusable id, got %#v", seen)
	}
}

func TestIDReuseUsesWeightedExplicitValues(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	field := config.NewFieldConfig("VARCHAR")
	field.IDReuse = &config.IDReuseConfig{
		Enabled:      true,
		PoolSize:     100,
		ReuseRatio:   1,
		Format:       "hex32",
		Distribution: "hot",
		PoolValues: []config.WeightedValue{
			{Value: "trace_hot_a", Weight: 1},
			{Value: "trace_hot_b", Weight: 0},
		},
		PoolWeights: []float64{1, 0},
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{"trace_id": field})

	for idx := 0; idx < 10; idx++ {
		value := factory.GenerateValue("trace_id", "VARCHAR", field, nil)
		if value != "trace_hot_a" {
			t.Fatalf("expected weighted explicit trace id, got %#v", value)
		}
	}
}

func TestIDRepeatDistributionGeneration(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	field := config.NewFieldConfig("VARCHAR")
	field.IDReuse = &config.IDReuseConfig{
		Enabled:  true,
		PoolSize: 100,
		Format:   "trace_%d",
		RepeatDist: &config.IDRepeatDistributionConfig{
			Enabled:   true,
			CycleRows: 16,
			Buckets: []config.IDRepeatBucket{
				{Count: 2, Weight: 50},
				{Count: 4, Weight: 50},
			},
		},
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{"trace_id": field})

	counts := map[string]int{}
	for idx := 0; idx < 16; idx++ {
		value := factory.GenerateValue("trace_id", "VARCHAR", field, nil)
		text, ok := value.(string)
		if !ok {
			t.Fatalf("expected string, got %#v", value)
		}
		counts[text]++
	}
	twoCountIDs := 0
	fourCountIDs := 0
	for _, count := range counts {
		switch count {
		case 2:
			twoCountIDs++
		case 4:
			fourCountIDs++
		default:
			t.Fatalf("unexpected repeat count %d in %#v", count, counts)
		}
	}
	if twoCountIDs != 4 || fourCountIDs != 2 {
		t.Fatalf("unexpected repeat distribution: %#v", counts)
	}
}

func TestIDRepeatDistributionSpreadsAcrossTimeSpan(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	cfg.Rows = 1000
	cfg.DatetimeRange = []string{"2026-06-01 00:00:00", "2026-06-01 07:59:59"}
	eventField := config.NewFieldConfig("DATETIME")
	traceField := config.NewFieldConfig("VARCHAR")
	traceField.IDReuse = &config.IDReuseConfig{
		Enabled:  true,
		PoolSize: 100,
		Format:   "trace_%d",
		TimeSpan: &config.IDTimeSpanConfig{
			Enabled:   true,
			Min:       "8h",
			Max:       "8h",
			TimeField: "event_time",
			MinNanos:  int64(8 * time.Hour),
			MaxNanos:  int64(8 * time.Hour),
		},
		RepeatDist: &config.IDRepeatDistributionConfig{
			Enabled:   true,
			CycleRows: 100,
			Buckets: []config.IDRepeatBucket{
				{Count: 10, Weight: 1},
			},
		},
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{
		"event_time": eventField,
		"trace_id":   traceField,
	})

	rows := factory.GenerateBatch([]config.Column{
		{Name: "event_time", Type: "DATETIME"},
		{Name: "trace_id", Type: "VARCHAR"},
	}, 1000)

	type span struct {
		Count int
		Min   time.Time
		Max   time.Time
	}
	spans := map[string]span{}
	for _, row := range rows {
		traceID := row["trace_id"].(string)
		eventTime, err := parseDatetimeRangeBoundary(row["event_time"].(string), false)
		if err != nil {
			t.Fatalf("parse event_time: %v", err)
		}
		current := spans[traceID]
		if current.Count == 0 || eventTime.Before(current.Min) {
			current.Min = eventTime
		}
		if current.Count == 0 || eventTime.After(current.Max) {
			current.Max = eventTime
		}
		current.Count++
		spans[traceID] = current
	}
	if len(spans) < 90 || len(spans) > 110 {
		t.Fatalf("expected about 100 trace IDs, got %d", len(spans))
	}
	for traceID, current := range spans {
		if current.Count < 8 || current.Count > 12 {
			t.Fatalf("expected trace %s to appear about 10 times, got %#v", traceID, current)
		}
		if current.Max.Sub(current.Min) < 6*time.Hour {
			t.Fatalf("expected trace %s to span most of the 8h window, got %#v", traceID, current)
		}
	}
}

func TestIDTimeSpanDoesNotCollideAcrossDays(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	cfg.Rows = 2000
	cfg.DatetimeRange = []string{"2026-06-01 00:00:00", "2026-06-02 23:59:59"}
	eventField := config.NewFieldConfig("DATETIME")
	traceField := config.NewFieldConfig("VARCHAR")
	traceField.IDReuse = &config.IDReuseConfig{
		Enabled:  true,
		PoolSize: 100,
		Format:   "trace_%d",
		TimeSpan: &config.IDTimeSpanConfig{
			Enabled:   true,
			Min:       "7h",
			Max:       "9h",
			TimeField: "event_time",
			MinNanos:  int64(7 * time.Hour),
			MaxNanos:  int64(9 * time.Hour),
		},
		RepeatDist: &config.IDRepeatDistributionConfig{
			Enabled:   true,
			CycleRows: 100,
			Buckets: []config.IDRepeatBucket{
				{Count: 10, Weight: 1},
			},
		},
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{
		"event_time": eventField,
		"trace_id":   traceField,
	})

	rows := factory.GenerateBatch([]config.Column{
		{Name: "event_time", Type: "DATETIME"},
		{Name: "trace_id", Type: "VARCHAR"},
	}, 2000)

	type span struct {
		Count int
		Min   time.Time
		Max   time.Time
	}
	spans := map[string]span{}
	for _, row := range rows {
		traceID := row["trace_id"].(string)
		eventTime, err := parseDatetimeRangeBoundary(row["event_time"].(string), false)
		if err != nil {
			t.Fatalf("parse event_time: %v", err)
		}
		current := spans[traceID]
		if current.Count == 0 || eventTime.Before(current.Min) {
			current.Min = eventTime
		}
		if current.Count == 0 || eventTime.After(current.Max) {
			current.Max = eventTime
		}
		current.Count++
		spans[traceID] = current
	}
	for traceID, current := range spans {
		if current.Max.Sub(current.Min) > 10*time.Hour {
			t.Fatalf("expected trace %s not to collide across days, got span %#v", traceID, current)
		}
	}
}

func TestTraceGroupGeneratesChatIDFromTraceID(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	cfg.Rows = 10
	cfg.DatetimeRange = []string{"2026-06-01 00:00:00", "2026-06-01 23:59:59"}
	eventField := config.NewFieldConfig("DATETIME")
	traceField := config.NewFieldConfig("VARCHAR")
	traceField.IDReuse = &config.IDReuseConfig{
		Enabled:  true,
		PoolSize: 100,
		Format:   "trace_%d",
		RepeatDist: &config.IDRepeatDistributionConfig{
			Enabled:   true,
			CycleRows: 10,
			Buckets: []config.IDRepeatBucket{
				{Count: 1, Weight: 1},
			},
		},
	}
	chatField := config.NewFieldConfig("VARCHAR")
	chatField.IDReuse = &config.IDReuseConfig{
		Enabled:  true,
		PoolSize: 100,
		Format:   "chat_%d",
		TraceGroup: &config.IDTraceGroupConfig{
			Enabled:      true,
			SourceField:  "trace_id",
			TimeField:    "event_time",
			Format:       "chat_%d",
			CycleSources: 10,
			Buckets: []config.IDTraceGroupBucket{
				{TracesPerID: 2, Weight: 1, DurationNanos: int64(24 * time.Hour)},
			},
		},
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{
		"event_time": eventField,
		"trace_id":   traceField,
		"chat_id":    chatField,
	})

	rows := factory.GenerateBatch([]config.Column{
		{Name: "event_time", Type: "DATETIME"},
		{Name: "trace_id", Type: "VARCHAR"},
		{Name: "chat_id", Type: "VARCHAR"},
	}, 10)

	chatCounts := map[string]int{}
	traceToChat := map[string]string{}
	for _, row := range rows {
		traceID := row["trace_id"].(string)
		chatID := row["chat_id"].(string)
		chatCounts[chatID]++
		traceToChat[traceID] = chatID
		if _, ok := row[IDIndexMetadataKey("trace_id")]; !ok {
			t.Fatalf("expected trace_id index metadata, got %#v", row)
		}
	}
	if len(traceToChat) != 10 {
		t.Fatalf("expected 10 distinct trace IDs, got %#v", traceToChat)
	}
	if len(chatCounts) != 5 {
		t.Fatalf("expected 5 chat IDs for 10 traces at 2:1 grouping, got %#v", chatCounts)
	}
	for chatID, count := range chatCounts {
		if count != 2 {
			t.Fatalf("expected chat %s to contain 2 traces, got counts %#v", chatID, chatCounts)
		}
	}
}

func TestTraceGroupWindowCanBeLongerThanTraceWindow(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	cfg.Rows = 3
	cfg.DatetimeRange = []string{"2026-06-01 00:00:00", "2026-06-01 23:59:59"}
	eventField := config.NewFieldConfig("DATETIME")
	traceField := config.NewFieldConfig("VARCHAR")
	traceField.IDReuse = &config.IDReuseConfig{
		Enabled:      true,
		PoolSize:     1,
		ReuseRatio:   1,
		HotRatio:     1,
		HotReuseRate: 1,
		Format:       "trace_%d",
		TimeSpan: &config.IDTimeSpanConfig{
			Enabled:   true,
			TimeField: "event_time",
			MinNanos:  int64(8 * time.Hour),
			MaxNanos:  int64(8 * time.Hour),
		},
	}
	chatField := config.NewFieldConfig("VARCHAR")
	chatField.IDReuse = &config.IDReuseConfig{
		Enabled:  true,
		PoolSize: 100,
		TraceGroup: &config.IDTraceGroupConfig{
			Enabled:      true,
			SourceField:  "trace_id",
			TimeField:    "event_time",
			Format:       "chat_%d",
			CycleSources: 1,
			Buckets: []config.IDTraceGroupBucket{
				{TracesPerID: 1, Weight: 1, DurationNanos: int64(32 * time.Hour)},
			},
		},
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{
		"event_time": eventField,
		"trace_id":   traceField,
		"chat_id":    chatField,
	})

	rows := factory.GenerateBatch([]config.Column{
		{Name: "event_time", Type: "DATETIME"},
		{Name: "trace_id", Type: "VARCHAR"},
		{Name: "chat_id", Type: "VARCHAR"},
	}, 3)

	traceIDs := map[string]bool{}
	firstChat := rows[0]["chat_id"]
	for _, row := range rows {
		traceIDs[row["trace_id"].(string)] = true
		if row["chat_id"] != firstChat {
			t.Fatalf("expected 32h chat window to span multiple 8h trace windows, got %#v", rows)
		}
	}
	if len(traceIDs) < 2 {
		t.Fatalf("expected trace_id to change across 8h windows, got %#v", rows)
	}
}

func TestTraceGroupIgnoresSourceCycleWithinSameWindow(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	cfg.Rows = 4
	cfg.DatetimeRange = []string{"2026-06-01 00:00:00", "2026-06-02 07:59:59"}
	eventField := config.NewFieldConfig("DATETIME")
	traceField := config.NewFieldConfig("VARCHAR")
	traceField.IDReuse = &config.IDReuseConfig{
		Enabled:  true,
		PoolSize: 100,
		Format:   "trace_%d",
		RepeatDist: &config.IDRepeatDistributionConfig{
			Enabled:   true,
			CycleRows: 1,
			Buckets: []config.IDRepeatBucket{
				{Count: 1, Weight: 1},
			},
		},
	}
	chatField := config.NewFieldConfig("VARCHAR")
	chatField.IDReuse = &config.IDReuseConfig{
		Enabled:  true,
		PoolSize: 100,
		TraceGroup: &config.IDTraceGroupConfig{
			Enabled:      true,
			SourceField:  "trace_id",
			TimeField:    "event_time",
			Format:       "chat_%d",
			CycleSources: 1,
			Buckets: []config.IDTraceGroupBucket{
				{TracesPerID: 1, Weight: 1, DurationNanos: int64(32 * time.Hour)},
			},
		},
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{
		"event_time": eventField,
		"trace_id":   traceField,
		"chat_id":    chatField,
	})

	rows := factory.GenerateBatch([]config.Column{
		{Name: "event_time", Type: "DATETIME"},
		{Name: "trace_id", Type: "VARCHAR"},
		{Name: "chat_id", Type: "VARCHAR"},
	}, 4)

	firstChat := rows[0]["chat_id"]
	for _, row := range rows {
		if row["chat_id"] != firstChat {
			t.Fatalf("expected source cycles inside one 32h window to share chat_id, got %#v", rows)
		}
	}
}

func TestTraceGroupUsesEffectiveSourceCycleForSmallRuns(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	cfg.Rows = 1000
	cfg.DatetimeRange = []string{"2026-06-01 00:00:00", "2026-06-01 07:59:59"}
	eventField := config.NewFieldConfig("DATETIME")
	traceField := config.NewFieldConfig("VARCHAR")
	traceField.IDReuse = &config.IDReuseConfig{
		Enabled:  true,
		PoolSize: 100,
		Format:   "trace_%d",
		TimeSpan: &config.IDTimeSpanConfig{
			Enabled:   true,
			Min:       "8h",
			Max:       "8h",
			TimeField: "event_time",
			MinNanos:  int64(8 * time.Hour),
			MaxNanos:  int64(8 * time.Hour),
		},
		RepeatDist: &config.IDRepeatDistributionConfig{
			Enabled:   true,
			CycleRows: 100,
			Buckets: []config.IDRepeatBucket{
				{Count: 10, Weight: 1},
			},
		},
	}
	chatField := config.NewFieldConfig("VARCHAR")
	chatField.IDReuse = &config.IDReuseConfig{
		Enabled:  true,
		PoolSize: 100,
		Format:   "chat_%d",
		TraceGroup: &config.IDTraceGroupConfig{
			Enabled:      true,
			SourceField:  "trace_id",
			TimeField:    "event_time",
			Format:       "chat_%d",
			CycleSources: 100000,
			Buckets: []config.IDTraceGroupBucket{
				{TracesPerID: 10, Weight: 30, DurationNanos: int64(2 * time.Hour)},
				{TracesPerID: 20, Weight: 30, DurationNanos: int64(4 * time.Hour)},
				{TracesPerID: 30, Weight: 20, DurationNanos: int64(8 * time.Hour)},
				{TracesPerID: 40, Weight: 10, DurationNanos: int64(16 * time.Hour)},
				{TracesPerID: 50, Weight: 10, DurationNanos: int64(32 * time.Hour)},
			},
		},
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{
		"event_time": eventField,
		"trace_id":   traceField,
		"chat_id":    chatField,
	})

	rows := factory.GenerateBatch([]config.Column{
		{Name: "event_time", Type: "DATETIME"},
		{Name: "trace_id", Type: "VARCHAR"},
		{Name: "chat_id", Type: "VARCHAR"},
	}, 1000)

	chatTraces := map[string]map[string]bool{}
	for _, row := range rows {
		chatID := row["chat_id"].(string)
		traceID := row["trace_id"].(string)
		if chatTraces[chatID] == nil {
			chatTraces[chatID] = map[string]bool{}
		}
		chatTraces[chatID][traceID] = true
	}
	maxTraceCount := 0
	for _, traces := range chatTraces {
		if len(traces) > maxTraceCount {
			maxTraceCount = len(traces)
		}
	}
	if maxTraceCount < 25 {
		t.Fatalf("expected effective source cycle to reach larger trace_group buckets, maxTraceCount=%d chatTraces=%#v", maxTraceCount, chatTraces)
	}
}

func TestActiveHoursReuseSpreadsTraceAcrossRandomHours(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	cfg.Rows = 600
	cfg.DatetimeRange = []string{"2026-06-01 00:00:00", "2026-06-01 05:59:59"}
	eventField := config.NewFieldConfig("DATETIME")
	traceField := config.NewFieldConfig("VARCHAR")
	traceField.IDReuse = &config.IDReuseConfig{
		Enabled:  true,
		PoolSize: 100,
		Format:   "trace_%d",
		ActiveHours: &config.IDActiveHoursConfig{
			Enabled:    true,
			Count:      2,
			CycleHours: 6,
			TimeField:  "event_time",
		},
		RepeatDist: &config.IDRepeatDistributionConfig{
			Enabled:   true,
			CycleRows: 100,
			Buckets: []config.IDRepeatBucket{
				{Count: 20, Weight: 1},
			},
		},
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{
		"event_time": eventField,
		"trace_id":   traceField,
	})

	rows := factory.GenerateBatch([]config.Column{
		{Name: "event_time", Type: "DATETIME"},
		{Name: "trace_id", Type: "VARCHAR"},
	}, 600)

	traceHours := map[string]map[string]bool{}
	for _, row := range rows {
		traceID := row["trace_id"].(string)
		eventTime, err := parseGeneratedTime(row["event_time"])
		if err != nil {
			t.Fatalf("parse generated time: %v", err)
		}
		hour := eventTime.Format("2006-01-02 15")
		if traceHours[traceID] == nil {
			traceHours[traceID] = map[string]bool{}
		}
		traceHours[traceID][hour] = true
	}

	maxHours := 0
	for traceID, hours := range traceHours {
		if len(hours) > 2 {
			t.Fatalf("trace_id %s used %d hours, expected at most 2: %#v", traceID, len(hours), hours)
		}
		if len(hours) > maxHours {
			maxHours = len(hours)
		}
	}
	if maxHours < 2 {
		t.Fatalf("expected at least one trace_id to span multiple active hours, got %#v", traceHours)
	}
}

func TestLargeJSONGeneration(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	field := config.NewFieldConfig("STRING")
	field.LargeJSON = &config.LargeJSONConfig{
		Enabled:  true,
		Template: "test",
		SizeBuckets: []config.SizeBucket{
			{MinBytes: 1024, MaxBytes: 1024, Weight: 1},
		},
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{"input": field})

	value := factory.GenerateValue("input", "STRING", field, nil)
	text, ok := value.(string)
	if !ok {
		t.Fatalf("expected string, got %#v", value)
	}
	if len(text) != 1024 {
		t.Fatalf("expected 1024-byte JSON string, got %d", len(text))
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(text), &payload); err != nil {
		t.Fatalf("expected valid JSON, got %v", err)
	}
	if payload["field"] != "input" {
		t.Fatalf("expected field metadata, got %#v", payload)
	}
}

func TestLargeTextGeneration(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	field := config.NewFieldConfig("STRING")
	field.LargeText = &config.LargeTextConfig{
		Enabled:  true,
		Template: "agent_input_log",
		SizeBuckets: []config.SizeBucket{
			{MinBytes: 1024, MaxBytes: 1024, Weight: 1},
		},
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{"input": field})

	value := factory.GenerateValue("input", "STRING", field, nil)
	text, ok := value.(string)
	if !ok {
		t.Fatalf("expected string, got %#v", value)
	}
	if len(text) != 1024 {
		t.Fatalf("expected 1024-byte text, got %d", len(text))
	}
	if strings.HasPrefix(strings.TrimSpace(text), "{") {
		t.Fatalf("expected non-JSON text, got %q", text[:minIntForTest(32, len(text))])
	}
	if !strings.Contains(text, "trace_id=") || !strings.Contains(text, "message=") {
		t.Fatalf("expected agent log text, got %q", text[:minIntForTest(128, len(text))])
	}
}

func TestAgentTrajectoryLargeTextTemplates(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	inputField := config.NewFieldConfig("STRING")
	inputField.LargeText = &config.LargeTextConfig{
		Enabled:  true,
		Template: "agent_trajectory_input",
		SizeBuckets: []config.SizeBucket{
			{MinBytes: 2048, MaxBytes: 2048, Weight: 1},
		},
	}
	outputField := config.NewFieldConfig("STRING")
	outputField.LargeText = &config.LargeTextConfig{
		Enabled:  true,
		Template: "agent_trajectory_output",
		SizeBuckets: []config.SizeBucket{
			{MinBytes: 2048, MaxBytes: 2048, Weight: 1},
		},
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{
		"input":  inputField,
		"output": outputField,
	})

	inputValue := factory.GenerateValue("input", "STRING", inputField, nil)
	inputText, ok := inputValue.(string)
	if !ok {
		t.Fatalf("expected input string, got %#v", inputValue)
	}
	if len(inputText) != 2048 {
		t.Fatalf("expected 2048-byte input text, got %d", len(inputText))
	}
	for _, fragment := range []string{"template=agent_trajectory_input", "role=user", "event=observation", "tool_result="} {
		if !strings.Contains(inputText, fragment) {
			t.Fatalf("expected input trajectory text to contain %q, got %q", fragment, inputText[:minIntForTest(256, len(inputText))])
		}
	}

	outputValue := factory.GenerateValue("output", "STRING", outputField, nil)
	outputText, ok := outputValue.(string)
	if !ok {
		t.Fatalf("expected output string, got %#v", outputValue)
	}
	if len(outputText) != 2048 {
		t.Fatalf("expected 2048-byte output text, got %d", len(outputText))
	}
	for _, fragment := range []string{"template=agent_trajectory_output", "role=assistant", "event=assistant_action", "thought=", "response="} {
		if !strings.Contains(outputText, fragment) {
			t.Fatalf("expected output trajectory text to contain %q, got %q", fragment, outputText[:minIntForTest(256, len(outputText))])
		}
	}
}

func TestAgentTrajectoryLargeTextUsesRowContext(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	inputField := config.NewFieldConfig("STRING")
	inputField.LargeText = &config.LargeTextConfig{
		Enabled:  true,
		Template: "agent_trajectory_input",
		SizeBuckets: []config.SizeBucket{
			{MinBytes: 2048, MaxBytes: 2048, Weight: 1},
		},
	}
	outputField := config.NewFieldConfig("STRING")
	outputField.LargeText = &config.LargeTextConfig{
		Enabled:  true,
		Template: "agent_trajectory_output",
		SizeBuckets: []config.SizeBucket{
			{MinBytes: 2048, MaxBytes: 2048, Weight: 1},
		},
	}
	row := map[string]any{
		"event_time":     "2026-06-01 08:09:10",
		"trace_id":       "trace_from_row",
		"chat_id":        "chat_from_row",
		"observation_id": "obs_from_row",
		"seq_no":         17,
		"model":          "model_from_row",
		"tool_name":      "tool.from_row",
		"status":         "status_from_row",
		"latency_ms":     12345,
		"input_tokens":   456,
		"output_tokens":  789,
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{})

	inputValue := factory.generateValue("input", "STRING", inputField, nil, row)
	inputText := inputValue.(string)
	for _, fragment := range []string{
		"2026-06-01T08:09:10.000000Z",
		"trace_id=trace_from_row",
		"chat_id=chat_from_row",
		"observation_id=obs_from_row",
		"trajectory_step=17",
		"tool=tool.from_row",
		"status=status_from_row",
	} {
		if !strings.Contains(inputText, fragment) {
			t.Fatalf("expected input text to contain row fragment %q, got %q", fragment, inputText[:minIntForTest(384, len(inputText))])
		}
	}

	outputValue := factory.generateValue("output", "STRING", outputField, nil, row)
	outputText := outputValue.(string)
	for _, fragment := range []string{
		"2026-06-01T08:09:10.000000Z",
		"trace_id=trace_from_row",
		"chat_id=chat_from_row",
		"observation_id=obs_from_row",
		"trajectory_step=17",
		"model=model_from_row",
		"status=status_from_row",
		"latency_ms=12345",
		"input_tokens=456",
		"output_tokens=789",
	} {
		if !strings.Contains(outputText, fragment) {
			t.Fatalf("expected output text to contain row fragment %q, got %q", fragment, outputText[:minIntForTest(384, len(outputText))])
		}
	}
}

func TestCodexAgentLargeJSONTemplatesUseRowContext(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	inputField := config.NewFieldConfig("STRING")
	inputField.LargeJSON = &config.LargeJSONConfig{
		Enabled:  true,
		Template: "codex_agent_request",
		SizeBuckets: []config.SizeBucket{
			{MinBytes: 4096, MaxBytes: 4096, Weight: 1},
		},
	}
	outputField := config.NewFieldConfig("STRING")
	outputField.LargeJSON = &config.LargeJSONConfig{
		Enabled:  true,
		Template: "codex_agent_response",
		SizeBuckets: []config.SizeBucket{
			{MinBytes: 4096, MaxBytes: 4096, Weight: 1},
		},
	}
	row := map[string]any{
		"event_time":     "2026-06-01 08:09:10",
		"trace_id":       "trace_from_row",
		"chat_id":        "chat_from_row",
		"observation_id": "obs_from_row",
		"seq_no":         17,
		"model":          "gpt-5-codex",
		"tool_name":      "shell.exec",
		"status":         "success",
		"latency_ms":     12345,
		"input_tokens":   456,
		"output_tokens":  789,
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{})

	inputValue := factory.generateValue("input", "STRING", inputField, nil, row)
	inputText := inputValue.(string)
	if len(inputText) < 4096 {
		t.Fatalf("expected request JSON at least 4096 bytes, got %d", len(inputText))
	}
	var request map[string]any
	if err := json.Unmarshal([]byte(inputText), &request); err != nil {
		t.Fatalf("expected valid request JSON, got %v", err)
	}
	for key, expected := range map[string]any{
		"template":       "codex_agent_request",
		"model":          "gpt-5-codex",
		"trace_id":       "trace_from_row",
		"chat_id":        "chat_from_row",
		"observation_id": "obs_from_row",
		"created_at":     "2026-06-01T08:09:10.000000Z",
	} {
		if request[key] != expected {
			t.Fatalf("expected request[%s]=%v, got %#v", key, expected, request[key])
		}
	}
	if request["input"] == nil || request["tools"] == nil || request["context"] == nil {
		t.Fatalf("expected request input/tools/context, got %#v", request)
	}

	outputValue := factory.generateValue("output", "STRING", outputField, nil, row)
	outputText := outputValue.(string)
	if len(outputText) < 4096 {
		t.Fatalf("expected response JSON at least 4096 bytes, got %d", len(outputText))
	}
	var response map[string]any
	if err := json.Unmarshal([]byte(outputText), &response); err != nil {
		t.Fatalf("expected valid response JSON, got %v", err)
	}
	for key, expected := range map[string]any{
		"template":       "codex_agent_response",
		"model":          "gpt-5-codex",
		"trace_id":       "trace_from_row",
		"chat_id":        "chat_from_row",
		"observation_id": "obs_from_row",
		"created_at":     "2026-06-01T08:09:10.000000Z",
		"status":         "completed",
	} {
		if response[key] != expected {
			t.Fatalf("expected response[%s]=%v, got %#v", key, expected, response[key])
		}
	}
	if response["output"] == nil || response["usage"] == nil || response["context"] == nil {
		t.Fatalf("expected response output/usage/context, got %#v", response)
	}
}

func TestHarnessAgentJSONLogType(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	field := config.NewFieldConfig("VARCHAR")
	field.LogType = "harness_agent_json"
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{"msg": field})

	value := factory.GenerateValue("msg", "VARCHAR", field, nil)
	text, ok := value.(string)
	if !ok {
		t.Fatalf("expected string, got %#v", value)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(text), &payload); err != nil {
		t.Fatalf("expected valid JSON, got %v", err)
	}
	for _, key := range []string{"timestamp", "event_type", "trace_id", "span_id", "agent", "llm", "tool", "prompt", "response"} {
		if _, ok := payload[key]; !ok {
			t.Fatalf("expected harness key %s in %#v", key, payload)
		}
	}
}

func TestHarnessAgentLargeJSONTemplate(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	field := config.NewFieldConfig("VARIANT")
	field.LargeJSON = &config.LargeJSONConfig{
		Enabled:  true,
		Template: "harness_agent_json",
		SizeBuckets: []config.SizeBucket{
			{MinBytes: 2048, MaxBytes: 2048, Weight: 1},
		},
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{"payload": field})

	value := factory.GenerateValue("payload", "VARIANT", field, nil)
	text, ok := value.(string)
	if !ok {
		t.Fatalf("expected string, got %#v", value)
	}
	if len(text) < 2048 {
		t.Fatalf("expected large harness JSON at least 2048 bytes, got %d", len(text))
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(text), &payload); err != nil {
		t.Fatalf("expected valid JSON, got %v", err)
	}
	if payload["event_type"] == nil || payload["context"] == nil {
		t.Fatalf("expected harness payload with context, got %#v", payload)
	}
}

func TestIDReuseTimeSpanUsesEventTimeWindow(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	cfg.Rows = 3
	cfg.DatetimeRange = []string{"2026-06-01 00:00:00", "2026-06-02 23:59:59"}
	timeField := config.NewFieldConfig("DATETIME")
	chatField := config.NewFieldConfig("STRING")
	chatField.IDReuse = &config.IDReuseConfig{
		Enabled:      true,
		PoolSize:     1,
		ReuseRatio:   1,
		HotRatio:     1,
		HotReuseRate: 1,
		Format:       "chat_%d",
		Distribution: "hot",
		TimeSpan: &config.IDTimeSpanConfig{
			Enabled:   true,
			Min:       "48h",
			Max:       "48h",
			TimeField: "event_time",
			MinNanos:  int64(48 * time.Hour),
			MaxNanos:  int64(48 * time.Hour),
		},
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{
		"event_time": timeField,
		"chat_id":    chatField,
	})

	rows := factory.GenerateBatch([]config.Column{
		{Name: "chat_id", Type: "STRING"},
		{Name: "event_time", Type: "DATETIME"},
	}, 3)
	first := rows[0]["chat_id"]
	for _, row := range rows {
		if row["event_time"] == nil {
			t.Fatalf("expected precomputed event_time, got %#v", row)
		}
		if row["chat_id"] != first {
			t.Fatalf("expected rows in same 48h window to share chat_id, got %#v", rows)
		}
	}
}

func TestDailyTimeDistribution(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	cfg.Rows = 1000
	cfg.DatetimeRange = []string{"2026-06-01 00:00:00", "2026-06-01 23:59:59"}
	field := config.NewFieldConfig("DATETIME")
	field.DailyTimeDist = &config.DailyTimeDistributionConfig{
		Enabled:      true,
		PeakStart:    "08:00:00",
		PeakEnd:      "16:00:00",
		PeakRatio:    0.8,
		PeakStartSec: 8 * 3600,
		PeakEndSec:   16 * 3600,
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{"event_time": field})

	rows := factory.GenerateBatch([]config.Column{{Name: "event_time", Type: "DATETIME"}}, 1000)
	peakRows := 0
	var previous time.Time
	for idx, row := range rows {
		value, err := parseDatetimeRangeBoundary(row["event_time"].(string), false)
		if err != nil {
			t.Fatalf("parse event_time: %v", err)
		}
		if idx > 0 && value.Before(previous) {
			t.Fatalf("expected monotonic event_time, previous=%s current=%s", previous, value)
		}
		previous = value
		if value.Hour() >= 8 && value.Hour() < 16 {
			peakRows++
		}
	}
	if peakRows < 780 || peakRows > 820 {
		t.Fatalf("expected about 80%% peak rows, got %d/1000", peakRows)
	}
}

func TestGenerateBatchAddsLogTypeMetadata(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	field := config.NewFieldConfig("VARCHAR")
	field.LogTypes = []config.WeightedLogType{
		{Name: "nginx_access", Weight: 1},
		{Name: "json_log_large", Weight: 0},
	}
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{"msg": field})

	rows := factory.GenerateBatch([]config.Column{{Name: "msg", Type: "VARCHAR"}}, 1)
	if rows[0]["msg"] == nil {
		t.Fatalf("expected msg value, got %#v", rows[0])
	}
	if rows[0][LogTypeMetadataKey("msg")] != "nginx_access" {
		t.Fatalf("expected log type metadata, got %#v", rows[0])
	}
}

func TestDatetimeScaleGeneratesMicroseconds(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	cfg.DatetimeRange = []string{"2026-03-15 00:00:00", "2026-03-26 23:59:59"}
	field := config.NewFieldConfig("DATETIME")
	field.TypeParams["scale"] = 6
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{"_ctime_": field})
	pattern := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{6}$`)
	hasNonZeroMicros := false

	for idx := 0; idx < 20; idx++ {
		value := factory.GenerateValue("_ctime_", "DATETIME", field, nil)
		text, ok := value.(string)
		if !ok {
			t.Fatalf("expected string, got %#v", value)
		}
		if !pattern.MatchString(text) {
			t.Fatalf("expected datetime(6), got %q", text)
		}
		if !strings.HasSuffix(text, ".000000") {
			hasNonZeroMicros = true
		}
	}
	if !hasNonZeroMicros {
		t.Fatalf("expected at least one datetime value with non-zero microseconds")
	}
}

func TestDatetimeSequenceCoversConfiguredRange(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	cfg.Rows = 3
	cfg.DatetimeRange = []string{"2026-03-25 00:00:00", "2026-03-26 23:59:59"}
	field := config.NewFieldConfig("DATETIME")
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{"_ctime_": field})

	first := factory.GenerateValue("_ctime_", "DATETIME", field, nil)
	middle := factory.GenerateValue("_ctime_", "DATETIME", field, nil)
	last := factory.GenerateValue("_ctime_", "DATETIME", field, nil)

	if first != "2026-03-25 00:00:00" {
		t.Fatalf("unexpected first datetime: %#v", first)
	}
	if middle == first || middle == last {
		t.Fatalf("expected middle datetime between endpoints, got first=%#v middle=%#v last=%#v", first, middle, last)
	}
	if last != "2026-03-26 23:59:59" {
		t.Fatalf("unexpected last datetime: %#v", last)
	}
}

func TestDateOnlyDatetimeRangeEndIncludesWholeDay(t *testing.T) {
	end, err := parseDatetimeRangeBoundary("2026-03-26", true)
	if err != nil {
		t.Fatalf("parseDatetimeRangeBoundary returned error: %v", err)
	}
	if end.Format("2006-01-02 15:04:05.000000") != "2026-03-26 23:59:59.999999" {
		t.Fatalf("unexpected inclusive date end: %s", end.Format("2006-01-02 15:04:05.000000"))
	}
}

func TestDatetimeWithoutScaleKeepsSecondPrecision(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	cfg.DatetimeRange = []string{"2026-03-15", "2026-03-26"}
	field := config.NewFieldConfig("DATETIME")
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{"_ctime_": field})

	value := factory.GenerateValue("_ctime_", "DATETIME", field, nil)
	text, ok := value.(string)
	if !ok {
		t.Fatalf("expected string, got %#v", value)
	}
	if strings.Contains(text, ".") {
		t.Fatalf("expected second precision datetime, got %q", text)
	}
}

func TestJSONLogChineseInjectionKeepsValidJSON(t *testing.T) {
	cfg := config.NewGeneratorConfig()
	field := config.NewFieldConfig("VARCHAR")
	field.LogType = "json_log_large"
	field.ChineseRatio = 1
	factory := NewDataFactory(cfg, map[string]config.FieldConfig{"msg": field})

	for idx := 0; idx < 20; idx++ {
		value := factory.GenerateValue("msg", "VARCHAR", field, nil)
		text, ok := value.(string)
		if !ok {
			t.Fatalf("expected string, got %#v", value)
		}
		if !strings.HasPrefix(text, "{") {
			t.Fatalf("expected JSON object, got %q", text)
		}
		var payload map[string]any
		if err := json.Unmarshal([]byte(text), &payload); err != nil {
			t.Fatalf("expected valid JSON, got error %v for %q", err, text)
		}
		if strings.HasPrefix(text, "处理 ") || strings.HasPrefix(text, "请求 ") {
			t.Fatalf("JSON log should not have a non-JSON prefix: %q", text)
		}
	}
}

func minIntForTest(left, right int) int {
	if left < right {
		return left
	}
	return right
}
