package factory

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"doris-data-generator-go/config"
)

type datetimeContext struct {
	Start         time.Time
	End           time.Time
	TotalSeconds  int64
	TimePoints    []time.Time
	PartitionMode bool
}

type DataFactory struct {
	config             config.GeneratorConfig
	fieldConfigs       map[string]config.FieldConfig
	counter            map[string]int
	logGenerator       LogGenerator
	rng                *rand.Rand
	sequenceOffset     int64
	timestampOffset    int64
	timestampBase      int64
	timestampRows      int64
	partitionDateRange []string
	datetimeCache      map[string]datetimeContext
}

const internalLogTypePrefix = "__dg_internal_log_type__"
const internalIDIndexPrefix = "__dg_internal_id_index__"

var factorySeedCounter atomic.Int64

type generatedLog struct {
	Text    string
	LogType string
}

func LogTypeMetadataKey(fieldName string) string {
	return internalLogTypePrefix + fieldName
}

func IDIndexMetadataKey(fieldName string) string {
	return internalIDIndexPrefix + fieldName
}

func NewDataFactory(cfg config.GeneratorConfig, fieldConfigs map[string]config.FieldConfig) *DataFactory {
	seed := time.Now().UnixNano() + factorySeedCounter.Add(1)*7919
	return &DataFactory{
		config:        cfg,
		fieldConfigs:  fieldConfigs,
		counter:       map[string]int{},
		logGenerator:  LogGenerator{},
		rng:           rand.New(rand.NewSource(seed)),
		datetimeCache: map[string]datetimeContext{},
	}
}

func (f *DataFactory) ResetCounters() {
	f.counter = map[string]int{}
	f.sequenceOffset = 0
	f.timestampOffset = 0
	f.timestampBase = 0
	f.timestampRows = 0
}

func (f *DataFactory) SetSequenceOffset(offset int64) {
	f.sequenceOffset = offset
}

func (f *DataFactory) SetTimestampOffset(offset int64) {
	f.timestampOffset = offset
}

func (f *DataFactory) SetTimestampWindow(baseOffset int64, rows int) {
	f.timestampBase = baseOffset
	f.timestampRows = int64(rows)
}

func (f *DataFactory) SetPartitionDateRange(dateRange []string) {
	f.partitionDateRange = dateRange
	f.datetimeCache = map[string]datetimeContext{}
}

func (f *DataFactory) GenerateValue(fieldName, fieldType string, fieldConfig config.FieldConfig, typeParams map[string]int) any {
	value := f.generateValue(fieldName, fieldType, fieldConfig, typeParams, nil)
	if log, ok := value.(generatedLog); ok {
		return log.Text
	}
	return value
}

func (f *DataFactory) generateValue(fieldName, fieldType string, fieldConfig config.FieldConfig, typeParams map[string]int, row map[string]any) any {
	normalized := f.normalizeFieldConfig(fieldName, fieldType, fieldConfig, typeParams)
	switch strings.ToUpper(fieldType) {
	case "INT", "BIGINT", "SMALLINT", "TINYINT":
		return f.generateInt(fieldName, normalized)
	case "DECIMAL":
		return f.generateDecimal(normalized)
	case "VARCHAR", "CHAR", "STRING", "VARIANT":
		if isLogField(fieldName) {
			return f.generateLog(normalized, time.Time{})
		}
		return f.generateString(fieldName, normalized, 0, row)
	case "DATETIME", "TIMESTAMP", "DATE":
		return f.generateDatetime(normalized, fieldName)
	case "DOUBLE", "FLOAT":
		return f.generateDouble(normalized)
	case "BOOLEAN":
		return f.generateBoolean(normalized)
	default:
		return f.generateString(fieldName, normalized, 0, row)
	}
}

func (f *DataFactory) GenerateBatch(columns []config.Column, numRows int) []map[string]any {
	rows := make([]map[string]any, 0, numRows)
	precomputedTimeFields := f.timeSpanFieldsByName(columns)
	for rowIdx := 0; rowIdx < numRows; rowIdx++ {
		row := make(map[string]any, len(columns))
		for _, col := range precomputedTimeFields {
			fieldConfig, ok := f.fieldConfigs[col.Name]
			if !ok {
				fieldConfig = config.NewFieldConfig(col.Type)
			}
			row[col.Name] = f.generateValue(col.Name, col.Type, fieldConfig, col.TypeParams, row)
		}
		for _, col := range columns {
			if _, exists := row[col.Name]; exists {
				continue
			}
			fieldConfig, ok := f.fieldConfigs[col.Name]
			if !ok {
				fieldConfig = config.NewFieldConfig(col.Type)
			}
			value := f.generateValue(col.Name, col.Type, fieldConfig, col.TypeParams, row)
			if log, ok := value.(generatedLog); ok {
				row[col.Name] = log.Text
				row[LogTypeMetadataKey(col.Name)] = log.LogType
				continue
			}
			row[col.Name] = value
		}
		rows = append(rows, row)
	}
	return rows
}

func (f *DataFactory) timeSpanFieldsByName(columns []config.Column) []config.Column {
	needed := map[string]bool{}
	for _, fieldConfig := range f.fieldConfigs {
		if fieldConfig.IDReuse == nil {
			continue
		}
		if fieldConfig.IDReuse.TimeSpan != nil && fieldConfig.IDReuse.TimeSpan.Enabled {
			timeField := strings.TrimSpace(fieldConfig.IDReuse.TimeSpan.TimeField)
			if timeField != "" {
				needed[timeField] = true
			}
		}
		if fieldConfig.IDReuse.TraceGroup != nil && fieldConfig.IDReuse.TraceGroup.Enabled {
			timeField := strings.TrimSpace(fieldConfig.IDReuse.TraceGroup.TimeField)
			if timeField != "" {
				needed[timeField] = true
			}
		}
	}
	if len(needed) == 0 {
		return nil
	}
	result := make([]config.Column, 0, len(needed))
	for _, col := range columns {
		if needed[col.Name] && isFactoryDatetimeType(col.Type) {
			result = append(result, col)
		}
	}
	return result
}

func isFactoryDatetimeType(columnType string) bool {
	switch strings.ToUpper(strings.TrimSpace(columnType)) {
	case "DATETIME", "TIMESTAMP", "DATE":
		return true
	default:
		return false
	}
}

func (f *DataFactory) normalizeFieldConfig(fieldName, fieldType string, fieldConfig config.FieldConfig, typeParams map[string]int) config.FieldConfig {
	if fieldConfig.Type == "" {
		fieldConfig = config.NewFieldConfig(fieldType)
	}
	if fieldConfig.TypeParams == nil {
		fieldConfig.TypeParams = map[string]int{}
	}
	for key, value := range typeParams {
		if _, ok := fieldConfig.TypeParams[key]; !ok {
			fieldConfig.TypeParams[key] = value
		}
	}
	if fieldConfig.Length == nil {
		if length, ok := typeParams["length"]; ok {
			fieldConfig.Length = intPtr(length)
		}
	}
	if fieldConfig.ValuesWithWeights != nil && len(fieldConfig.WeightedValues) == 0 {
		fieldConfig.WeightedValues = make([]any, 0, len(fieldConfig.ValuesWithWeights))
		fieldConfig.WeightedWeights = make([]float64, 0, len(fieldConfig.ValuesWithWeights))
		for _, item := range fieldConfig.ValuesWithWeights {
			fieldConfig.WeightedValues = append(fieldConfig.WeightedValues, item.Value)
			fieldConfig.WeightedWeights = append(fieldConfig.WeightedWeights, item.Weight)
		}
	}
	if fieldConfig.LogTypes != nil && len(fieldConfig.LogTypeValues) == 0 {
		fieldConfig.LogTypeValues = make([]string, 0, len(fieldConfig.LogTypes))
		fieldConfig.LogTypeWeights = make([]float64, 0, len(fieldConfig.LogTypes))
		for _, item := range fieldConfig.LogTypes {
			fieldConfig.LogTypeValues = append(fieldConfig.LogTypeValues, item.Name)
			fieldConfig.LogTypeWeights = append(fieldConfig.LogTypeWeights, item.Weight)
		}
	}
	if isLogField(fieldName) && fieldConfig.LogType == "" && len(fieldConfig.LogTypeValues) == 0 {
		fieldConfig.LogType = "nginx_access"
	}
	f.fieldConfigs[fieldName] = fieldConfig
	return fieldConfig
}

func (f *DataFactory) generateInt(fieldName string, fieldConfig config.FieldConfig) any {
	if f.shouldBeNull(fieldConfig) {
		return nil
	}
	if len(fieldConfig.Range) == 2 {
		minValue := int(math.Round(fieldConfig.Range[0]))
		maxValue := int(math.Round(fieldConfig.Range[1]))
		return randInt(f.rng, minValue, maxValue)
	}
	return int(f.sequenceOffset) + f.nextCounter(fieldName)
}

func (f *DataFactory) generateDecimal(fieldConfig config.FieldConfig) any {
	if f.shouldBeNull(fieldConfig) {
		return nil
	}

	value := f.rng.Float64() * 1000000
	if len(fieldConfig.Range) == 2 {
		minValue := fieldConfig.Range[0]
		maxValue := fieldConfig.Range[1]
		value = minValue + f.rng.Float64()*(maxValue-minValue)
	}

	scale := 2
	if v, ok := fieldConfig.TypeParams["scale"]; ok {
		scale = v
	}
	return strconv.FormatFloat(value, 'f', scale, 64)
}

func (f *DataFactory) generateString(fieldName string, fieldConfig config.FieldConfig, length int, row map[string]any) any {
	if f.shouldBeNull(fieldConfig) {
		return nil
	}
	if value, ok := f.generateReusableID(fieldName, fieldConfig, row); ok {
		return value
	}
	if value, ok := f.generateLargeJSON(fieldName, fieldConfig, row); ok {
		return value
	}
	if value, ok := f.generateLargeText(fieldName, fieldConfig, row); ok {
		return value
	}

	targetLength := length
	if targetLength == 0 {
		if fieldConfig.Length != nil {
			targetLength = *fieldConfig.Length
		} else {
			targetLength = 32
		}
	}

	if len(fieldConfig.WeightedValues) > 0 {
		return chooseWeighted(f.rng, fieldConfig.WeightedValues, fieldConfig.WeightedWeights)
	}
	if fieldConfig.LowCardinality && len(fieldConfig.Values) > 0 {
		return fieldConfig.Values[f.rng.Intn(len(fieldConfig.Values))]
	}

	charPool := []rune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")
	if fieldConfig.LowCardinality {
		charPool = []rune("abcdefghijklmnopqrst0123456789")
	}

	builder := strings.Builder{}
	for builder.Len() < targetLength {
		if fieldConfig.ChineseRatio > 0 && f.rng.Float64() < fieldConfig.ChineseRatio {
			if f.rng.Float64() < 0.3 {
				builder.WriteString(randomChoice(f.rng, chineseWords))
			} else {
				builder.WriteRune(randomChoice(f.rng, chineseChars))
			}
			continue
		}
		builder.WriteRune(randomChoice(f.rng, charPool))
	}

	result := []rune(builder.String())
	if len(result) > targetLength {
		result = result[:targetLength]
	}
	return string(result)
}

func (f *DataFactory) generateReusableID(fieldName string, fieldConfig config.FieldConfig, row map[string]any) (string, bool) {
	reuse := fieldConfig.IDReuse
	if reuse == nil || !reuse.Enabled || reuse.PoolSize <= 0 {
		return "", false
	}
	if value, ok := f.generateTraceGroupID(fieldName, *reuse, row); ok {
		return value, true
	}
	if value, ok := f.generateRepeatDistributionID(fieldName, *reuse, row); ok {
		return value, true
	}
	if f.rng.Float64() < reuse.ReuseRatio {
		if windowKey, ok := f.reusableIDWindowKey(*reuse, row); ok {
			poolIdx := f.reusableIDPoolIndex(*reuse)
			idIndex := windowKey*int64(reuse.PoolSize) + poolIdx
			setIDIndex(row, fieldName, poolIdx)
			return formatReusableID(fieldName, idIndex, reuse.Format), true
		}
		if len(reuse.PoolValues) > 0 {
			selected := chooseWeighted(f.rng, weightedValues(reuse.PoolValues), reuse.PoolWeights)
			setIDIndex(row, fieldName, stableInt64(fmt.Sprintf("%v", selected)))
			return fmt.Sprintf("%v", selected), true
		}
		idIndex := f.reusableIDPoolIndex(*reuse)
		setIDIndex(row, fieldName, idIndex)
		return formatReusableID(fieldName, idIndex, reuse.Format), true
	}
	sequence := f.sequenceOffset + int64(f.nextCounter(fieldName))
	idIndex := sequence + int64(reuse.PoolSize)
	setIDIndex(row, fieldName, idIndex)
	return formatReusableID(fieldName, idIndex, reuse.Format), true
}

func setIDIndex(row map[string]any, fieldName string, idIndex int64) {
	if row != nil {
		row[IDIndexMetadataKey(fieldName)] = idIndex
	}
}

func rowIDIndex(row map[string]any, fieldName string) (int64, bool) {
	if row == nil {
		return 0, false
	}
	value, ok := row[IDIndexMetadataKey(fieldName)]
	if !ok {
		return 0, false
	}
	switch typed := value.(type) {
	case int64:
		return typed, true
	case int:
		return int64(typed), true
	default:
		return 0, false
	}
}

func (f *DataFactory) generateRepeatDistributionID(fieldName string, reuse config.IDReuseConfig, row map[string]any) (string, bool) {
	distribution := reuse.RepeatDist
	if distribution == nil || !distribution.Enabled || len(distribution.Buckets) == 0 {
		return "", false
	}
	sequence := f.sequenceOffset + int64(f.nextCounter(fieldName)) - 1
	if sequence < 0 {
		sequence = 0
	}
	if value, ok := f.generateWindowedRepeatDistributionID(fieldName, reuse, *distribution, row, sequence); ok {
		return value, true
	}
	windowKey := int64(0)
	if key, ok := f.reusableIDWindowKey(reuse, row); ok {
		windowKey = key
	}
	plan := buildRepeatDistributionPlan(*distribution)
	if plan.TotalRows <= 0 || plan.TotalGroups <= 0 {
		return "", false
	}
	cycleIndex := sequence / plan.TotalRows
	position := sequence % plan.TotalRows
	groupBase := int64(0)
	for _, segment := range plan.Segments {
		if position >= segment.RowStart && position < segment.RowEnd {
			rowInSegment := position - segment.RowStart
			groupInSegment := rowInSegment % segment.Groups
			baseIDIndex := cycleIndex*plan.TotalGroups + groupBase + groupInSegment
			fullIDIndex := windowKey*1_000_000_000_000 + baseIDIndex
			setIDIndex(row, fieldName, baseIDIndex)
			return formatReusableID(fieldName, fullIDIndex, reuse.Format), true
		}
		groupBase += segment.Groups
	}
	return "", false
}

func (f *DataFactory) generateWindowedRepeatDistributionID(fieldName string, reuse config.IDReuseConfig, distribution config.IDRepeatDistributionConfig, row map[string]any, sequence int64) (string, bool) {
	window, ok := f.reusableIDWindowContext(reuse, row)
	if !ok {
		return "", false
	}
	rowsInWindow := f.estimatedRowsInDuration(window.SpanNanos)
	if rowsInWindow <= 0 {
		return "", false
	}
	plan := buildWindowedRepeatDistributionPlan(distribution, rowsInWindow)
	if plan.TotalGroups <= 0 || plan.TotalSlots <= 0 {
		return "", false
	}
	ordinal := window.Ordinal(rowsInWindow)
	if ordinal < 0 {
		ordinal = sequence % rowsInWindow
	}
	groupBase := int64(0)
	slotStart := int64(0)
	phase := ordinal % plan.TotalSlots
	round := ordinal / plan.TotalSlots
	for _, segment := range plan.Segments {
		if phase >= slotStart && phase < slotStart+segment.Slots {
			slotOffset := phase - slotStart
			bucketOccurrence := round*segment.Slots + slotOffset
			groupInSegment := bucketOccurrence % segment.Groups
			baseIDIndex := groupBase + groupInSegment
			fullIDIndex := window.Key*1_000_000_000_000 + baseIDIndex
			setIDIndex(row, fieldName, baseIDIndex)
			return formatReusableID(fieldName, fullIDIndex, reuse.Format), true
		}
		slotStart += segment.Slots
		groupBase += segment.Groups
	}
	return "", false
}

type reusableIDWindow struct {
	Key         int64
	SpanNanos   int64
	OffsetNanos int64
}

func (w reusableIDWindow) Ordinal(rowsInWindow int64) int64 {
	if w.SpanNanos <= 0 || rowsInWindow <= 0 {
		return -1
	}
	offset := w.OffsetNanos % w.SpanNanos
	if offset < 0 {
		offset = 0
	}
	ordinal := int64(float64(offset) / float64(w.SpanNanos) * float64(rowsInWindow))
	if ordinal >= rowsInWindow {
		ordinal = rowsInWindow - 1
	}
	return ordinal
}

func (f *DataFactory) generateTraceGroupID(fieldName string, reuse config.IDReuseConfig, row map[string]any) (string, bool) {
	group := reuse.TraceGroup
	if group == nil || !group.Enabled || len(group.Buckets) == 0 {
		return "", false
	}
	sourceField := strings.TrimSpace(group.SourceField)
	if sourceField == "" {
		sourceField = "trace_id"
	}
	sourceIndex, ok := rowIDIndex(row, sourceField)
	if !ok {
		if sourceValue, exists := row[sourceField]; exists && sourceValue != nil {
			sourceIndex = stableInt64(fmt.Sprintf("%v", sourceValue))
		} else {
			return "", false
		}
	}
	if sourceIndex < 0 {
		sourceIndex = -sourceIndex
	}
	plan := f.buildTraceGroupPlan(*group)
	if plan.TotalSources <= 0 || plan.TotalGroups <= 0 {
		return "", false
	}
	position := sourceIndex % plan.TotalSources
	groupBase := int64(0)
	for _, segment := range plan.Segments {
		if position >= segment.SourceStart && position < segment.SourceEnd {
			sourceInSegment := position - segment.SourceStart
			groupInSegment := sourceInSegment / segment.TracesPerID
			windowKey := f.traceGroupWindowKey(*group, segment.Bucket, row)
			idIndex := windowKey*1_000_000_000_000 + groupBase + groupInSegment
			setIDIndex(row, fieldName, idIndex)
			format := group.Format
			if format == "" {
				format = reuse.Format
			}
			return formatReusableID(fieldName, idIndex, format), true
		}
		groupBase += segment.Groups
	}
	return "", false
}

func (f *DataFactory) traceGroupWindowKey(group config.IDTraceGroupConfig, bucket config.IDTraceGroupBucket, row map[string]any) int64 {
	if row == nil || bucket.DurationNanos <= 0 {
		return 0
	}
	timeField := strings.TrimSpace(group.TimeField)
	if timeField == "" {
		timeField = "event_time"
	}
	rawTime, ok := row[timeField]
	if !ok || rawTime == nil {
		return 0
	}
	eventTime, err := parseGeneratedTime(rawTime)
	if err != nil {
		return 0
	}
	offset := eventTime.Sub(f.idTimeSpanEpoch())
	if offset < 0 {
		offset = 0
	}
	return int64(offset) / bucket.DurationNanos
}

type traceGroupSegment struct {
	SourceStart int64
	SourceEnd   int64
	Groups      int64
	TracesPerID int64
	Bucket      config.IDTraceGroupBucket
}

type traceGroupPlan struct {
	Segments     []traceGroupSegment
	TotalSources int64
	TotalGroups  int64
}

func (f *DataFactory) buildTraceGroupPlan(group config.IDTraceGroupConfig) traceGroupPlan {
	if effectiveCycleSources := f.effectiveTraceGroupCycleSources(group); effectiveCycleSources > 0 {
		group.CycleSources = effectiveCycleSources
	}
	return buildTraceGroupPlan(group)
}

func (f *DataFactory) effectiveTraceGroupCycleSources(group config.IDTraceGroupConfig) int64 {
	sourceField := strings.TrimSpace(group.SourceField)
	if sourceField == "" {
		sourceField = "trace_id"
	}
	sourceConfig, ok := f.fieldConfigs[sourceField]
	if !ok || sourceConfig.IDReuse == nil || sourceConfig.IDReuse.RepeatDist == nil {
		return 0
	}
	spanNanos := int64(0)
	if activeHours := sourceConfig.IDReuse.ActiveHours; activeHours != nil && activeHours.Enabled && activeHours.Count > 0 {
		spanNanos = activeHours.Count * int64(time.Hour)
	} else if span := sourceConfig.IDReuse.TimeSpan; span != nil && span.Enabled && span.MinNanos > 0 {
		spanNanos = span.MinNanos
		if span.MaxNanos > span.MinNanos {
			spanNanos = (span.MinNanos + span.MaxNanos) / 2
		}
	}
	rowsInSourceWindow := f.estimatedRowsInDuration(spanNanos)
	if rowsInSourceWindow <= 0 {
		return 0
	}
	sourcePlan := buildWindowedRepeatDistributionPlan(*sourceConfig.IDReuse.RepeatDist, rowsInSourceWindow)
	if sourcePlan.TotalGroups <= 0 {
		return 0
	}
	if group.CycleSources > 0 && group.CycleSources < sourcePlan.TotalGroups {
		return group.CycleSources
	}
	return sourcePlan.TotalGroups
}

func buildTraceGroupPlan(group config.IDTraceGroupConfig) traceGroupPlan {
	totalWeight := 0.0
	for _, bucket := range group.Buckets {
		if bucket.TracesPerID > 0 && bucket.Weight > 0 {
			totalWeight += bucket.Weight
		}
	}
	if totalWeight <= 0 {
		return traceGroupPlan{}
	}
	cycleSources := group.CycleSources
	if cycleSources <= 0 {
		cycleSources = defaultFactoryTraceGroupCycleSources(group.Buckets)
	}
	if cycleSources <= 0 {
		return traceGroupPlan{}
	}
	plan := traceGroupPlan{Segments: make([]traceGroupSegment, 0, len(group.Buckets))}
	sourceStart := int64(0)
	totalGroups := int64(0)
	for _, bucket := range group.Buckets {
		if bucket.TracesPerID <= 0 || bucket.Weight <= 0 {
			continue
		}
		targetSources := int64(math.Round(float64(cycleSources) * bucket.Weight / totalWeight))
		groups := targetSources / bucket.TracesPerID
		if groups <= 0 {
			groups = 1
		}
		sources := groups * bucket.TracesPerID
		plan.Segments = append(plan.Segments, traceGroupSegment{
			SourceStart: sourceStart,
			SourceEnd:   sourceStart + sources,
			Groups:      groups,
			TracesPerID: bucket.TracesPerID,
			Bucket:      bucket,
		})
		sourceStart += sources
		totalGroups += groups
	}
	plan.TotalSources = sourceStart
	plan.TotalGroups = totalGroups
	return plan
}

func defaultFactoryTraceGroupCycleSources(buckets []config.IDTraceGroupBucket) int64 {
	maxCount := int64(0)
	for _, bucket := range buckets {
		if bucket.TracesPerID > maxCount {
			maxCount = bucket.TracesPerID
		}
	}
	if maxCount <= 0 {
		return 0
	}
	return maxCount * 100
}

type repeatDistributionSegment struct {
	RowStart int64
	RowEnd   int64
	Groups   int64
	Count    int64
}

type repeatDistributionPlan struct {
	Segments    []repeatDistributionSegment
	TotalRows   int64
	TotalGroups int64
}

type windowedRepeatDistributionSegment struct {
	Groups int64
	Count  int64
	Slots  int64
}

type windowedRepeatDistributionPlan struct {
	Segments    []windowedRepeatDistributionSegment
	TotalGroups int64
	TotalSlots  int64
}

func buildWindowedRepeatDistributionPlan(distribution config.IDRepeatDistributionConfig, rowsInWindow int64) windowedRepeatDistributionPlan {
	totalWeight := 0.0
	for _, bucket := range distribution.Buckets {
		if bucket.Count > 0 && bucket.Weight > 0 {
			totalWeight += bucket.Weight
		}
	}
	if totalWeight <= 0 || rowsInWindow <= 0 {
		return windowedRepeatDistributionPlan{}
	}
	const scheduleSlots = int64(10000)
	plan := windowedRepeatDistributionPlan{Segments: make([]windowedRepeatDistributionSegment, 0, len(distribution.Buckets))}
	totalGroups := int64(0)
	totalSlots := int64(0)
	for _, bucket := range distribution.Buckets {
		if bucket.Count <= 0 || bucket.Weight <= 0 {
			continue
		}
		targetRows := int64(math.Round(float64(rowsInWindow) * bucket.Weight / totalWeight))
		groups := targetRows / bucket.Count
		if groups <= 0 {
			groups = 1
		}
		slots := int64(math.Round(float64(scheduleSlots) * bucket.Weight / totalWeight))
		if slots <= 0 {
			slots = 1
		}
		plan.Segments = append(plan.Segments, windowedRepeatDistributionSegment{
			Groups: groups,
			Count:  bucket.Count,
			Slots:  slots,
		})
		totalGroups += groups
		totalSlots += slots
	}
	plan.TotalGroups = totalGroups
	plan.TotalSlots = totalSlots
	return plan
}

func buildRepeatDistributionPlan(distribution config.IDRepeatDistributionConfig) repeatDistributionPlan {
	totalWeight := 0.0
	for _, bucket := range distribution.Buckets {
		if bucket.Count > 0 && bucket.Weight > 0 {
			totalWeight += bucket.Weight
		}
	}
	if totalWeight <= 0 {
		return repeatDistributionPlan{}
	}
	cycleRows := distribution.CycleRows
	if cycleRows <= 0 {
		cycleRows = defaultFactoryRepeatCycleRows(distribution.Buckets)
	}
	if cycleRows <= 0 {
		return repeatDistributionPlan{}
	}
	plan := repeatDistributionPlan{Segments: make([]repeatDistributionSegment, 0, len(distribution.Buckets))}
	rowStart := int64(0)
	totalGroups := int64(0)
	for _, bucket := range distribution.Buckets {
		if bucket.Count <= 0 || bucket.Weight <= 0 {
			continue
		}
		targetRows := int64(math.Round(float64(cycleRows) * bucket.Weight / totalWeight))
		groups := targetRows / bucket.Count
		if groups <= 0 {
			groups = 1
		}
		rows := groups * bucket.Count
		plan.Segments = append(plan.Segments, repeatDistributionSegment{
			RowStart: rowStart,
			RowEnd:   rowStart + rows,
			Groups:   groups,
			Count:    bucket.Count,
		})
		rowStart += rows
		totalGroups += groups
	}
	plan.TotalRows = rowStart
	plan.TotalGroups = totalGroups
	return plan
}

func defaultFactoryRepeatCycleRows(buckets []config.IDRepeatBucket) int64 {
	maxCount := int64(0)
	for _, bucket := range buckets {
		if bucket.Count > maxCount {
			maxCount = bucket.Count
		}
	}
	if maxCount <= 0 {
		return 0
	}
	return maxCount * 10
}

func (f *DataFactory) reusableIDWindowKey(reuse config.IDReuseConfig, row map[string]any) (int64, bool) {
	window, ok := f.reusableIDWindowContext(reuse, row)
	if !ok {
		return 0, false
	}
	return window.Key, true
}

func (f *DataFactory) reusableIDWindowContext(reuse config.IDReuseConfig, row map[string]any) (reusableIDWindow, bool) {
	if window, ok := f.reusableIDActiveHoursWindowContext(reuse, row); ok {
		return window, true
	}
	span := reuse.TimeSpan
	if span == nil || !span.Enabled || row == nil || span.MinNanos <= 0 || span.MaxNanos <= 0 {
		return reusableIDWindow{}, false
	}
	rawTime, ok := row[span.TimeField]
	if !ok || rawTime == nil {
		return reusableIDWindow{}, false
	}
	eventTime, err := parseGeneratedTime(rawTime)
	if err != nil {
		return reusableIDWindow{}, false
	}
	epoch := f.idTimeSpanEpoch()
	offset := eventTime.Sub(epoch)
	if offset < 0 {
		offset = 0
	}
	spanNanos := span.MinNanos
	if span.MaxNanos > span.MinNanos {
		spanNanos = (span.MinNanos + span.MaxNanos) / 2
	}
	if spanNanos <= 0 {
		return reusableIDWindow{}, false
	}
	return reusableIDWindow{
		Key:         int64(offset) / spanNanos,
		SpanNanos:   spanNanos,
		OffsetNanos: int64(offset),
	}, true
}

func (f *DataFactory) reusableIDActiveHoursWindowContext(reuse config.IDReuseConfig, row map[string]any) (reusableIDWindow, bool) {
	activeHours := reuse.ActiveHours
	if activeHours == nil || !activeHours.Enabled || row == nil || activeHours.Count <= 0 || activeHours.CycleHours <= 0 {
		return reusableIDWindow{}, false
	}
	timeField := strings.TrimSpace(activeHours.TimeField)
	if timeField == "" {
		timeField = "event_time"
	}
	rawTime, ok := row[timeField]
	if !ok || rawTime == nil {
		return reusableIDWindow{}, false
	}
	eventTime, err := parseGeneratedTime(rawTime)
	if err != nil {
		return reusableIDWindow{}, false
	}
	epoch := f.idTimeSpanEpoch()
	offset := eventTime.Sub(epoch)
	if offset < 0 {
		offset = 0
	}
	count := activeHours.Count
	cycleHours := activeHours.CycleHours
	if cycleHours < count {
		cycleHours = count
	}
	const hourNanos = int64(time.Hour)
	absoluteHour := int64(offset) / hourNanos
	hourOffset := int64(offset) % hourNanos
	cycleIndex := absoluteHour / cycleHours
	localHour := absoluteHour % cycleHours
	rank := activeHourPermutationRank(localHour, cycleHours)
	groupInCycle := rank / count
	slotInGroup := rank % count
	groupsPerCycle := (cycleHours + count - 1) / count
	key := cycleIndex*groupsPerCycle + groupInCycle
	return reusableIDWindow{
		Key:         key,
		SpanNanos:   count * hourNanos,
		OffsetNanos: slotInGroup*hourNanos + hourOffset,
	}, true
}

func activeHourPermutationRank(hour, modulus int64) int64 {
	if modulus <= 1 {
		return 0
	}
	multiplier := int64(1103515245) % modulus
	if multiplier <= 0 {
		multiplier = 1
	}
	for gcdInt64(multiplier, modulus) != 1 {
		multiplier++
		if multiplier >= modulus {
			multiplier = 1
		}
	}
	offset := stableInt64("active_hours_permutation") % modulus
	if offset < 0 {
		offset += modulus
	}
	return (hour*multiplier + offset) % modulus
}

func gcdInt64(a, b int64) int64 {
	if a < 0 {
		a = -a
	}
	if b < 0 {
		b = -b
	}
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

func (f *DataFactory) estimatedRowsInDuration(durationNanos int64) int64 {
	if durationNanos <= 0 {
		return 0
	}
	totalRows := int64(f.config.Rows)
	if f.timestampRows > 0 {
		totalRows = f.timestampRows
	}
	totalDuration := f.configuredDatetimeDuration()
	if totalRows <= 0 || totalDuration <= 0 {
		return 0
	}
	rows := int64(math.Round(float64(totalRows) * float64(durationNanos) / float64(totalDuration)))
	if rows <= 0 {
		rows = 1
	}
	return rows
}

func (f *DataFactory) configuredDatetimeDuration() int64 {
	dateRange := f.config.DatetimeRange
	if len(f.partitionDateRange) == 2 {
		dateRange = f.partitionDateRange
	}
	if len(dateRange) == 2 {
		start, startErr := parseDatetimeRangeBoundary(dateRange[0], false)
		end, endErr := parseDatetimeRangeBoundary(dateRange[1], true)
		if startErr == nil && endErr == nil && end.After(start) {
			return int64(end.Sub(start))
		}
	}
	return int64(24 * time.Hour)
}

func (f *DataFactory) idTimeSpanEpoch() time.Time {
	if len(f.config.DatetimeRange) == 2 {
		if start, err := parseDatetimeRangeBoundary(f.config.DatetimeRange[0], false); err == nil {
			return start
		}
	}
	return time.Unix(0, 0).UTC()
}

func parseGeneratedTime(value any) (time.Time, error) {
	switch typed := value.(type) {
	case time.Time:
		return typed, nil
	case string:
		return parseDatetimeRangeBoundary(typed, false)
	default:
		return time.Time{}, fmt.Errorf("unsupported time value %T", value)
	}
}

func stableInt64(text string) int64 {
	sum := sha256.Sum256([]byte(text))
	var value int64
	for idx := 0; idx < 8; idx++ {
		value = (value << 8) | int64(sum[idx])
	}
	if value < 0 {
		return -value
	}
	return value
}

func (f *DataFactory) generateLargeJSON(fieldName string, fieldConfig config.FieldConfig, row map[string]any) (string, bool) {
	largeJSON := fieldConfig.LargeJSON
	if largeJSON == nil || !largeJSON.Enabled || len(largeJSON.SizeBuckets) == 0 {
		return "", false
	}
	bucket := chooseSizeBucket(f.rng, largeJSON.SizeBuckets)
	targetSize := bucket.MinBytes
	if bucket.MaxBytes > bucket.MinBytes {
		targetSize += f.rng.Intn(bucket.MaxBytes - bucket.MinBytes + 1)
	}
	if targetSize < 2 {
		targetSize = 2
	}
	if strings.EqualFold(largeJSON.Template, "harness_agent_json") {
		return buildSizedHarnessAgentJSON(f.rng, targetSize), true
	}
	switch strings.ToLower(strings.TrimSpace(largeJSON.Template)) {
	case "codex_agent_request":
		return buildSizedCodexAgentRequestJSON(f.rng, targetSize, row), true
	case "codex_agent_response":
		return buildSizedCodexAgentResponseJSON(f.rng, targetSize, row), true
	}
	return buildLargeAgentJSON(f.rng, fieldName, largeJSON.Template, targetSize), true
}

func (f *DataFactory) generateLargeText(fieldName string, fieldConfig config.FieldConfig, row map[string]any) (string, bool) {
	largeText := fieldConfig.LargeText
	if largeText == nil || !largeText.Enabled || len(largeText.SizeBuckets) == 0 {
		return "", false
	}
	bucket := chooseSizeBucket(f.rng, largeText.SizeBuckets)
	targetSize := bucket.MinBytes
	if bucket.MaxBytes > bucket.MinBytes {
		targetSize += f.rng.Intn(bucket.MaxBytes - bucket.MinBytes + 1)
	}
	if targetSize <= 0 {
		targetSize = 1024
	}
	return buildLargeAgentText(f.rng, fieldName, largeText.Template, targetSize, row), true
}

func buildLargeAgentText(rng *rand.Rand, fieldName, template string, targetSize int, row map[string]any) string {
	switch strings.ToLower(strings.TrimSpace(template)) {
	case "agent_trajectory_input":
		return buildAgentTrajectoryInputText(rng, targetSize, row)
	case "agent_trajectory_output":
		return buildAgentTrajectoryOutputText(rng, targetSize, row)
	}

	builder := strings.Builder{}
	builder.Grow(targetSize)
	context := newAgentTextContext(rng, row)
	agent := randomChoice(rng, []string{"pipeline-remediation-agent", "code-review-agent", "incident-summary-agent", "deploy-risk-agent"})
	for builder.Len() < targetSize {
		line := fmt.Sprintf(
			"%s INFO template=%s field=%s agent=%s trace_id=%s chat_id=%s observation_id=%s event=%s model=%s tool=%s status=%s latency_ms=%d tokens_in=%d tokens_out=%d message=\"%s\"\n",
			context.Timestamp,
			template,
			fieldName,
			agent,
			context.TraceID,
			context.ChatID,
			context.ObservationID,
			randomChoice(rng, []string{"agent_step", "llm_request", "llm_response", "tool_call", "tool_result", "retrieval", "guardrail_check"}),
			context.Model,
			context.Tool,
			context.Status,
			context.LatencyMS,
			context.InputTokens,
			context.OutputTokens,
			randomChoice(rng, []string{
				"analyzed failed CI pipeline and collected candidate remediation steps",
				"retrieved deployment logs and summarized probable root cause",
				"executed tool call and appended result to observation context",
				"validated guardrail policy before proposing production change",
				"generated final answer with rollback and verification commands",
			}),
		)
		remaining := targetSize - builder.Len()
		if len(line) > remaining {
			builder.WriteString(line[:remaining])
			break
		}
		builder.WriteString(line)
	}
	return builder.String()
}

func buildAgentTrajectoryInputText(rng *rand.Rand, targetSize int, row map[string]any) string {
	builder := strings.Builder{}
	builder.Grow(targetSize)
	context := newAgentTextContext(rng, row)
	instanceID := fmt.Sprintf("%s__issue_%d", randomChoice(rng, []string{"repo/api-service", "repo/web-console", "repo/worker", "repo/infra"}), randInt(rng, 1000, 99999))
	task := randomChoice(rng, harnessPrompts)
	for builder.Len() < targetSize {
		line := fmt.Sprintf(
			"%s INFO trajectory_step=%d role=user event=observation template=agent_trajectory_input instance_id=%q trace_id=%s chat_id=%s observation_id=%s tool=%s status=%s task=%q observation=%q context=%q tool_result=%q\n",
			context.Timestamp,
			context.SeqNo,
			instanceID,
			context.TraceID,
			context.ChatID,
			context.ObservationID,
			context.Tool,
			context.Status,
			task,
			randomChoice(rng, agentTrajectoryObservations),
			randomChoice(rng, agentTrajectoryContexts),
			randomChoice(rng, agentTrajectoryToolResults),
		)
		appendSizedLine(&builder, line, targetSize)
	}
	return builder.String()
}

func buildAgentTrajectoryOutputText(rng *rand.Rand, targetSize int, row map[string]any) string {
	builder := strings.Builder{}
	builder.Grow(targetSize)
	context := newAgentTextContext(rng, row)
	for builder.Len() < targetSize {
		action := randomChoice(rng, []string{"tool_call", "edit_file", "run_command", "search_logs", "retrieve_context", "final_answer", "retry_plan"})
		line := fmt.Sprintf(
			"%s INFO trajectory_step=%d role=assistant event=assistant_action template=agent_trajectory_output trace_id=%s chat_id=%s observation_id=%s model=%s action=%s status=%s latency_ms=%d input_tokens=%d output_tokens=%d thought=%q command=%q response=%q error=%q\n",
			context.Timestamp,
			context.SeqNo,
			context.TraceID,
			context.ChatID,
			context.ObservationID,
			context.Model,
			action,
			context.Status,
			context.LatencyMS,
			context.InputTokens,
			context.OutputTokens,
			randomChoice(rng, agentTrajectoryThoughts),
			randomChoice(rng, agentTrajectoryCommands),
			randomChoice(rng, harnessResponses),
			randomChoice(rng, []string{"-", "-", "-", "tool output timed out", "patch failed to apply cleanly", "test command returned non-zero exit"}),
		)
		appendSizedLine(&builder, line, targetSize)
	}
	return builder.String()
}

func buildSizedCodexAgentRequestJSON(rng *rand.Rand, targetSize int, row map[string]any) string {
	context := newAgentTextContext(rng, row)
	instruction := "You are Codex, a coding agent. Read the repository, edit files, run commands, and report verified results."
	userTask := randomChoice(rng, harnessPrompts)
	toolResult := randomChoice(rng, agentTrajectoryToolResults)
	payload := map[string]any{
		"object":         "response.create",
		"endpoint":       "/v1/responses",
		"template":       "codex_agent_request",
		"model":          context.Model,
		"trace_id":       context.TraceID,
		"chat_id":        context.ChatID,
		"observation_id": context.ObservationID,
		"created_at":     context.Timestamp,
		"instructions":   instruction,
		"input": []map[string]any{
			{
				"role":    "developer",
				"content": "Use rg for search, preserve user changes, apply focused patches, and run relevant tests.",
			},
			{
				"role":    "user",
				"content": userTask,
			},
			{
				"role": "tool",
				"name": context.Tool,
				"content": fmt.Sprintf(
					"observation=%q context=%q result=%q",
					randomChoice(rng, agentTrajectoryObservations),
					randomChoice(rng, agentTrajectoryContexts),
					toolResult,
				),
			},
		},
		"tools": []map[string]any{
			{"type": "function", "name": "shell.exec", "description": "Run a shell command in the workspace."},
			{"type": "function", "name": "apply_patch", "description": "Apply a focused patch to files."},
			{"type": "function", "name": "read_file", "description": "Read source files and logs."},
			{"type": "function", "name": "update_plan", "description": "Track multi-step engineering work."},
		},
		"tool_choice": "auto",
		"metadata": map[string]any{
			"workspace":     randomChoice(rng, []string{"repo/api-service", "repo/web-console", "repo/worker", "repo/infra"}),
			"branch":        fmt.Sprintf("codex/%s", randomLower(rng, 8)),
			"cwd":           "/workspace/project",
			"sandbox_mode":  randomChoice(rng, []string{"workspace-write", "danger-full-access", "read-only"}),
			"approval_mode": randomChoice(rng, []string{"never", "on-request", "on-failure"}),
			"seq_no":        context.SeqNo,
		},
		"reasoning": map[string]any{
			"effort": randomChoice(rng, []string{"minimal", "low", "medium", "high"}),
		},
		"store": false,
	}
	return padJSONPayload(rng, payload, "context", targetSize)
}

func buildSizedCodexAgentResponseJSON(rng *rand.Rand, targetSize int, row map[string]any) string {
	context := newAgentTextContext(rng, row)
	action := randomChoice(rng, []string{"tool_call", "edit_file", "run_command", "search_logs", "final_answer", "retry_plan"})
	output := []map[string]any{
		{
			"type":    "message",
			"role":    "assistant",
			"content": randomChoice(rng, agentTrajectoryThoughts),
		},
	}
	if action == "final_answer" {
		output = append(output, map[string]any{
			"type":    "message",
			"role":    "assistant",
			"content": randomChoice(rng, harnessResponses),
		})
	} else {
		output = append(output, map[string]any{
			"type": "tool_call",
			"name": context.Tool,
			"arguments": map[string]any{
				"cmd":           randomChoice(rng, agentTrajectoryCommands),
				"cwd":           "/workspace/project",
				"timeout_ms":    randInt(rng, 30000, 300000),
				"yield_time_ms": randInt(rng, 1000, 30000),
			},
		})
	}
	payload := map[string]any{
		"id":             fmt.Sprintf("resp_%s", randomLower(rng, 24)),
		"object":         "response",
		"template":       "codex_agent_response",
		"model":          context.Model,
		"trace_id":       context.TraceID,
		"chat_id":        context.ChatID,
		"observation_id": context.ObservationID,
		"created_at":     context.Timestamp,
		"status":         codexResponseStatus(context.Status),
		"output":         output,
		"usage": map[string]any{
			"input_tokens":        context.InputTokens,
			"output_tokens":       context.OutputTokens,
			"total_tokens":        context.InputTokens + context.OutputTokens,
			"cached_input_tokens": context.InputTokens / randInt(rng, 2, 10),
			"reasoning_tokens":    randInt(rng, 32, 8192),
		},
		"latency_ms": context.LatencyMS,
		"summary": map[string]any{
			"action":        action,
			"tool":          context.Tool,
			"patch_summary": randomChoice(rng, []string{"one file modified, tests rerun", "no code change required", "updated guard clause and docs", "retrieved logs and prepared next step"}),
			"test_summary":  randomChoice(rng, []string{"go test ./... passed", "targeted test still failing", "pytest collected 218 items, 1 failed", "not run because tool timed out"}),
			"error":         codexResponseError(context.Status),
		},
	}
	return padJSONPayload(rng, payload, "context", targetSize)
}

func codexResponseStatus(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "success":
		return "completed"
	case "retry":
		return "in_progress"
	case "failed", "timeout":
		return "failed"
	default:
		return status
	}
}

func codexResponseError(status string) any {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "failed":
		return map[string]any{"code": "tool_failed", "message": "tool command returned non-zero exit"}
	case "timeout":
		return map[string]any{"code": "tool_timeout", "message": "tool execution exceeded timeout"}
	default:
		return nil
	}
}

func padJSONPayload(rng *rand.Rand, payload map[string]any, fillerKey string, targetSize int) string {
	text := marshalLogJSON(payload)
	if len(text) >= targetSize {
		return text
	}
	fillerSize := targetSize - len(text) - len(fillerKey) - 8
	if fillerSize < 0 {
		fillerSize = 0
	}
	payload[fillerKey] = repeatedHarnessContext(rng, fillerSize)
	for {
		text = marshalLogJSON(payload)
		if len(text) >= targetSize {
			return text
		}
		existing, _ := payload[fillerKey].(string)
		payload[fillerKey] = existing + repeatedHarnessContext(rng, targetSize-len(text)+32)
	}
}

func appendSizedLine(builder *strings.Builder, line string, targetSize int) {
	remaining := targetSize - builder.Len()
	if remaining <= 0 {
		return
	}
	if len(line) > remaining {
		builder.WriteString(line[:remaining])
		return
	}
	builder.WriteString(line)
}

type agentTextContext struct {
	Timestamp     string
	TraceID       string
	ChatID        string
	ObservationID string
	SeqNo         int
	Model         string
	Tool          string
	Status        string
	LatencyMS     int
	InputTokens   int
	OutputTokens  int
}

func newAgentTextContext(rng *rand.Rand, row map[string]any) agentTextContext {
	return agentTextContext{
		Timestamp:     agentTextTimestamp(row),
		TraceID:       rowStringOrDefault(row, "trace_id", randomHex(rng, 32)),
		ChatID:        rowStringOrDefault(row, "chat_id", fmt.Sprintf("chat_%d", randInt(rng, 1, 500000))),
		ObservationID: rowStringOrDefault(row, "observation_id", formatReusableID("observation_id", int64(randInt(rng, 1, 100000000)), "uuid")),
		SeqNo:         rowIntOrDefault(row, "seq_no", randInt(rng, 1, 80)),
		Model:         rowStringOrDefault(row, "model", randomChoice(rng, []string{"gpt-4o", "gpt-4.1", "claude-3-5-sonnet", "llama-3.1-70b"})),
		Tool:          rowStringOrDefault(row, "tool_name", randomChoice(rng, []string{"github.read_file", "github.search_code", "shell.exec", "jira.get_issue", "k8s.get_pods", "logs.search", "vector.retrieve"})),
		Status:        rowStringOrDefault(row, "status", randomChoice(rng, []string{"success", "success", "retry", "failed", "timeout"})),
		LatencyMS:     rowIntOrDefault(row, "latency_ms", randInt(rng, 80, 120000)),
		InputTokens:   rowIntOrDefault(row, "input_tokens", randInt(rng, 1000, 180000)),
		OutputTokens:  rowIntOrDefault(row, "output_tokens", randInt(rng, 256, 64000)),
	}
}

func agentTextTimestamp(row map[string]any) string {
	if row != nil {
		if raw, ok := row["event_time"]; ok && raw != nil {
			if eventTime, err := parseGeneratedTime(raw); err == nil {
				return eventTime.UTC().Format("2006-01-02T15:04:05.000000Z")
			}
			return fmt.Sprintf("%v", raw)
		}
	}
	return time.Now().UTC().Format("2006-01-02T15:04:05.000000Z")
}

func rowStringOrDefault(row map[string]any, key string, fallback string) string {
	if row == nil {
		return fallback
	}
	value, ok := row[key]
	if !ok || value == nil {
		return fallback
	}
	text := fmt.Sprintf("%v", value)
	if strings.TrimSpace(text) == "" {
		return fallback
	}
	return text
}

func rowIntOrDefault(row map[string]any, key string, fallback int) int {
	if row == nil {
		return fallback
	}
	value, ok := row[key]
	if !ok || value == nil {
		return fallback
	}
	switch typed := value.(type) {
	case int:
		return typed
	case int64:
		return int(typed)
	case float64:
		return int(typed)
	case string:
		parsed, err := strconv.Atoi(typed)
		if err == nil {
			return parsed
		}
	}
	return fallback
}

var agentTrajectoryObservations = []string{
	"Repository checkout completed and the failing test target is visible in the workspace.",
	"Build log shows dependency resolution timeout after the deployment stage started.",
	"Kubernetes event stream reports readiness probe failures for the newly rolled pod.",
	"Search results found prior incidents with the same stack trace and service owner.",
	"Source file contains a nil pointer risk when the configuration payload is empty.",
	"Jira issue includes customer impact notes and rollback approval requirements.",
}

var agentTrajectoryContexts = []string{
	"previous_step=tool_call next_expected=reasoning_and_action retry_count=0",
	"previous_step=observation source=shell.exec artifact=stderr severity=warning",
	"previous_step=retrieval source=vector.retrieve matched_runbook=deployment_rollback",
	"previous_step=tool_result source=github.read_file file=src/service/config.go",
	"previous_step=logs.search namespace=prod service=checkout-api window=15m",
}

var agentTrajectoryToolResults = []string{
	"exit_code=0 stdout='tests collected 218 items, 1 failed in checkout integration'",
	"stderr='panic: nil pointer dereference in config loader at line 184'",
	"diff_summary='one file modified, two assertions updated, no generated files changed'",
	"json='{ \"pod\": \"checkout-api-7f9\", \"ready\": false, \"restart_count\": 3 }'",
	"patch_context='added guard clause and preserved existing retry semantics'",
}

var agentTrajectoryThoughts = []string{
	"The failure is likely caused by a missing configuration guard rather than the deployment platform.",
	"The retrieved runbook suggests validating readiness probe timing before editing manifests.",
	"The next action should inspect the source file referenced by the stack trace.",
	"The tool result is incomplete, so the agent should retry with a narrower log query.",
	"The patch should be minimal and followed by the failing test command.",
}

var agentTrajectoryCommands = []string{
	"github.read_file(path='src/service/config.go')",
	"shell.exec(command='go test ./service/...')",
	"logs.search(service='checkout-api', query='panic nil pointer', window='15m')",
	"k8s.get_pods(namespace='prod', selector='app=checkout-api')",
	"vector.retrieve(query='deployment readiness probe rollback runbook')",
}

func buildSizedHarnessAgentJSON(rng *rand.Rand, targetSize int) string {
	payload := generateHarnessAgentPayload(rng, time.Now())
	payload["messages"] = []map[string]any{
		{"role": "user", "content": randomChoice(rng, harnessPrompts)},
		{"role": "assistant", "content": randomChoice(rng, harnessResponses)},
	}
	payload["spans"] = []map[string]any{
		{"name": "planner", "duration_ms": randInt(rng, 20, 3000), "status": "success"},
		{"name": "tool_executor", "duration_ms": randInt(rng, 20, 30000), "status": "success"},
		{"name": "summarizer", "duration_ms": randInt(rng, 20, 8000), "status": "success"},
	}
	text := marshalLogJSON(payload)
	if len(text) >= targetSize {
		return text
	}
	fillerSize := targetSize - len(text) - len(`,"context":""`)
	if fillerSize < 0 {
		fillerSize = 0
	}
	payload["context"] = repeatedHarnessContext(rng, fillerSize)
	return marshalLogJSON(payload)
}

func repeatedHarnessContext(rng *rand.Rand, targetSize int) string {
	phrases := []string{
		"agent observation captured tool call inputs and outputs ",
		"pipeline remediation context includes build logs and deployment events ",
		"llm reasoning used retrieved documents and prior incident summaries ",
		"trace span contains model latency token usage and cost details ",
	}
	builder := strings.Builder{}
	builder.Grow(targetSize)
	for builder.Len() < targetSize {
		remaining := targetSize - builder.Len()
		phrase := randomChoice(rng, phrases)
		if len(phrase) > remaining {
			builder.WriteString(phrase[:remaining])
			break
		}
		builder.WriteString(phrase)
	}
	return builder.String()
}

func chooseSizeBucket(rng *rand.Rand, buckets []config.SizeBucket) config.SizeBucket {
	total := 0.0
	for _, bucket := range buckets {
		total += bucket.Weight
	}
	if total <= 0 {
		return buckets[0]
	}
	threshold := rng.Float64() * total
	sum := 0.0
	for _, bucket := range buckets {
		sum += bucket.Weight
		if threshold <= sum {
			return bucket
		}
	}
	return buckets[len(buckets)-1]
}

func buildLargeAgentJSON(rng *rand.Rand, fieldName, template string, targetSize int) string {
	prefix := fmt.Sprintf(
		`{"schema":"%s","field":"%s","request_id":"%s","instruction":"%s","metadata":{"tenant":"tenant_%d","region":"%s","risk_score":%.4f},"content":"`,
		template,
		fieldName,
		randomHex(rng, 32),
		randomChoice(rng, []string{
			"Summarize the deployment failure and propose remediation steps",
			"Analyze pipeline logs and identify the root cause",
			"Generate a rollout plan with rollback instructions",
			"Inspect tool results and produce an incident timeline",
		}),
		randInt(rng, 1, 5000),
		randomChoice(rng, []string{"us-east-1", "us-west-2", "eu-west-1", "ap-southeast-1"}),
		rng.Float64(),
	)
	suffix := `"}`
	contentSize := targetSize - len(prefix) - len(suffix)
	if contentSize < 0 {
		contentSize = 0
	}
	builder := strings.Builder{}
	builder.Grow(targetSize)
	builder.WriteString(prefix)
	appendLargeJSONContent(&builder, rng, contentSize)
	builder.WriteString(suffix)
	return builder.String()
}

func appendLargeJSONContent(builder *strings.Builder, rng *rand.Rand, targetSize int) {
	phrases := []string{
		"agent step completed successfully ",
		"tool_call github.read_file returned source context ",
		"llm_response contains remediation details ",
		"pipeline stage failed because dependency resolution timed out ",
		"retrieval matched previous incident and deployment notes ",
		"guardrail_check passed for production environment ",
	}
	written := 0
	for written < targetSize {
		remaining := targetSize - written
		phrase := randomChoice(rng, phrases)
		if len(phrase) > remaining {
			builder.WriteString(phrase[:remaining])
			return
		}
		builder.WriteString(phrase)
		written += len(phrase)
	}
}

func weightedValues(values []config.WeightedValue) []any {
	result := make([]any, 0, len(values))
	for _, item := range values {
		result = append(result, item.Value)
	}
	return result
}

func (f *DataFactory) reusableIDPoolIndex(reuse config.IDReuseConfig) int64 {
	poolSize := reuse.PoolSize
	hotSize := int(math.Ceil(float64(poolSize) * reuse.HotRatio))
	if hotSize < 1 {
		hotSize = 1
	}
	if hotSize > poolSize {
		hotSize = poolSize
	}

	switch strings.ToLower(reuse.Distribution) {
	case "uniform":
		return int64(f.rng.Intn(poolSize))
	default:
		if f.rng.Float64() < reuse.HotReuseRate {
			return int64(f.rng.Intn(hotSize))
		}
		if poolSize == hotSize {
			return int64(f.rng.Intn(poolSize))
		}
		return int64(hotSize + f.rng.Intn(poolSize-hotSize))
	}
}

func formatReusableID(fieldName string, index int64, format string) string {
	if format == "" {
		format = "hex32"
	}
	switch strings.ToLower(format) {
	case "hex16":
		return stableHexID(fieldName, index, 16)
	case "hex32":
		return stableHexID(fieldName, index, 32)
	case "uuid":
		raw := stableHexID(fieldName, index, 32)
		return fmt.Sprintf("%s-%s-%s-%s-%s", raw[0:8], raw[8:12], raw[12:16], raw[16:20], raw[20:32])
	default:
		if strings.Contains(format, "%d") {
			return fmt.Sprintf(format, index)
		}
		return fmt.Sprintf("%s%d", format, index)
	}
}

func stableHexID(fieldName string, index int64, length int) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s:%d", fieldName, index)))
	text := hex.EncodeToString(sum[:])
	if length <= 0 || length > len(text) {
		return text
	}
	return text[:length]
}

func (f *DataFactory) generateDatetime(fieldConfig config.FieldConfig, fieldName string) any {
	if f.shouldBeNull(fieldConfig) {
		return nil
	}

	context := f.getDatetimeContext(fieldName, fieldConfig)
	if len(context.TimePoints) > 0 {
		value := randomChoice(f.rng, context.TimePoints)
		if strings.EqualFold(fieldConfig.Type, "DATE") {
			return value.Format("2006-01-02")
		}
		return formatDatetimeValue(value, datetimeScale(fieldConfig))
	}

	value := f.sequentialDatetimeValue(context, fieldConfig, datetimeScale(fieldConfig))

	if strings.EqualFold(fieldConfig.Type, "DATE") {
		return value.Format("2006-01-02")
	}
	return formatDatetimeValue(value, datetimeScale(fieldConfig))
}

func (f *DataFactory) sequentialDatetimeValue(context datetimeContext, fieldConfig config.FieldConfig, scale int) time.Time {
	offset := f.timestampOffset
	f.timestampOffset++

	totalRows := int64(f.config.Rows)
	baseOffset := int64(0)
	if context.PartitionMode && f.timestampRows > 0 {
		totalRows = f.timestampRows
		baseOffset = f.timestampBase
	}
	if totalRows <= 1 {
		return context.Start
	}

	localOffset := offset - baseOffset
	if localOffset < 0 {
		localOffset = 0
	}
	if localOffset >= totalRows {
		localOffset = totalRows - 1
	}

	if value, ok := f.distributedDailyDatetimeValue(context, fieldConfig, localOffset, totalRows); ok {
		if scale <= 0 {
			return value.Truncate(time.Second)
		}
		return value.Truncate(time.Microsecond)
	}

	delta := context.End.Sub(context.Start)
	if delta <= 0 {
		return context.Start
	}
	step := float64(delta) / float64(totalRows-1)
	value := context.Start.Add(time.Duration(step * float64(localOffset)))
	if scale <= 0 {
		return value.Truncate(time.Second)
	}
	return value.Truncate(time.Microsecond)
}

func (f *DataFactory) distributedDailyDatetimeValue(context datetimeContext, fieldConfig config.FieldConfig, localOffset, totalRows int64) (time.Time, bool) {
	distribution := fieldConfig.DailyTimeDist
	if distribution == nil || !distribution.Enabled || totalRows <= 0 {
		return time.Time{}, false
	}
	if distribution.PeakRatio <= 0 || distribution.PeakRatio >= 1 {
		return time.Time{}, false
	}
	startDay := time.Date(context.Start.Year(), context.Start.Month(), context.Start.Day(), 0, 0, 0, 0, time.UTC)
	endDay := time.Date(context.End.Year(), context.End.Month(), context.End.Day(), 0, 0, 0, 0, time.UTC)
	dayCount := int(endDay.Sub(startDay)/(24*time.Hour)) + 1
	if dayCount <= 0 {
		return time.Time{}, false
	}

	position := float64(localOffset) / float64(maxInt64(1, totalRows-1)) * float64(dayCount)
	dayIndex := int(math.Floor(position))
	if dayIndex >= dayCount {
		dayIndex = dayCount - 1
	}
	dayProgress := position - float64(dayIndex)
	if dayProgress < 0 {
		dayProgress = 0
	}
	if dayProgress > 1 {
		dayProgress = 1
	}

	secondOfDay := distributedSecondOfDay(dayProgress, distribution.PeakStartSec, distribution.PeakEndSec, distribution.PeakRatio)
	value := startDay.AddDate(0, 0, dayIndex).Add(time.Duration(secondOfDay * float64(time.Second)))
	if value.Before(context.Start) {
		return context.Start, true
	}
	if value.After(context.End) {
		return context.End, true
	}
	return value, true
}

func distributedSecondOfDay(progress float64, peakStartSec, peakEndSec int, peakRatio float64) float64 {
	const secondsPerDay = 24 * 3600
	beforeSeconds := peakStartSec
	afterSeconds := secondsPerDay - peakEndSec
	offPeakSeconds := beforeSeconds + afterSeconds
	beforeRatio := 0.0
	afterRatio := 0.0
	offPeakRatio := 1 - peakRatio
	if offPeakSeconds > 0 {
		beforeRatio = offPeakRatio * float64(beforeSeconds) / float64(offPeakSeconds)
		afterRatio = offPeakRatio - beforeRatio
	}
	switch {
	case beforeRatio > 0 && progress < beforeRatio:
		return progress / beforeRatio * float64(beforeSeconds)
	case progress < beforeRatio+peakRatio:
		inner := (progress - beforeRatio) / peakRatio
		return float64(peakStartSec) + inner*float64(peakEndSec-peakStartSec)
	default:
		if afterRatio <= 0 {
			return float64(peakEndSec)
		}
		inner := (progress - beforeRatio - peakRatio) / afterRatio
		if inner < 0 {
			inner = 0
		}
		if inner > 1 {
			inner = 1
		}
		return float64(peakEndSec) + inner*float64(afterSeconds)
	}
}

func datetimeScale(fieldConfig config.FieldConfig) int {
	scale := fieldConfig.TypeParams["scale"]
	if scale < 0 {
		return 0
	}
	if scale > 6 {
		return 6
	}
	return scale
}

func randomFractionalDuration(rng *rand.Rand, scale int) time.Duration {
	if scale <= 0 {
		return 0
	}
	multiplier := int64(1)
	for idx := 0; idx < scale; idx++ {
		multiplier *= 10
	}
	fraction := rng.Int63n(multiplier)
	micros := fraction
	for idx := scale; idx < 6; idx++ {
		micros *= 10
	}
	return time.Duration(micros) * time.Microsecond
}

func formatDatetimeValue(value time.Time, scale int) string {
	if scale <= 0 {
		return value.Format("2006-01-02 15:04:05")
	}
	fraction := value.Nanosecond() / int(time.Microsecond)
	for idx := scale; idx < 6; idx++ {
		fraction /= 10
	}
	return fmt.Sprintf("%s.%0*d", value.Format("2006-01-02 15:04:05"), scale, fraction)
}

func (f *DataFactory) generateDouble(fieldConfig config.FieldConfig) any {
	if f.shouldBeNull(fieldConfig) {
		return nil
	}
	if len(fieldConfig.Range) == 2 {
		return fieldConfig.Range[0] + f.rng.Float64()*(fieldConfig.Range[1]-fieldConfig.Range[0])
	}
	return f.rng.Float64() * 1000000
}

func (f *DataFactory) generateBoolean(fieldConfig config.FieldConfig) any {
	if f.shouldBeNull(fieldConfig) {
		return nil
	}
	return f.rng.Intn(2) == 0
}

func (f *DataFactory) generateLog(fieldConfig config.FieldConfig, baseTime time.Time) any {
	if f.shouldBeNull(fieldConfig) {
		return nil
	}

	logType := fieldConfig.LogType
	if len(fieldConfig.LogTypeValues) > 0 {
		selected := chooseWeightedString(f.rng, fieldConfig.LogTypeValues, fieldConfig.LogTypeWeights)
		if selected != "" {
			logType = selected
		}
	}
	if logType == "" {
		logType = "nginx_access"
	}

	logLine := f.logGenerator.Generate(f.rng, logType, baseTime)
	if fieldConfig.ChineseRatio > 0 && f.rng.Float64() < fieldConfig.ChineseRatio {
		if IsJSONLogType(logType) {
			logLine = InjectChineseIntoJSONLog(f.rng, logLine)
		} else {
			logLine = InjectChineseFull(f.rng, logLine)
		}
	}
	return generatedLog{Text: logLine, LogType: logType}
}

func (f *DataFactory) getDatetimeContext(fieldName string, fieldConfig config.FieldConfig) datetimeContext {
	cacheKey := fmt.Sprintf("%s|%v|%v|%v", fieldName, fieldConfig.DateRange, f.config.DatetimeRange, f.partitionDateRange)
	if cached, ok := f.datetimeCache[cacheKey]; ok {
		return cached
	}

	var startStr, endStr string
	partitionMode := false

	switch {
	case len(f.partitionDateRange) == 2 && f.config.PartitionByDate == fieldName:
		startStr, endStr = f.partitionDateRange[0], f.partitionDateRange[1]
		partitionMode = true
	case len(fieldConfig.DateRange) == 2:
		startStr, endStr = fieldConfig.DateRange[0], fieldConfig.DateRange[1]
	case len(f.config.DatetimeRange) == 2:
		startStr, endStr = f.config.DatetimeRange[0], f.config.DatetimeRange[1]
	default:
		end := time.Now().Truncate(24 * time.Hour)
		start := end.AddDate(-1, 0, 0)
		context := buildDatetimeContext(start, end, fieldConfig.LowCardinality, false)
		f.datetimeCache[cacheKey] = context
		return context
	}

	start, err := parseDatetimeRangeBoundary(startStr, false)
	if err != nil {
		start = time.Now().AddDate(-1, 0, 0).Truncate(24 * time.Hour)
	}
	end, err := parseDatetimeRangeBoundary(endStr, true)
	if err != nil {
		end = start.Add(24 * time.Hour)
	}
	context := buildDatetimeContext(start, end, fieldConfig.LowCardinality, partitionMode)
	f.datetimeCache[cacheKey] = context
	return context
}

func parseDatetimeRangeBoundary(value string, isEnd bool) (time.Time, error) {
	trimmed := strings.TrimSpace(value)
	layouts := []string{
		"2006-01-02 15:04:05.999999",
		"2006-01-02 15:04:05.999",
		"2006-01-02 15:04:05",
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02",
	}
	for _, layout := range layouts {
		parsed, err := time.Parse(layout, trimmed)
		if err != nil {
			continue
		}
		if isEnd && layout == "2006-01-02" {
			return parsed.Add(24*time.Hour - time.Microsecond), nil
		}
		return parsed, nil
	}
	return time.Time{}, fmt.Errorf("unsupported datetime range boundary: %s", value)
}

func buildDatetimeContext(start, end time.Time, lowCardinality, partitionMode bool) datetimeContext {
	totalSeconds := int64(end.Sub(start).Seconds())
	if totalSeconds <= 0 {
		totalSeconds = 86400
	}

	var timePoints []time.Time
	if lowCardinality {
		delta := end.Sub(start)
		timePoints = []time.Time{
			start,
			start.Add(delta / 4),
			start.Add(delta / 2),
			start.Add(delta * 3 / 4),
			end,
		}
	}

	return datetimeContext{
		Start:         start,
		End:           end,
		TotalSeconds:  totalSeconds,
		TimePoints:    timePoints,
		PartitionMode: partitionMode,
	}
}

func (f *DataFactory) nextCounter(fieldName string) int {
	f.counter[fieldName]++
	return f.counter[fieldName]
}

func (f *DataFactory) shouldBeNull(fieldConfig config.FieldConfig) bool {
	if fieldConfig.NullRatio <= 0 {
		return false
	}
	if fieldConfig.NullRatio >= 1 {
		return true
	}
	return f.rng.Float64() < fieldConfig.NullRatio
}

func chooseWeighted(rng *rand.Rand, values []any, weights []float64) any {
	if len(values) == 0 || len(values) != len(weights) {
		return nil
	}
	total := 0.0
	for _, weight := range weights {
		total += weight
	}
	if total <= 0 {
		return values[0]
	}
	threshold := rng.Float64() * total
	sum := 0.0
	for idx, weight := range weights {
		sum += weight
		if threshold <= sum {
			return values[idx]
		}
	}
	return values[len(values)-1]
}

func chooseWeightedString(rng *rand.Rand, values []string, weights []float64) string {
	selected := chooseWeighted(rng, toAnySlice(values), weights)
	if selected == nil {
		return ""
	}
	return fmt.Sprintf("%v", selected)
}

func toAnySlice(values []string) []any {
	result := make([]any, 0, len(values))
	for _, value := range values {
		result = append(result, value)
	}
	return result
}

func isLogField(fieldName string) bool {
	switch strings.ToLower(fieldName) {
	case "msg", "message", "log", "log_message":
		return true
	default:
		return false
	}
}

func intPtr(value int) *int {
	return &value
}

func maxInt64(left, right int64) int64 {
	if left > right {
		return left
	}
	return right
}
