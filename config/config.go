package config

type WeightedValue struct {
	Value  any
	Weight float64
}

type WeightedLogType struct {
	Name   string
	Weight float64
}

type IDReuseConfig struct {
	Enabled      bool
	PoolSize     int
	ReuseRatio   float64
	HotRatio     float64
	HotReuseRate float64
	Format       string
	Distribution string
	PoolValues   []WeightedValue
	PoolWeights  []float64
	TimeSpan     *IDTimeSpanConfig
	ActiveHours  *IDActiveHoursConfig
	RepeatDist   *IDRepeatDistributionConfig
	TraceGroup   *IDTraceGroupConfig
}

type IDTimeSpanConfig struct {
	Enabled   bool
	Min       string
	Max       string
	TimeField string
	MinNanos  int64
	MaxNanos  int64
}

type IDActiveHoursConfig struct {
	Enabled    bool
	Count      int64
	CycleHours int64
	TimeField  string
}

type IDRepeatBucket struct {
	Count  int64
	Weight float64
}

type IDRepeatDistributionConfig struct {
	Enabled   bool
	CycleRows int64
	Buckets   []IDRepeatBucket
}

type IDTraceGroupBucket struct {
	TracesPerID   int64
	Weight        float64
	Duration      string
	DurationNanos int64
}

type IDTraceGroupConfig struct {
	Enabled      bool
	SourceField  string
	TimeField    string
	Format       string
	CycleSources int64
	Buckets      []IDTraceGroupBucket
}

type SizeBucket struct {
	MinBytes int
	MaxBytes int
	Weight   float64
}

type LargeJSONConfig struct {
	Enabled     bool
	SizeBuckets []SizeBucket
	Template    string
}

type LargeTextConfig struct {
	Enabled     bool
	SizeBuckets []SizeBucket
	Template    string
}

type DailyTimeDistributionConfig struct {
	Enabled      bool
	PeakStart    string
	PeakEnd      string
	PeakRatio    float64
	PeakStartSec int
	PeakEndSec   int
}

type FieldConfig struct {
	Type              string
	TypeParams        map[string]int
	LowCardinality    bool
	Length            *int
	Range             []float64
	DateRange         []string
	Format            string
	NullRatio         float64
	Values            []any
	ValuesWithWeights []WeightedValue
	WeightedValues    []any
	WeightedWeights   []float64
	LogType           string
	LogTypes          []WeightedLogType
	LogTypeValues     []string
	LogTypeWeights    []float64
	ChineseRatio      float64
	IDReuse           *IDReuseConfig
	LargeJSON         *LargeJSONConfig
	LargeText         *LargeTextConfig
	DailyTimeDist     *DailyTimeDistributionConfig
}

func NewFieldConfig(fieldType string) FieldConfig {
	return FieldConfig{
		Type:       fieldType,
		TypeParams: map[string]int{},
		Format:     "2006-01-02 15:04:05",
	}
}

type GeneratorConfig struct {
	Rows                 int
	TotalSize            string
	Partitions           int
	OutputDir            string
	BatchSize            int
	Compression          string
	DatetimeRange        []string
	LowCardinalityFields map[string]any
	PartitionByDate      string
}

func NewGeneratorConfig() GeneratorConfig {
	return GeneratorConfig{
		Rows:                 1000000,
		Partitions:           10,
		OutputDir:            "./data",
		BatchSize:            10000,
		Compression:          "snappy",
		LowCardinalityFields: map[string]any{},
	}
}

type OSSConfig struct {
	Bucket          string
	Path            string
	Endpoint        string
	AccessKeyID     string
	AccessKeySecret string
	Enabled         bool
	AddressingStyle string
}

func NewOSSConfig() OSSConfig {
	return OSSConfig{
		Path:            "/",
		AddressingStyle: "auto",
	}
}

type Column struct {
	Name       string
	Type       string
	TypeParams map[string]int
	Nullable   bool
}
