package app

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"doris-data-generator-go/writer"

	parquet "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
)

func runS3Preview(options Options) error {
	bucket, objectKey, err := parseS3PreviewObject(options.OSSBucket, options.S3File)
	if err != nil {
		return err
	}
	s3Client := writer.NewS3Client(
		options.OSSEndpoint,
		options.OSSAK,
		options.OSSSK,
		options.S3Region,
		bucket,
		options.OSSAddressing,
		time.Hour,
	)

	body, err := s3Client.OpenObject(objectKey)
	if err != nil {
		return err
	}
	reader := parquet.NewReader(bytes.NewReader(body))
	defer reader.Close()

	schema := reader.Schema()
	columns := schema.Columns()
	converters := parquetColumnConverters(schema, columns)
	selectedColumns := parsePreviewColumns(options.Columns)
	limit := minInt(options.Limit, int(reader.NumRows()))
	if len(selectedColumns) > 0 {
		fmt.Printf("Previewing s3://%s/%s rows=%d limit=%d columns=%s\n", bucket, objectKey, reader.NumRows(), limit, strings.Join(selectedColumns, ","))
	} else {
		fmt.Printf("Previewing s3://%s/%s rows=%d limit=%d\n", bucket, objectKey, reader.NumRows(), limit)
	}

	rows := make([]parquet.Row, 1)
	printed := 0
	for printed < limit {
		n, err := reader.ReadRows(rows)
		if n > 0 {
			record := parquetRowToMap(rows[0], columns, converters)
			record = filterPreviewRecord(record, selectedColumns)
			encoded, marshalErr := json.Marshal(record)
			if marshalErr != nil {
				return marshalErr
			}
			fmt.Println(string(encoded))
			printed++
		}
		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
		if n == 0 {
			break
		}
	}
	return nil
}

func parsePreviewColumns(value string) []string {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	parts := strings.Split(value, ",")
	columns := make([]string, 0, len(parts))
	for _, part := range parts {
		column := strings.TrimSpace(part)
		if column != "" {
			columns = append(columns, column)
		}
	}
	return columns
}

func filterPreviewRecord(record map[string]any, columns []string) map[string]any {
	if len(columns) == 0 {
		return record
	}
	filtered := make(map[string]any, len(columns))
	for _, column := range columns {
		value, ok := record[column]
		if ok {
			filtered[column] = value
			continue
		}
		filtered[column] = nil
	}
	return filtered
}

func parseS3PreviewObject(defaultBucket, value string) (string, string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", "", fmt.Errorf("empty s3 file")
	}
	if strings.HasPrefix(value, "s3://") || strings.HasPrefix(value, "oss://") {
		withoutScheme := value[strings.Index(value, "://")+3:]
		parts := strings.SplitN(withoutScheme, "/", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return "", "", fmt.Errorf("invalid s3 file URI: %s", value)
		}
		return parts[0], parts[1], nil
	}
	return defaultBucket, strings.TrimPrefix(value, "/"), nil
}

type parquetValueConverter func(parquet.Value) any

func parquetColumnConverters(schema *parquet.Schema, columns [][]string) []parquetValueConverter {
	converters := make([]parquetValueConverter, len(columns))
	for idx, column := range columns {
		converters[idx] = parquetValueToAny
		leaf, ok := schema.Lookup(column...)
		if !ok {
			continue
		}
		logicalType := leaf.Node.Type().LogicalType()
		if logicalType == nil {
			continue
		}
		switch {
		case logicalType.Timestamp != nil:
			converters[idx] = parquetTimestampValueToString(logicalType.Timestamp.Unit)
		case logicalType.Date != nil:
			converters[idx] = parquetDateValueToString
		}
	}
	return converters
}

func parquetRowToMap(row parquet.Row, columns [][]string, converters []parquetValueConverter) map[string]any {
	record := make(map[string]any, len(columns))
	row.Range(func(columnIndex int, columnValues []parquet.Value) bool {
		if columnIndex < 0 || columnIndex >= len(columns) {
			return true
		}
		name := strings.Join(columns[columnIndex], ".")
		convert := parquetValueToAny
		if columnIndex < len(converters) && converters[columnIndex] != nil {
			convert = converters[columnIndex]
		}
		if len(columnValues) == 0 || columnValues[0].IsNull() {
			record[name] = nil
			return true
		}
		if len(columnValues) == 1 {
			record[name] = convert(columnValues[0])
			return true
		}
		values := make([]any, 0, len(columnValues))
		for _, value := range columnValues {
			values = append(values, convert(value))
		}
		record[name] = values
		return true
	})
	return record
}

func parquetTimestampValueToString(unit format.TimeUnit) parquetValueConverter {
	return func(value parquet.Value) any {
		raw := value.Int64()
		var timestamp time.Time
		switch {
		case unit.Millis != nil:
			timestamp = time.UnixMilli(raw)
		case unit.Micros != nil:
			timestamp = time.UnixMicro(raw)
		case unit.Nanos != nil:
			timestamp = time.Unix(0, raw)
		default:
			return raw
		}
		return timestamp.UTC().Format("2006-01-02 15:04:05.000000")
	}
}

func parquetDateValueToString(value parquet.Value) any {
	return time.Unix(0, 0).UTC().AddDate(0, 0, int(value.Int32())).Format("2006-01-02")
}

func parquetValueToAny(value parquet.Value) any {
	switch value.Kind() {
	case parquet.Boolean:
		return value.Boolean()
	case parquet.Int32:
		return value.Int32()
	case parquet.Int64:
		return value.Int64()
	case parquet.Int96:
		return value.Int96().String()
	case parquet.Float:
		return value.Float()
	case parquet.Double:
		return value.Double()
	case parquet.ByteArray, parquet.FixedLenByteArray:
		return string(value.ByteArray())
	default:
		return value.String()
	}
}
