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

	columns := reader.Schema().Columns()
	limit := minInt(options.Limit, int(reader.NumRows()))
	fmt.Printf("Previewing s3://%s/%s rows=%d limit=%d\n", bucket, objectKey, reader.NumRows(), limit)

	rows := make([]parquet.Row, 1)
	printed := 0
	for printed < limit {
		n, err := reader.ReadRows(rows)
		if n > 0 {
			record := parquetRowToMap(rows[0], columns)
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

func parquetRowToMap(row parquet.Row, columns [][]string) map[string]any {
	record := make(map[string]any, len(columns))
	row.Range(func(columnIndex int, columnValues []parquet.Value) bool {
		if columnIndex < 0 || columnIndex >= len(columns) {
			return true
		}
		name := strings.Join(columns[columnIndex], ".")
		if len(columnValues) == 0 || columnValues[0].IsNull() {
			record[name] = nil
			return true
		}
		if len(columnValues) == 1 {
			record[name] = parquetValueToAny(columnValues[0])
			return true
		}
		values := make([]any, 0, len(columnValues))
		for _, value := range columnValues {
			values = append(values, parquetValueToAny(value))
		}
		record[name] = values
		return true
	})
	return record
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
