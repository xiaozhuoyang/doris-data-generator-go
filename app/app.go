package app

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"doris-data-generator-go/config"
	"doris-data-generator-go/ddlparser"
	"doris-data-generator-go/factory"
	"doris-data-generator-go/writer"
)

var (
	Version   = "dev"
	BuildTime = "unknown"
	GitCommit = "unknown"
)

type Options struct {
	Version              bool
	DDL                  string
	DDLFile              string
	SourceTable          string
	TargetTable          string
	Cluster              string
	CopyMode             string
	Host                 string
	Port                 int
	User                 string
	Password             string
	LogFile              string
	Resume               bool
	DryRun               bool
	RemapField           string
	RemapSrc             string
	RemapDst             string
	RemapStringField     string
	RemapStringValues    string
	RemapIntStringField  string
	RemapIntStringValues string
	TVFImport            bool
	S3Import             bool
	S3Preview            bool
	S3File               string
	TVFBatchFiles        int
	TVFLogType           string
	TVFRemapString       string
	TVFRemapValues       string
	TVFCluster           string
	SkipSchemaCheck      bool
	Demo                 string
	DemoFile             string
	ConfigFile           string
	Rows                 int
	Partitions           int
	FileSize             string
	TotalSize            string
	Output               string
	OSSBucket            string
	OSSPath              string
	OSSEndpoint          string
	OSSAK                string
	OSSSK                string
	OSSAddressing        string
	S3Region             string
	Config               string
	BatchSize            int
	Compression          string
	Parallel             int
	WriterParallel       int
	UploadParallel       int
	PipelineBuffer       int
	ChunkSize            int
	DorisHost            string
	DorisPort            int
	DorisDatabase        string
	DorisTable           string
	DorisUser            string
	DorisPassword        string
	DorisBatchSize       int
	StreamLoadParallel   int
	OrderedStreamLoad    bool
	StreamLoadHeaders    []string
	GroupCommit          bool
	NoUpload             bool
	NoParquet            bool
	Cleanup              bool
	Debug                bool
	Limit                int
	Columns              string
}

type stringListFlag []string

func (f *stringListFlag) String() string {
	if f == nil {
		return ""
	}
	return strings.Join(*f, ",")
}

func (f *stringListFlag) Set(value string) error {
	*f = append(*f, value)
	return nil
}

func parseStreamLoadHeaders(raw []string) (map[string]string, error) {
	headers := make(map[string]string, len(raw))
	for _, item := range raw {
		pair := strings.SplitN(item, "=", 2)
		if len(pair) != 2 {
			return nil, fmt.Errorf("--stream-load-header must be key=value, got %q", item)
		}
		key := strings.TrimSpace(pair[0])
		value := strings.TrimSpace(pair[1])
		if key == "" {
			return nil, fmt.Errorf("--stream-load-header key must not be empty")
		}
		headers[key] = value
	}
	return headers, nil
}

func Run(args []string) error {
	options, err := parseArgs(args)
	if err != nil {
		return err
	}

	if options.Version {
		fmt.Printf("doris-data-generator-go version=%s commit=%s build_time=%s runtime=%s/%s\n", Version, GitCommit, BuildTime, runtime.GOOS, runtime.GOARCH)
		return nil
	}

	if isCopyMode(options) {
		return runDorisCopy(options)
	}
	if options.TVFImport {
		return runTVFImport(options)
	}
	if options.S3Import {
		return runS3StreamLoadImport(options)
	}
	if options.S3Preview {
		return runS3Preview(options)
	}

	columns, err := parseDDL(options)
	if err != nil {
		return err
	}
	fmt.Printf("Parsed %d columns:\n", len(columns))
	for _, col := range columns {
		fmt.Printf("  - %s: %s\n", col.Name, col.Type)
	}
	if options.TotalSize != "" {
		if err := applyTotalSizeRows(&options, columns); err != nil {
			return err
		}
	}

	if options.Demo != "" || options.DemoFile != "" {
		fmt.Println("Warning: --demo and --demo-file are ignored; use --config or --config-file to control field generation.")
	}

	configJSON, err := loadConfigJSON(options)
	if err != nil {
		return err
	}

	genConfig := buildGeneratorConfig(options, configJSON)
	fieldConfigs := buildFieldConfigs(columns, configJSON)

	dorisEnabled := options.DorisHost != "" && options.DorisDatabase != "" && options.DorisTable != ""
	ossEnabled := !options.NoUpload && options.OSSBucket != "" && options.OSSEndpoint != "" && options.OSSAK != "" && options.OSSSK != ""
	var dorisWriter *writer.DorisWriter
	if dorisEnabled {
		dorisWriter = writer.NewDorisWriter(
			options.DorisHost,
			options.DorisPort,
			options.DorisDatabase,
			options.DorisTable,
			options.DorisUser,
			options.DorisPassword,
			time.Hour,
			options.GroupCommit,
		)
	}

	var ossWriter *writer.OSSWriter
	if ossEnabled {
		ossWriter = writer.NewOSSWriter(
			options.OSSBucket,
			options.OSSPath,
			options.OSSEndpoint,
			options.OSSAK,
			options.OSSSK,
			options.OSSAddressing,
			time.Hour,
		)
	}

	numPartitions, rowsPerFile, partitionDates, err := planPartitions(options, genConfig, columns)
	if err != nil {
		return err
	}

	baseFilename := fmt.Sprintf("data_%s", time.Now().Format("20060102_150405"))
	start := time.Now()

	var parquetWriter *writer.ParquetWriter
	if !options.NoParquet {
		parquetWriter, err = writer.NewParquetWriter(genConfig.OutputDir, columns, genConfig.Compression)
		if err != nil {
			return fmt.Errorf("create output directory: %w", err)
		}
	}

	if options.NoParquet && !dorisEnabled {
		return fmt.Errorf("--no-parquet requires Doris output in the current Go rewrite")
	}

	if dorisWriter != nil && options.NoParquet {
		streamLoadWorkers := resolveStreamLoadParallelism(options.StreamLoadParallel, maxInt(1, options.Parallel))
		pipelineBatches := maxInt(1, options.PipelineBuffer) * maxInt(maxInt(1, options.Parallel), streamLoadWorkers)
		fmt.Printf(
			"Using %d generation workers, %d Stream Load workers, Doris batch size %d, pipeline buffer %d (%d queued batches, about %d queued rows max)\n",
			maxInt(1, options.Parallel),
			streamLoadWorkers,
			maxInt(1, options.DorisBatchSize),
			maxInt(1, options.PipelineBuffer),
			pipelineBatches,
			pipelineBatches*maxInt(1, options.DorisBatchSize),
		)
		if err := runDorisOnlyStreaming(
			options,
			columns,
			genConfig,
			fieldConfigs,
			numPartitions,
			rowsPerFile,
			partitionDates,
			dorisWriter,
			start,
		); err != nil {
			return err
		}
		fmt.Println("\nDone!")
		return nil
	}

	if parquetWriter != nil {
		if err := runChunkedParquetOutput(
			options,
			columns,
			genConfig,
			fieldConfigs,
			parquetWriter,
			ossWriter,
			dorisWriter,
			baseFilename,
			start,
		); err != nil {
			return err
		}
		fmt.Println("\nDone!")
		return nil
	}

	fmt.Println("\nDone!")
	return nil
}

func isCopyMode(options Options) bool {
	return options.SourceTable != "" || options.TargetTable != "" || options.CopyMode != ""
}

func uploadFilesToOSS(ossWriter *writer.OSSWriter, filenames []string, cleanup bool) error {
	var uploadedTotal int64
	for _, filename := range filenames {
		fileSize, err := localFileSize(filename)
		if err != nil {
			return fmt.Errorf("stat upload file %s: %w", filename, err)
		}
		objectKey, err := ossWriter.UploadFile(filename)
		if err != nil {
			return fmt.Errorf("upload %s to OSS: %w", filename, err)
		}
		uploadedTotal += fileSize
		fmt.Printf("Uploaded to OSS: %s file_size=%s uploaded_total=%s\n", objectKey, formatBytes(fileSize), formatBytes(uploadedTotal))
		if cleanup {
			if err := os.Remove(filename); err != nil {
				return fmt.Errorf("cleanup local file %s: %w", filename, err)
			}
		}
	}
	return nil
}

func runChunkedParquetOutput(
	options Options,
	columns []config.Column,
	genConfig config.GeneratorConfig,
	fieldConfigs map[string]config.FieldConfig,
	parquetWriter *writer.ParquetWriter,
	ossWriter *writer.OSSWriter,
	dorisWriter *writer.DorisWriter,
	baseFilename string,
	start time.Time,
) error {
	outputChunkSize := maxInt(1, options.ChunkSize)
	generationBatchSize := maxInt(1, options.BatchSize)
	parallelism := maxInt(1, options.Parallel)
	writerParallelism := resolveWriterParallelism(options.WriterParallel, parallelism)
	uploadParallelism := resolveUploadParallelism(options.UploadParallel, parallelism)
	pipelineBuffer := maxInt(1, options.PipelineBuffer)
	fmt.Printf(
		"Using %d generation workers, %d parquet writer workers, %d upload workers, pipeline buffer %d, output chunk size %d, generation batch size %d\n",
		parallelism,
		writerParallelism,
		uploadParallelism,
		pipelineBuffer,
		outputChunkSize,
		generationBatchSize,
	)
	totalGenerated := 0
	chunkIdx := 0
	var uploads *asyncUploader
	if ossWriter != nil {
		uploads = newAsyncUploader(ossWriter, options.Cleanup, uploadParallelism)
		defer uploads.close()
	}

	writeTasks := make(chan parquetWriteTask, pipelineBuffer)
	errCh := make(chan error, writerParallelism+1)
	var writers sync.WaitGroup
	for writerIdx := 0; writerIdx < writerParallelism; writerIdx++ {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for task := range writeTasks {
				filenames, writeErr := writePartitionRows(parquetWriter, task.rows, baseFilename, task.chunkIdx, fieldConfigs)
				if writeErr != nil {
					sendPipelineError(errCh, fmt.Errorf("write output file: %w", writeErr))
					return
				}
				for _, filename := range filenames {
					fmt.Printf("\nWritten parquet file: %s\n", filename)
				}
				if uploads != nil {
					if err := uploads.enqueue(filenames); err != nil {
						sendPipelineError(errCh, err)
						return
					}
				}
				if dorisWriter != nil {
					if err := writeToDorisInBatches(dorisWriter, task.rows, options.DorisBatchSize, options.StreamLoadHeaders, options.Debug); err != nil {
						sendPipelineError(errCh, err)
						return
					}
				}
			}
		}()
	}

	for totalGenerated < options.Rows {
		if err := pollPipelineError(errCh); err != nil {
			close(writeTasks)
			writers.Wait()
			return err
		}

		batchRows := minInt(outputChunkSize, options.Rows-totalGenerated)
		rows, err := generatePartitionRowsParallel(
			columns,
			genConfig,
			fieldConfigs,
			chunkIdx,
			batchRows,
			int64(totalGenerated),
			nil,
			parallelism,
			generationBatchSize,
		)
		if err != nil {
			close(writeTasks)
			writers.Wait()
			return err
		}

		totalGenerated += len(rows)
		printProgress(totalGenerated, options.Rows, start)

		task := parquetWriteTask{chunkIdx: chunkIdx, rows: rows}
		select {
		case writeTasks <- task:
		case err := <-errCh:
			close(writeTasks)
			writers.Wait()
			return err
		}
		chunkIdx++
	}
	close(writeTasks)
	writers.Wait()
	if err := pollPipelineError(errCh); err != nil {
		return err
	}
	if uploads != nil {
		return uploads.wait()
	}
	return nil
}

type parquetWriteTask struct {
	chunkIdx int
	rows     []map[string]any
}

func resolveWriterParallelism(configured int, generationParallelism int) int {
	if configured > 0 {
		return configured
	}
	return minInt(4, maxInt(1, generationParallelism/2))
}

func resolveUploadParallelism(configured int, generationParallelism int) int {
	if configured > 0 {
		return configured
	}
	return generationParallelism
}

func sendPipelineError(errCh chan<- error, err error) {
	select {
	case errCh <- err:
	default:
	}
}

func pollPipelineError(errCh <-chan error) error {
	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

type asyncUploader struct {
	ossWriter     *writer.OSSWriter
	cleanup       bool
	queue         chan string
	done          chan struct{}
	wg            sync.WaitGroup
	errOnce       sync.Once
	err           error
	uploadedBytes atomic.Int64
}

func newAsyncUploader(ossWriter *writer.OSSWriter, cleanup bool, workers int) *asyncUploader {
	uploader := &asyncUploader{
		ossWriter: ossWriter,
		cleanup:   cleanup,
		queue:     make(chan string, workers*2),
		done:      make(chan struct{}),
	}
	for idx := 0; idx < workers; idx++ {
		uploader.wg.Add(1)
		go uploader.run()
	}
	return uploader
}

func (u *asyncUploader) enqueue(filenames []string) error {
	if err := u.currentError(); err != nil {
		return err
	}
	for _, filename := range filenames {
		select {
		case <-u.done:
			if err := u.currentError(); err != nil {
				return err
			}
			return fmt.Errorf("upload worker stopped before enqueueing %s", filename)
		case u.queue <- filename:
		}
	}
	return nil
}

func (u *asyncUploader) run() {
	defer u.wg.Done()
	for filename := range u.queue {
		fileSize, err := localFileSize(filename)
		if err != nil {
			u.setError(fmt.Errorf("stat upload file %s: %w", filename, err))
			continue
		}
		objectKey, err := u.ossWriter.UploadFile(filename)
		if err != nil {
			u.setError(fmt.Errorf("upload %s to OSS: %w", filename, err))
			continue
		}
		total := u.uploadedBytes.Add(fileSize)
		fmt.Printf("Uploaded to OSS: %s file_size=%s uploaded_total=%s\n", objectKey, formatBytes(fileSize), formatBytes(total))
		if u.cleanup {
			if err := os.Remove(filename); err != nil {
				u.setError(fmt.Errorf("cleanup local file %s: %w", filename, err))
			}
		}
	}
}

func (u *asyncUploader) wait() error {
	close(u.queue)
	u.wg.Wait()
	close(u.done)
	return u.currentError()
}

func (u *asyncUploader) close() {
	select {
	case <-u.done:
	default:
		close(u.done)
	}
}

func (u *asyncUploader) setError(err error) {
	u.errOnce.Do(func() {
		u.err = err
	})
}

func (u *asyncUploader) currentError() error {
	return u.err
}

func localFileSize(filename string) (int64, error) {
	info, err := os.Stat(filename)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func formatBytes(size int64) string {
	const unit = 1024
	if size < unit {
		return fmt.Sprintf("%dB", size)
	}
	div, exp := int64(unit), 0
	for n := size / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.2f%s", float64(size)/float64(div), []string{"KB", "MB", "GB", "TB", "PB"}[exp])
}

func parseArgs(args []string) (Options, error) {
	fs := flag.NewFlagSet("doris-data-generator-go", flag.ContinueOnError)
	fs.SetOutput(os.Stdout)

	options := Options{}
	fs.BoolVar(&options.Version, "version", false, "Print version information")
	fs.StringVar(&options.SourceTable, "source-table", "", "Source table for Doris copy mode")
	fs.StringVar(&options.SourceTable, "a", "", "Source table for Doris copy mode")
	fs.StringVar(&options.TargetTable, "target-table", "", "Target table for Doris copy mode")
	fs.StringVar(&options.TargetTable, "b", "", "Target table for Doris copy mode")
	fs.StringVar(&options.Cluster, "cluster", "", "Doris cluster name for copy mode")
	fs.StringVar(&options.CopyMode, "copy-mode", "", "Copy mode: partition or tablet")
	fs.StringVar(&options.CopyMode, "mode", "", "Copy mode: partition or tablet")
	fs.StringVar(&options.Host, "host", "127.0.0.1", "Doris host for copy mode")
	fs.StringVar(&options.Host, "h", "127.0.0.1", "Doris host for copy mode")
	fs.IntVar(&options.Port, "port", 9030, "Doris port for copy mode")
	fs.IntVar(&options.Port, "P", 9030, "Doris port for copy mode")
	fs.StringVar(&options.User, "user", "root", "Doris username for copy mode")
	fs.StringVar(&options.User, "u", "root", "Doris username for copy mode")
	fs.StringVar(&options.Password, "password", "", "Doris password for copy mode")
	fs.StringVar(&options.Password, "p", "", "Doris password for copy mode")
	fs.StringVar(&options.DorisDatabase, "database", "", "Doris database name")
	fs.StringVar(&options.DorisDatabase, "d", "", "Doris database name")
	fs.StringVar(&options.LogFile, "log-file", "partition_copy.log", "Copy mode log file path")
	fs.StringVar(&options.LogFile, "l", "partition_copy.log", "Copy mode log file path")
	fs.BoolVar(&options.Resume, "resume", false, "Resume copy mode from log")
	fs.BoolVar(&options.DryRun, "dry-run", false, "Preview copy SQL without executing")
	fs.StringVar(&options.RemapField, "remap-ctime", "", "Remap a time field in copy mode")
	fs.StringVar(&options.RemapSrc, "remap-src", "", "Original time range: start,end")
	fs.StringVar(&options.RemapDst, "remap-dst", "", "Target time range: start,end")
	fs.StringVar(&options.RemapStringField, "remap-string", "", "Remap a string field to int in copy mode")
	fs.StringVar(&options.RemapStringValues, "remap-string-values", "", "Explicit string mapping: a:1,b:2")
	fs.StringVar(&options.RemapIntStringField, "remap-int-string", "", "Remap an int field to string in copy mode")
	fs.StringVar(&options.RemapIntStringValues, "remap-int-string-values", "", "Explicit int/string mapping: 1:a,2:b or a:1,b:2")
	fs.BoolVar(&options.TVFImport, "tvf-import", false, "Import parquet files from S3/OSS into Doris via S3 TVF")
	fs.IntVar(&options.TVFBatchFiles, "batch-files", 10, "Number of parquet files per TVF batch")
	fs.StringVar(&options.TVFLogType, "tvf-log-type", "", "Only import parquet files for one generated log type suffix, e.g. nginx_access")
	fs.StringVar(&options.TVFRemapString, "tvf-remap-string", "", "Remap one TVF source string field to int by CASE expression")
	fs.StringVar(&options.TVFRemapValues, "tvf-remap-string-values", "", "Explicit TVF string mapping: a:1,b:2")
	fs.StringVar(&options.TVFCluster, "tvf-cluster", "", "Doris cluster name for TVF import; runs USE @cluster before each insert")
	fs.BoolVar(&options.SkipSchemaCheck, "skip-schema-check", true, "Skip parquet schema validation for TVF import")
	fs.BoolVar(&options.S3Import, "s3-import", false, "Import parquet files from S3-compatible storage into Doris via Stream Load")
	fs.BoolVar(&options.S3Preview, "s3-preview", false, "Preview rows from one Parquet file in S3-compatible storage")
	fs.StringVar(&options.S3File, "s3-file", "", "S3 object key or s3://bucket/key for --s3-preview")
	fs.StringVar(&options.S3Region, "s3-region", "", "S3 region for SigV4 signing")
	fs.StringVar(&options.DDL, "ddl", "", "CREATE TABLE DDL statement")
	fs.StringVar(&options.DDLFile, "ddl-file", "", "Path to SQL file containing CREATE TABLE statement")
	fs.StringVar(&options.Demo, "demo", "", "Demo data in CSV format or JSON object")
	fs.StringVar(&options.DemoFile, "demo-file", "", "Path to CSV or JSON demo file")
	fs.StringVar(&options.ConfigFile, "config-file", "", "Path to JSON configuration file")
	fs.IntVar(&options.Rows, "rows", 1000000, "Total number of rows to generate")
	fs.IntVar(&options.Partitions, "partitions", 10, "Number of output partitions")
	fs.StringVar(&options.FileSize, "file-size", "", "Target file size, e.g. 128MB or 1GB")
	fs.StringVar(&options.TotalSize, "total-size", "", "Estimated total generated data size, e.g. 1TB")
	fs.StringVar(&options.Output, "output", "./data", "Output directory")
	fs.StringVar(&options.OSSBucket, "oss-bucket", "", "OSS bucket name")
	fs.StringVar(&options.OSSPath, "oss-path", "/data/", "OSS upload path")
	fs.StringVar(&options.OSSEndpoint, "oss-endpoint", "", "OSS endpoint")
	fs.StringVar(&options.OSSAK, "oss-ak", "", "OSS access key id")
	fs.StringVar(&options.OSSSK, "oss-sk", "", "OSS access key secret")
	fs.StringVar(&options.OSSAddressing, "oss-addressing-style", "auto", "S3 addressing style")
	fs.StringVar(&options.Config, "config", "", "JSON configuration string")
	fs.IntVar(&options.BatchSize, "batch-size", 10000, "Batch size for data generation")
	fs.StringVar(&options.Compression, "compression", "snappy", "Compression mode")
	fs.IntVar(&options.Parallel, "parallel", 1, "Number of parallel workers")
	fs.IntVar(&options.WriterParallel, "writer-parallel", 0, "Number of parquet writer workers (default: min(4, parallel/2))")
	fs.IntVar(&options.UploadParallel, "upload-parallel", 0, "Number of OSS upload workers (default: parallel)")
	fs.IntVar(&options.PipelineBuffer, "pipeline-buffer", 2, "Number of generated chunks allowed to wait for parquet writers")
	fs.IntVar(&options.ChunkSize, "chunksize", 100000, "Rows per output chunk/file group")
	fs.StringVar(&options.DorisHost, "doris-host", "", "Doris FE host")
	fs.IntVar(&options.DorisPort, "doris-port", 8030, "Doris FE http port")
	fs.StringVar(&options.DorisDatabase, "doris-database", "", "Doris database name")
	fs.StringVar(&options.DorisTable, "doris-table", "", "Doris table name")
	fs.StringVar(&options.DorisUser, "doris-user", "root", "Doris username")
	fs.StringVar(&options.DorisPassword, "doris-password", "", "Doris password")
	fs.IntVar(&options.DorisBatchSize, "doris-batch-size", 10000, "Doris stream load batch size")
	fs.IntVar(&options.StreamLoadParallel, "stream-load-parallel", 0, "Number of Doris Stream Load workers (default: parallel)")
	fs.BoolVar(&options.OrderedStreamLoad, "ordered-stream-load", false, "Run Stream Load in file/batch order for time-series imports")
	fs.Var((*stringListFlag)(&options.StreamLoadHeaders), "stream-load-header", "Extra Doris Stream Load header as key=value; can be repeated")
	fs.BoolVar(&options.GroupCommit, "group-commit", false, "Enable Doris group commit")
	fs.BoolVar(&options.NoUpload, "no-upload", false, "Disable upload even if configured")
	fs.BoolVar(&options.NoParquet, "no-parquet", false, "Skip parquet generation")
	fs.BoolVar(&options.Cleanup, "cleanup", false, "Delete local files after upload")
	fs.BoolVar(&options.Debug, "debug", false, "Print Stream Load responses")
	fs.IntVar(&options.Limit, "limit", 10, "Maximum rows to preview")
	fs.StringVar(&options.Columns, "columns", "", "Comma-separated column names for --s3-preview output")

	if err := fs.Parse(args); err != nil {
		return options, err
	}
	if options.Version {
		return options, nil
	}
	if _, err := parseStreamLoadHeaders(options.StreamLoadHeaders); err != nil {
		return options, err
	}

	if isCopyMode(options) {
		if options.SourceTable == "" || options.TargetTable == "" {
			return options, fmt.Errorf("--source-table and --target-table are required for copy mode")
		}
		if options.DorisDatabase == "" {
			return options, fmt.Errorf("--database or -d is required for copy mode")
		}
		if options.CopyMode == "" {
			options.CopyMode = "partition"
		}
		if options.CopyMode != "partition" && options.CopyMode != "tablet" {
			return options, fmt.Errorf("--copy-mode must be partition or tablet")
		}
		if options.RemapIntStringField != "" && options.RemapIntStringValues == "" {
			return options, fmt.Errorf("--remap-int-string requires --remap-int-string-values")
		}
		return options, nil
	}
	if options.TVFImport {
		if options.OSSBucket == "" || options.OSSPath == "" || options.OSSEndpoint == "" || options.OSSAK == "" || options.OSSSK == "" {
			return options, fmt.Errorf("--tvf-import requires --oss-bucket, --oss-path, --oss-endpoint, --oss-ak and --oss-sk")
		}
		if options.DorisHost == "" || options.DorisDatabase == "" || options.DorisTable == "" {
			return options, fmt.Errorf("--tvf-import requires --doris-host, --doris-database and --doris-table")
		}
		if options.TVFBatchFiles <= 0 {
			options.TVFBatchFiles = 10
		}
		if options.TVFRemapString == "" && options.RemapStringField != "" {
			options.TVFRemapString = options.RemapStringField
		}
		if options.TVFRemapValues == "" && options.RemapStringValues != "" {
			options.TVFRemapValues = options.RemapStringValues
		}
		if options.TVFRemapString != "" && options.TVFRemapValues == "" {
			return options, fmt.Errorf("--tvf-remap-string requires --tvf-remap-string-values")
		}
		if options.TVFCluster == "" && options.Cluster != "" {
			options.TVFCluster = options.Cluster
		}
		if options.TVFCluster != "" && escapeClusterName(options.TVFCluster) != strings.TrimSpace(options.TVFCluster) {
			return options, fmt.Errorf("--tvf-cluster contains invalid characters: %s", options.TVFCluster)
		}
		return options, nil
	}
	if options.S3Import {
		if options.OSSBucket == "" || options.OSSPath == "" || options.OSSEndpoint == "" || options.OSSAK == "" || options.OSSSK == "" {
			return options, fmt.Errorf("--s3-import requires --oss-bucket, --oss-path, --oss-endpoint, --oss-ak and --oss-sk")
		}
		if options.DorisHost == "" || options.DorisDatabase == "" || options.DorisTable == "" {
			return options, fmt.Errorf("--s3-import requires --doris-host, --doris-database and --doris-table")
		}
		if options.S3Region == "" {
			return options, fmt.Errorf("--s3-import requires --s3-region")
		}
		if options.TVFBatchFiles <= 0 {
			options.TVFBatchFiles = 10
		}
		return options, nil
	}
	if options.S3Preview {
		if options.OSSBucket == "" || options.OSSEndpoint == "" || options.OSSAK == "" || options.OSSSK == "" {
			return options, fmt.Errorf("--s3-preview requires --oss-bucket, --oss-endpoint, --oss-ak and --oss-sk")
		}
		if options.S3File == "" {
			return options, fmt.Errorf("--s3-preview requires --s3-file")
		}
		if options.S3Region == "" {
			return options, fmt.Errorf("--s3-preview requires --s3-region")
		}
		if options.Limit <= 0 {
			options.Limit = 10
		}
		return options, nil
	}

	if (options.DDL == "") == (options.DDLFile == "") {
		return options, fmt.Errorf("exactly one of --ddl or --ddl-file is required")
	}
	if options.Demo != "" && options.DemoFile != "" {
		return options, fmt.Errorf("--demo and --demo-file are mutually exclusive")
	}
	if options.Config != "" && options.ConfigFile != "" {
		return options, fmt.Errorf("--config and --config-file are mutually exclusive")
	}
	if options.FileSize != "" && options.Partitions != 10 {
		return options, fmt.Errorf("--file-size and --partitions are mutually exclusive")
	}
	if options.TotalSize != "" {
		if _, err := parseFileSize(options.TotalSize); err != nil {
			return options, fmt.Errorf("--total-size: %w", err)
		}
	}
	if options.Rows <= 0 {
		return options, fmt.Errorf("--rows must be greater than 0")
	}
	return options, nil
}

func parseDDL(options Options) ([]config.Column, error) {
	if options.DDLFile != "" {
		fmt.Printf("Reading DDL from file: %s\n", options.DDLFile)
		return ddlparser.ParseFile(options.DDLFile)
	}
	return ddlparser.Parse(options.DDL)
}

func parseDemo(options Options) (map[string]any, error) {
	if options.DemoFile != "" {
		fmt.Printf("Reading demo data from file: %s\n", options.DemoFile)
		return ddlparser.DemoToMapFile(options.DemoFile)
	}
	return ddlparser.DemoToMap(options.Demo)
}

func parseConfigJSON(configStr string) (map[string]any, error) {
	var payload map[string]any
	if err := json.Unmarshal([]byte(configStr), &payload); err != nil {
		return nil, fmt.Errorf("invalid JSON config: %w", err)
	}
	return payload, nil
}

func parseConfigJSONFile(filePath string) (map[string]any, error) {
	content, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("read config file: %w", err)
	}
	return parseConfigJSON(string(content))
}

func loadConfigJSON(options Options) (map[string]any, error) {
	switch {
	case options.ConfigFile != "":
		fmt.Printf("Reading config from file: %s\n", options.ConfigFile)
		return parseConfigJSONFile(options.ConfigFile)
	case options.Config != "":
		return parseConfigJSON(options.Config)
	default:
		return map[string]any{}, nil
	}
}

func buildGeneratorConfig(options Options, configJSON map[string]any) config.GeneratorConfig {
	generatorConfig := config.NewGeneratorConfig()
	generatorConfig.Rows = options.Rows
	generatorConfig.TotalSize = options.TotalSize
	generatorConfig.Partitions = options.Partitions
	generatorConfig.OutputDir = options.Output
	generatorConfig.BatchSize = options.BatchSize
	generatorConfig.Compression = options.Compression
	generatorConfig.PartitionByDate = stringValue(configJSON["partition_by_date"])
	if rawRange, ok := configJSON["datetime_range"].([]any); ok {
		generatorConfig.DatetimeRange = toStringSlice(rawRange)
	}
	if lowCardinality, ok := configJSON["low_cardinality"].(map[string]any); ok {
		generatorConfig.LowCardinalityFields = lowCardinality
	}
	return generatorConfig
}

func buildFieldConfigs(columns []config.Column, configJSON map[string]any) map[string]config.FieldConfig {
	result := make(map[string]config.FieldConfig, len(columns))

	fieldsConfig, _ := configJSON["fields"].(map[string]any)
	globalLowCardinality, _ := configJSON["low_cardinality"].(map[string]any)
	globalDatetimeRange := toStringSliceFromAny(configJSON["datetime_range"])

	for _, column := range columns {
		fieldConfig := config.NewFieldConfig(column.Type)
		for key, value := range column.TypeParams {
			fieldConfig.TypeParams[key] = value
		}
		if length, ok := column.TypeParams["length"]; ok {
			fieldConfig.Length = intPtr(length)
		}

		if rawLowCardinality, ok := globalLowCardinality[column.Name]; ok {
			switch v := rawLowCardinality.(type) {
			case bool:
				fieldConfig.LowCardinality = v
			case map[string]any:
				fieldConfig.LowCardinality = boolValue(v["enabled"])
				fieldConfig.Values = toAnySliceFromAny(v["values"])
				fieldConfig.NullRatio = floatValue(v["null_ratio"])
			}
		}

		if len(globalDatetimeRange) == 2 && isDatetimeType(column.Type) {
			fieldConfig.DateRange = globalDatetimeRange
		}

		if rawField, ok := fieldsConfig[column.Name].(map[string]any); ok {
			applyFieldOverrides(&fieldConfig, rawField)
		}

		if isLogField(column.Name) && fieldConfig.LogType == "" && len(fieldConfig.LogTypeValues) == 0 {
			fieldConfig.LogType = "nginx_access"
		}
		result[column.Name] = fieldConfig
	}

	return result
}

func applyFieldOverrides(fieldConfig *config.FieldConfig, rawField map[string]any) {
	if value, ok := rawField["low_cardinality"]; ok {
		fieldConfig.LowCardinality = boolValue(value)
	}
	if value, ok := rawField["values"]; ok {
		switch values := value.(type) {
		case []any:
			if len(values) > 0 {
				if weighted, ok := values[0].([]any); ok && len(weighted) == 2 {
					fieldConfig.ValuesWithWeights = make([]config.WeightedValue, 0, len(values))
					for _, item := range values {
						pair, ok := item.([]any)
						if !ok || len(pair) != 2 {
							continue
						}
						fieldConfig.ValuesWithWeights = append(fieldConfig.ValuesWithWeights, config.WeightedValue{
							Value:  pair[0],
							Weight: floatValue(pair[1]),
						})
					}
					fieldConfig.LowCardinality = true
				} else {
					fieldConfig.Values = values
				}
			}
		}
	}
	if value, ok := rawField["length"]; ok {
		length := int(floatValue(value))
		fieldConfig.Length = &length
	}
	if value, ok := rawField["range"]; ok {
		fieldConfig.Range = toFloatSlice(value)
	}
	if value, ok := rawField["null_ratio"]; ok {
		fieldConfig.NullRatio = floatValue(value)
	}
	if value, ok := rawField["date_range"]; ok {
		fieldConfig.DateRange = toStringSliceFromAny(value)
	}
	if value, ok := rawField["log_type"]; ok {
		fieldConfig.LogType = stringValue(value)
	}
	if value, ok := rawField["log_types"]; ok {
		switch items := value.(type) {
		case string:
			fieldConfig.LogType = stringValue(items)
		case []string:
			if len(items) == 1 {
				fieldConfig.LogType = items[0]
				break
			}
			fieldConfig.LogTypes = make([]config.WeightedLogType, 0, len(items))
			weight := 1.0 / float64(len(items))
			for _, item := range items {
				fieldConfig.LogTypes = append(fieldConfig.LogTypes, config.WeightedLogType{
					Name:   stringValue(item),
					Weight: weight,
				})
			}
		case []any:
			if len(items) == 1 {
				if single, ok := items[0].(string); ok {
					fieldConfig.LogType = single
					break
				}
			}
			fieldConfig.LogTypes = make([]config.WeightedLogType, 0, len(items))
			for _, item := range items {
				switch pair := item.(type) {
				case []any:
					if len(pair) != 2 {
						continue
					}
					fieldConfig.LogTypes = append(fieldConfig.LogTypes, config.WeightedLogType{
						Name:   stringValue(pair[0]),
						Weight: floatValue(pair[1]),
					})
				case []string:
					if len(pair) != 2 {
						continue
					}
					fieldConfig.LogTypes = append(fieldConfig.LogTypes, config.WeightedLogType{
						Name:   stringValue(pair[0]),
						Weight: floatValue(pair[1]),
					})
				case map[string]any:
					name := stringValue(pair["name"])
					if name == "" {
						name = stringValue(pair["value"])
					}
					if name == "" {
						continue
					}
					weight := floatValue(pair["weight"])
					if weight == 0 {
						weight = 1
					}
					fieldConfig.LogTypes = append(fieldConfig.LogTypes, config.WeightedLogType{
						Name:   name,
						Weight: weight,
					})
				default:
					if s := stringValue(pair); s != "" {
						fieldConfig.LogTypes = append(fieldConfig.LogTypes, config.WeightedLogType{
							Name:   s,
							Weight: 1,
						})
					}
				}
			}
			if len(fieldConfig.LogTypes) == 1 {
				fieldConfig.LogType = fieldConfig.LogTypes[0].Name
				fieldConfig.LogTypes = nil
			}
		}
	}
	if value, ok := rawField["chinese_ratio"]; ok {
		fieldConfig.ChineseRatio = floatValue(value)
	}
	if value, ok := rawField["id_reuse"]; ok {
		if reuse, ok := value.(map[string]any); ok {
			fieldConfig.IDReuse = parseIDReuseConfig(reuse)
		}
	}
	if value, ok := rawField["large_json"]; ok {
		if largeJSON, ok := value.(map[string]any); ok {
			fieldConfig.LargeJSON = parseLargeJSONConfig(largeJSON)
		}
	}
	if value, ok := rawField["large_text"]; ok {
		if largeText, ok := value.(map[string]any); ok {
			fieldConfig.LargeText = parseLargeTextConfig(largeText)
		}
	}
	if value, ok := rawField["daily_time_distribution"]; ok {
		if distribution, ok := value.(map[string]any); ok {
			fieldConfig.DailyTimeDist = parseDailyTimeDistributionConfig(distribution)
		}
	}
}

func parseIDReuseConfig(raw map[string]any) *config.IDReuseConfig {
	reuse := &config.IDReuseConfig{
		Enabled:      true,
		PoolSize:     10000,
		ReuseRatio:   0.3,
		HotRatio:     0.01,
		HotReuseRate: 0.8,
		Format:       "hex32",
		Distribution: "hot",
	}
	if value, ok := raw["enabled"]; ok {
		reuse.Enabled = boolValue(value)
	}
	if value, ok := raw["pool_size"]; ok {
		reuse.PoolSize = int(floatValue(value))
	}
	if value, ok := raw["reuse_ratio"]; ok {
		reuse.ReuseRatio = floatValue(value)
	}
	if value, ok := raw["hot_ratio"]; ok {
		reuse.HotRatio = floatValue(value)
	}
	if value, ok := raw["hot_reuse_rate"]; ok {
		reuse.HotReuseRate = floatValue(value)
	}
	if value, ok := raw["format"]; ok {
		reuse.Format = stringValue(value)
	}
	if value, ok := raw["distribution"]; ok {
		reuse.Distribution = strings.ToLower(stringValue(value))
	}
	if value, ok := raw["values"]; ok {
		reuse.PoolValues = parseWeightedValues(value)
		reuse.PoolWeights = make([]float64, 0, len(reuse.PoolValues))
		for _, item := range reuse.PoolValues {
			reuse.PoolWeights = append(reuse.PoolWeights, item.Weight)
		}
	}
	if value, ok := raw["time_span"]; ok {
		if timeSpan, ok := value.(map[string]any); ok {
			reuse.TimeSpan = parseIDTimeSpanConfig(timeSpan)
		}
	}
	if value, ok := raw["active_hours"]; ok {
		if activeHours, ok := value.(map[string]any); ok {
			reuse.ActiveHours = parseIDActiveHoursConfig(activeHours)
		}
	}
	if value, ok := raw["repeat_distribution"]; ok {
		if distribution, ok := value.(map[string]any); ok {
			reuse.RepeatDist = parseIDRepeatDistributionConfig(distribution)
		}
	}
	if value, ok := raw["trace_group"]; ok {
		if group, ok := value.(map[string]any); ok {
			reuse.TraceGroup = parseIDTraceGroupConfig(group)
		}
	}
	if reuse.PoolSize <= 0 {
		reuse.PoolSize = 10000
	}
	reuse.ReuseRatio = clampRatio(reuse.ReuseRatio)
	reuse.HotRatio = clampRatio(reuse.HotRatio)
	reuse.HotReuseRate = clampRatio(reuse.HotReuseRate)
	if reuse.Format == "" {
		reuse.Format = "hex32"
	}
	if reuse.Distribution == "" {
		reuse.Distribution = "hot"
	}
	return reuse
}

func parseIDTraceGroupConfig(raw map[string]any) *config.IDTraceGroupConfig {
	group := &config.IDTraceGroupConfig{
		Enabled:      true,
		SourceField:  "trace_id",
		TimeField:    "event_time",
		Format:       "chat_%d",
		CycleSources: 100000,
	}
	if value, ok := raw["enabled"]; ok {
		group.Enabled = boolValue(value)
	}
	if value, ok := raw["source_field"]; ok {
		group.SourceField = stringValue(value)
	}
	if value, ok := raw["time_field"]; ok {
		group.TimeField = stringValue(value)
	}
	if value, ok := raw["format"]; ok {
		group.Format = stringValue(value)
	}
	if value, ok := raw["cycle_sources"]; ok {
		group.CycleSources = int64(floatValue(value))
	}
	if value, ok := raw["buckets"]; ok {
		group.Buckets = parseIDTraceGroupBuckets(value)
	}
	if group.SourceField == "" {
		group.SourceField = "trace_id"
	}
	if group.TimeField == "" {
		group.TimeField = "event_time"
	}
	if group.Format == "" {
		group.Format = "chat_%d"
	}
	if group.CycleSources <= 0 {
		group.CycleSources = defaultTraceGroupCycleSources(group.Buckets)
	}
	return group
}

func parseIDTraceGroupBuckets(value any) []config.IDTraceGroupBucket {
	items, ok := value.([]any)
	if !ok {
		return nil
	}
	buckets := make([]config.IDTraceGroupBucket, 0, len(items))
	for _, item := range items {
		bucketMap, ok := item.(map[string]any)
		if !ok {
			continue
		}
		tracesPerID := int64(floatValue(bucketMap["traces_per_chat"]))
		if tracesPerID <= 0 {
			tracesPerID = int64(floatValue(bucketMap["traces_per_id"]))
		}
		if tracesPerID <= 0 {
			tracesPerID = int64(floatValue(bucketMap["count"]))
		}
		weight := floatValue(bucketMap["weight"])
		durationText := stringValue(bucketMap["duration"])
		duration := parseDurationOrDefault(durationText, 24*time.Hour)
		if tracesPerID > 0 && weight > 0 && duration > 0 {
			buckets = append(buckets, config.IDTraceGroupBucket{
				TracesPerID:   tracesPerID,
				Weight:        weight,
				Duration:      durationText,
				DurationNanos: int64(duration),
			})
		}
	}
	return buckets
}

func defaultTraceGroupCycleSources(buckets []config.IDTraceGroupBucket) int64 {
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

func parseIDRepeatDistributionConfig(raw map[string]any) *config.IDRepeatDistributionConfig {
	distribution := &config.IDRepeatDistributionConfig{
		Enabled:   true,
		CycleRows: 0,
	}
	if value, ok := raw["enabled"]; ok {
		distribution.Enabled = boolValue(value)
	}
	if value, ok := raw["cycle_rows"]; ok {
		distribution.CycleRows = int64(floatValue(value))
	}
	if value, ok := raw["buckets"]; ok {
		distribution.Buckets = parseIDRepeatBuckets(value)
	}
	if distribution.CycleRows <= 0 {
		distribution.CycleRows = defaultRepeatCycleRows(distribution.Buckets)
	}
	return distribution
}

func parseIDRepeatBuckets(value any) []config.IDRepeatBucket {
	items, ok := value.([]any)
	if !ok {
		return nil
	}
	buckets := make([]config.IDRepeatBucket, 0, len(items))
	for _, item := range items {
		switch typed := item.(type) {
		case map[string]any:
			count := int64(floatValue(typed["count"]))
			weight := floatValue(typed["weight"])
			if count > 0 && weight > 0 {
				buckets = append(buckets, config.IDRepeatBucket{Count: count, Weight: weight})
			}
		case []any:
			if len(typed) < 2 {
				continue
			}
			count := int64(floatValue(typed[0]))
			weight := floatValue(typed[1])
			if count > 0 && weight > 0 {
				buckets = append(buckets, config.IDRepeatBucket{Count: count, Weight: weight})
			}
		}
	}
	return buckets
}

func defaultRepeatCycleRows(buckets []config.IDRepeatBucket) int64 {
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

func parseIDTimeSpanConfig(raw map[string]any) *config.IDTimeSpanConfig {
	span := &config.IDTimeSpanConfig{
		Enabled:   true,
		Min:       "24h",
		Max:       "48h",
		TimeField: "event_time",
	}
	if value, ok := raw["enabled"]; ok {
		span.Enabled = boolValue(value)
	}
	if value, ok := raw["min"]; ok {
		span.Min = stringValue(value)
	}
	if value, ok := raw["max"]; ok {
		span.Max = stringValue(value)
	}
	if value, ok := raw["time_field"]; ok {
		span.TimeField = stringValue(value)
	}
	minDuration := parseDurationOrDefault(span.Min, 24*time.Hour)
	maxDuration := parseDurationOrDefault(span.Max, minDuration)
	if maxDuration < minDuration {
		maxDuration = minDuration
	}
	span.MinNanos = int64(minDuration)
	span.MaxNanos = int64(maxDuration)
	if span.TimeField == "" {
		span.TimeField = "event_time"
	}
	return span
}

func parseIDActiveHoursConfig(raw map[string]any) *config.IDActiveHoursConfig {
	activeHours := &config.IDActiveHoursConfig{
		Enabled:    true,
		Count:      8,
		CycleHours: 168,
		TimeField:  "event_time",
	}
	if value, ok := raw["enabled"]; ok {
		activeHours.Enabled = boolValue(value)
	}
	if value, ok := raw["count"]; ok {
		activeHours.Count = int64(floatValue(value))
	}
	if value, ok := raw["cycle_hours"]; ok {
		activeHours.CycleHours = int64(floatValue(value))
	}
	if value, ok := raw["time_field"]; ok {
		activeHours.TimeField = stringValue(value)
	}
	if activeHours.Count <= 0 {
		activeHours.Count = 8
	}
	if activeHours.CycleHours <= 0 {
		activeHours.CycleHours = 168
	}
	if activeHours.CycleHours < activeHours.Count {
		activeHours.CycleHours = activeHours.Count
	}
	if activeHours.TimeField == "" {
		activeHours.TimeField = "event_time"
	}
	return activeHours
}

func parseDurationOrDefault(value string, fallback time.Duration) time.Duration {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(trimmed)
	if err == nil {
		return parsed
	}
	if strings.HasSuffix(trimmed, "d") {
		days, err := strconv.ParseFloat(strings.TrimSuffix(trimmed, "d"), 64)
		if err == nil {
			return time.Duration(days * float64(24*time.Hour))
		}
	}
	return fallback
}

func parseLargeJSONConfig(raw map[string]any) *config.LargeJSONConfig {
	largeJSON := &config.LargeJSONConfig{
		Enabled:  true,
		Template: "agent_observation",
		SizeBuckets: []config.SizeBucket{
			{MinBytes: 10 * 1024, MaxBytes: 64 * 1024, Weight: 1},
		},
	}
	if value, ok := raw["enabled"]; ok {
		largeJSON.Enabled = boolValue(value)
	}
	if value, ok := raw["template"]; ok {
		largeJSON.Template = stringValue(value)
	}
	if value, ok := raw["size_buckets"]; ok {
		if buckets := parseSizeBuckets(value); len(buckets) > 0 {
			largeJSON.SizeBuckets = buckets
		}
	}
	return largeJSON
}

func parseLargeTextConfig(raw map[string]any) *config.LargeTextConfig {
	largeText := &config.LargeTextConfig{
		Enabled:  true,
		Template: "agent_log",
		SizeBuckets: []config.SizeBucket{
			{MinBytes: 10 * 1024, MaxBytes: 64 * 1024, Weight: 1},
		},
	}
	if value, ok := raw["enabled"]; ok {
		largeText.Enabled = boolValue(value)
	}
	if value, ok := raw["template"]; ok {
		largeText.Template = stringValue(value)
	}
	if value, ok := raw["size_buckets"]; ok {
		if buckets := parseSizeBuckets(value); len(buckets) > 0 {
			largeText.SizeBuckets = buckets
		}
	}
	return largeText
}

func parseDailyTimeDistributionConfig(raw map[string]any) *config.DailyTimeDistributionConfig {
	distribution := &config.DailyTimeDistributionConfig{
		Enabled:   true,
		PeakStart: "08:00:00",
		PeakEnd:   "16:00:00",
		PeakRatio: 0.8,
	}
	if value, ok := raw["enabled"]; ok {
		distribution.Enabled = boolValue(value)
	}
	if value, ok := raw["peak_start"]; ok {
		distribution.PeakStart = stringValue(value)
	} else if value, ok := raw["start"]; ok {
		distribution.PeakStart = stringValue(value)
	}
	if value, ok := raw["peak_end"]; ok {
		distribution.PeakEnd = stringValue(value)
	} else if value, ok := raw["end"]; ok {
		distribution.PeakEnd = stringValue(value)
	}
	if value, ok := raw["peak_ratio"]; ok {
		distribution.PeakRatio = floatValue(value)
	} else if value, ok := raw["ratio"]; ok {
		distribution.PeakRatio = floatValue(value)
	}
	distribution.PeakRatio = clampRatio(distribution.PeakRatio)
	distribution.PeakStartSec = parseTimeOfDaySeconds(distribution.PeakStart, 8*3600)
	distribution.PeakEndSec = parseTimeOfDaySeconds(distribution.PeakEnd, 16*3600)
	if distribution.PeakEndSec <= distribution.PeakStartSec {
		distribution.PeakStartSec = 8 * 3600
		distribution.PeakEndSec = 16 * 3600
	}
	return distribution
}

func parseTimeOfDaySeconds(value string, fallback int) int {
	parts := strings.Split(strings.TrimSpace(value), ":")
	if len(parts) < 2 || len(parts) > 3 {
		return fallback
	}
	hour, err := strconv.Atoi(parts[0])
	if err != nil {
		return fallback
	}
	minute, err := strconv.Atoi(parts[1])
	if err != nil {
		return fallback
	}
	second := 0
	if len(parts) == 3 {
		parsed, err := strconv.Atoi(parts[2])
		if err != nil {
			return fallback
		}
		second = parsed
	}
	if hour < 0 || hour > 23 || minute < 0 || minute > 59 || second < 0 || second > 59 {
		return fallback
	}
	return hour*3600 + minute*60 + second
}

func parseSizeBuckets(value any) []config.SizeBucket {
	items, ok := value.([]any)
	if !ok {
		return nil
	}
	buckets := make([]config.SizeBucket, 0, len(items))
	for _, item := range items {
		switch bucket := item.(type) {
		case map[string]any:
			minBytes := parseSizeOrDefault(bucket["min"], 0)
			maxBytes := parseSizeOrDefault(bucket["max"], minBytes)
			weight := floatValue(bucket["weight"])
			if weight == 0 {
				weight = 1
			}
			if maxBytes < minBytes {
				maxBytes = minBytes
			}
			if maxBytes > 0 {
				buckets = append(buckets, config.SizeBucket{MinBytes: minBytes, MaxBytes: maxBytes, Weight: weight})
			}
		case []any:
			if len(bucket) < 3 {
				continue
			}
			minBytes := parseSizeOrDefault(bucket[0], 0)
			maxBytes := parseSizeOrDefault(bucket[1], minBytes)
			weight := floatValue(bucket[2])
			if weight == 0 {
				weight = 1
			}
			if maxBytes < minBytes {
				maxBytes = minBytes
			}
			if maxBytes > 0 {
				buckets = append(buckets, config.SizeBucket{MinBytes: minBytes, MaxBytes: maxBytes, Weight: weight})
			}
		}
	}
	return buckets
}

func parseSizeOrDefault(value any, fallback int) int {
	switch v := value.(type) {
	case string:
		parsed, err := parseFileSize(v)
		if err != nil {
			return fallback
		}
		return parsed
	case float64, float32, int, int64, json.Number:
		return int(floatValue(v))
	default:
		return fallback
	}
}

func parseWeightedValues(value any) []config.WeightedValue {
	items, ok := value.([]any)
	if !ok {
		return nil
	}
	values := make([]config.WeightedValue, 0, len(items))
	for _, item := range items {
		switch typed := item.(type) {
		case []any:
			if len(typed) != 2 {
				continue
			}
			values = append(values, config.WeightedValue{Value: typed[0], Weight: floatValue(typed[1])})
		case map[string]any:
			value := typed["value"]
			if value == nil {
				value = typed["id"]
			}
			if value == nil {
				continue
			}
			weight := floatValue(typed["weight"])
			if weight == 0 {
				weight = 1
			}
			values = append(values, config.WeightedValue{Value: value, Weight: weight})
		default:
			values = append(values, config.WeightedValue{Value: typed, Weight: 1})
		}
	}
	return values
}

func clampRatio(value float64) float64 {
	if value < 0 {
		return 0
	}
	if value > 1 {
		return 1
	}
	return value
}

func planPartitions(options Options, generatorConfig config.GeneratorConfig, columns []config.Column) (int, int, [][]string, error) {
	if generatorConfig.PartitionByDate != "" && len(generatorConfig.DatetimeRange) == 2 {
		startDate, err := parsePartitionDateBoundary(generatorConfig.DatetimeRange[0])
		if err != nil {
			return 0, 0, nil, err
		}
		endDate, err := parsePartitionDateBoundary(generatorConfig.DatetimeRange[1])
		if err != nil {
			return 0, 0, nil, err
		}
		startDate = startDate.Truncate(24 * time.Hour)
		endDate = endDate.Truncate(24 * time.Hour)
		if endDate.Before(startDate) {
			return 0, 0, nil, fmt.Errorf("datetime_range end date must be on or after start date")
		}

		totalDays := int(endDate.Sub(startDate).Hours()/24) + 1
		numPartitions := maxInt(1, options.Partitions)
		if numPartitions > totalDays {
			numPartitions = totalDays
		}

		rowsPerFile := maxInt(1, int(math.Ceil(float64(options.Rows)/float64(numPartitions))))
		partitionDates := make([][]string, 0, numPartitions)
		baseDaysPerPartition := totalDays / numPartitions
		remainderDays := totalDays % numPartitions
		partitionStart := startDate

		for idx := 0; idx < numPartitions; idx++ {
			spanDays := baseDaysPerPartition
			if idx < remainderDays {
				spanDays++
			}
			if spanDays <= 0 {
				spanDays = 1
			}

			partitionEnd := partitionStart.AddDate(0, 0, spanDays-1)
			partitionDates = append(partitionDates, []string{
				partitionStart.Format("2006-01-02"),
				partitionEnd.Format("2006-01-02"),
			})
			partitionStart = partitionEnd.AddDate(0, 0, 1)
		}
		return numPartitions, rowsPerFile, partitionDates, nil
	}

	if options.FileSize != "" {
		targetSize, err := parseFileSize(options.FileSize)
		if err != nil {
			return 0, 0, nil, err
		}
		rowSize := estimateRowSize(columns)
		rowsPerFile := maxInt(1, targetSize/rowSize)
		numPartitions := int(math.Ceil(float64(options.Rows) / float64(rowsPerFile)))
		return numPartitions, rowsPerFile, nil, nil
	}

	rowsPerFile := maxInt(1, options.Rows/options.Partitions)
	return options.Partitions, rowsPerFile, nil, nil
}

func parsePartitionDateBoundary(value string) (time.Time, error) {
	for _, layout := range []string{
		"2006-01-02 15:04:05.999999",
		"2006-01-02 15:04:05.999",
		"2006-01-02 15:04:05",
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02",
	} {
		if parsed, err := time.Parse(layout, strings.TrimSpace(value)); err == nil {
			return parsed, nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported datetime_range value: %s", value)
}

func parseFileSize(sizeStr string) (int, error) {
	sizeStr = strings.TrimSpace(strings.ToUpper(sizeStr))
	units := map[string]int{
		"B":  1,
		"KB": 1024,
		"MB": 1024 * 1024,
		"GB": 1024 * 1024 * 1024,
		"TB": 1024 * 1024 * 1024 * 1024,
	}

	for _, unit := range []string{"TB", "GB", "MB", "KB", "B"} {
		if strings.HasSuffix(sizeStr, unit) {
			number := strings.TrimSpace(strings.TrimSuffix(sizeStr, unit))
			value, err := strconv.ParseFloat(number, 64)
			if err != nil {
				return 0, fmt.Errorf("invalid file size: %s", sizeStr)
			}
			return int(value * float64(units[unit])), nil
		}
	}

	value, err := strconv.Atoi(sizeStr)
	if err != nil {
		return 0, fmt.Errorf("invalid file size: %s", sizeStr)
	}
	return value, nil
}

func applyTotalSizeRows(options *Options, columns []config.Column) error {
	totalSize, err := parseFileSize(options.TotalSize)
	if err != nil {
		return fmt.Errorf("parse total size: %w", err)
	}
	rowSize := maxInt(1, estimateRowSize(columns))
	rows := int(math.Ceil(float64(totalSize) / float64(rowSize)))
	if rows <= 0 {
		rows = 1
	}
	options.Rows = rows
	fmt.Printf("Resolved --total-size %s to --rows %d using estimated row size %d bytes\n", options.TotalSize, options.Rows, rowSize)
	return nil
}

func estimateRowSize(columns []config.Column) int {
	total := 0
	for _, col := range columns {
		switch strings.ToUpper(col.Type) {
		case "BIGINT":
			total += 8
		case "INT", "INTEGER":
			total += 4
		case "SMALLINT":
			total += 2
		case "TINYINT", "BOOLEAN":
			total += 1
		case "DECIMAL":
			total += 16
		case "FLOAT", "DOUBLE", "DATETIME", "TIMESTAMP":
			total += 8
		case "DATE":
			total += 4
		case "VARCHAR", "CHAR":
			length := 64
			if v, ok := col.TypeParams["length"]; ok {
				length = v
			}
			total += length * 2
		default:
			total += 32
		}
	}
	return int(float64(total) * 1.2)
}

func writeToDorisInBatches(dorisWriter *writer.DorisWriter, rows []map[string]any, batchSize int, rawHeaders []string, debug bool) error {
	if batchSize <= 0 {
		batchSize = 10000
	}
	headers, err := parseStreamLoadHeaders(rawHeaders)
	if err != nil {
		return err
	}
	for start := 0; start < len(rows); start += batchSize {
		end := minInt(len(rows), start+batchSize)
		result, err := dorisWriter.WriteBatchWithHeaders(stripInternalFields(rows[start:end]), headers)
		if err != nil {
			return err
		}
		if debug {
			logStreamLoadResult(result)
		}
		if status := stringValue(result.Payload["Status"]); status != "" && status != "Success" {
			return fmt.Errorf("doris stream load failed: http=%s status=%s payload=%s", result.HTTPStatus, status, result.Body)
		}
	}
	return nil
}

type partitionWriter interface {
	WritePartitioned(data []map[string]any, baseFilename string, partitionIdx int) (string, error)
	WritePartitionedWithSuffix(data []map[string]any, baseFilename string, partitionIdx int, suffix string) (string, error)
}

func writePartitionRows(outputWriter partitionWriter, rows []map[string]any, baseFilename string, partitionIdx int, fieldConfigs map[string]config.FieldConfig) ([]string, error) {
	splitField := logTypeSplitField(fieldConfigs)
	if splitField == "" {
		filename, err := outputWriter.WritePartitioned(stripInternalFields(rows), baseFilename, partitionIdx)
		if err != nil {
			return nil, err
		}
		return []string{filename}, nil
	}

	grouped := groupRowsByGeneratedLogType(rows, splitField)
	suffixes := make([]string, 0, len(grouped))
	for suffix := range grouped {
		suffixes = append(suffixes, suffix)
	}
	sort.Strings(suffixes)

	filenames := make([]string, 0, len(suffixes))
	for _, suffix := range suffixes {
		filename, err := outputWriter.WritePartitionedWithSuffix(stripInternalFields(grouped[suffix]), baseFilename, partitionIdx, suffix)
		if err != nil {
			return nil, err
		}
		filenames = append(filenames, filename)
	}
	return filenames, nil
}

func logTypeSplitField(fieldConfigs map[string]config.FieldConfig) string {
	fields := make([]string, 0, len(fieldConfigs))
	for fieldName, fieldConfig := range fieldConfigs {
		if !isLogField(fieldName) {
			continue
		}
		if len(fieldConfig.LogTypes) > 1 || len(fieldConfig.LogTypeValues) > 1 {
			fields = append(fields, fieldName)
		}
	}
	sort.Strings(fields)
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

func groupRowsByGeneratedLogType(rows []map[string]any, fieldName string) map[string][]map[string]any {
	metadataKey := factory.LogTypeMetadataKey(fieldName)
	grouped := map[string][]map[string]any{}
	for _, row := range rows {
		suffix := sanitizeFilenameSuffix(stringValue(row[metadataKey]))
		if suffix == "" {
			suffix = "unknown"
		}
		grouped[suffix] = append(grouped[suffix], row)
	}
	return grouped
}

func stripInternalFields(rows []map[string]any) []map[string]any {
	result := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		clean := make(map[string]any, len(row))
		for key, value := range row {
			if strings.HasPrefix(key, "__dg_internal_") {
				continue
			}
			clean[key] = value
		}
		result = append(result, clean)
	}
	return result
}

func sanitizeFilenameSuffix(value string) string {
	value = strings.TrimSpace(strings.ToLower(value))
	if value == "" {
		return ""
	}
	builder := strings.Builder{}
	lastUnderscore := false
	for _, r := range value {
		switch {
		case unicode.IsLetter(r) || unicode.IsDigit(r):
			builder.WriteRune(r)
			lastUnderscore = false
		case r == '_' || r == '-' || r == '.':
			if !lastUnderscore {
				builder.WriteRune('_')
				lastUnderscore = true
			}
		default:
			if !lastUnderscore {
				builder.WriteRune('_')
				lastUnderscore = true
			}
		}
	}
	return strings.Trim(builder.String(), "_")
}

func printProgress(current, total int, start time.Time) {
	elapsed := time.Since(start).Seconds()
	if elapsed <= 0 {
		elapsed = 1
	}
	rate := float64(current) / elapsed
	pct := float64(current) * 100 / float64(total)
	fmt.Printf("\rProgress: %d/%d (%.2f%%) - %.0f rows/sec", current, total, pct, rate)
}

func printStreamLoadProgress(generated, loaded, total int64, start time.Time) {
	elapsed := time.Since(start).Seconds()
	if elapsed <= 0 {
		elapsed = 1
	}
	rate := float64(loaded) / elapsed
	pct := float64(loaded) * 100 / float64(total)
	fmt.Printf("\rStream Load: generated=%d loaded=%d/%d (%.2f%%) - %.0f loaded rows/sec", generated, loaded, total, pct, rate)
}

func logStreamLoadResult(result writer.StreamLoadResult) {
	payload := result.Body
	if payload == "" && result.Payload != nil {
		if bytes, err := json.Marshal(result.Payload); err == nil {
			payload = string(bytes)
		}
	}
	fmt.Printf(
		"\nStream Load response: http=%s status=%s payload=%s\n",
		result.HTTPStatus,
		stringValue(result.Payload["Status"]),
		payload,
	)
}

func floatValue(value any) float64 {
	switch v := value.(type) {
	case float64:
		return v
	case float32:
		return float64(v)
	case int:
		return float64(v)
	case int64:
		return float64(v)
	case json.Number:
		parsed, _ := v.Float64()
		return parsed
	default:
		return 0
	}
}

func boolValue(value any) bool {
	switch v := value.(type) {
	case bool:
		return v
	case string:
		return strings.EqualFold(v, "true")
	default:
		return false
	}
}

func stringValue(value any) string {
	if value == nil {
		return ""
	}
	switch v := value.(type) {
	case string:
		return v
	default:
		return fmt.Sprintf("%v", v)
	}
}

func toFloatSlice(value any) []float64 {
	items, ok := value.([]any)
	if !ok {
		return nil
	}
	result := make([]float64, 0, len(items))
	for _, item := range items {
		result = append(result, floatValue(item))
	}
	return result
}

func toStringSlice(items []any) []string {
	result := make([]string, 0, len(items))
	for _, item := range items {
		result = append(result, stringValue(item))
	}
	return result
}

func toStringSliceFromAny(value any) []string {
	items, ok := value.([]any)
	if !ok {
		return nil
	}
	return toStringSlice(items)
}

func toAnySliceFromAny(value any) []any {
	items, ok := value.([]any)
	if !ok {
		return nil
	}
	return items
}

func isDatetimeType(columnType string) bool {
	switch strings.ToUpper(columnType) {
	case "DATETIME", "TIMESTAMP", "DATE":
		return true
	default:
		return false
	}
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

func minInt(left, right int) int {
	if left < right {
		return left
	}
	return right
}

func maxInt(left, right int) int {
	if left > right {
		return left
	}
	return right
}
