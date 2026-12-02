package stslogarchiveexporter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/plog"
)

type objectStore interface {
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

type archiveWriter struct {
	cfg   Config
	store objectStore
}

type manifestFile struct {
	Key               string `json:"key"`
	SHA256            string `json:"sha256"`
	Bytes             int    `json:"bytes"`
	Rows              int    `json:"rows"`
	MinQueryUnixNano  uint64 `json:"min_query_unix_nano"`
	MaxQueryUnixNano  uint64 `json:"max_query_unix_nano"`
	MissingQueryTimes int    `json:"missing_query_times"`
}

type manifest struct {
	SchemaVersion    string         `json:"schema_version"`
	PolicyVersion    string         `json:"policy_version"`
	BatchID          string         `json:"batch_id"`
	IngestedUnixNano int64          `json:"ingested_unix_nano"`
	Rows             int            `json:"rows"`
	Files            []manifestFile `json:"files"`
}

func (w *archiveWriter) start(ctx context.Context, _ component.Host) error {
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(w.cfg.Region))
	if err != nil {
		return errors.New("cannot initialize archive credentials")
	}
	// The exporterhelper request deadline bounds all SDK attempts and verification.
	cfg.RetryMaxAttempts = 1
	w.store = s3.NewFromConfig(cfg, func(options *s3.Options) {
		options.UsePathStyle = w.cfg.ForcePathStyle
		if w.cfg.Endpoint != "" {
			options.BaseEndpoint = aws.String(w.cfg.Endpoint)
		}
	})
	return nil
}

func (w *archiveWriter) pushLogs(ctx context.Context, data plog.Logs) error {
	ingested, ok := ctx.Value(receiptTimeKey{}).(time.Time)
	if !ok {
		return errors.New("missing archive receipt time")
	}
	batchID := uuid.NewString()
	base := fmt.Sprintf("%s/%s/%s", w.cfg.Prefix, ingested.Format(time.DateOnly), batchID)
	commit := manifest{schemaVersion, policyVersion, batchID, ingested.UnixNano(), 0, []manifestFile{}}
	rows := make([]archiveRow, 0, min(w.cfg.MaxRecordsPerFile, data.LogRecordCount()))
	rowBytes := 0
	publish := func() error {
		if len(rows) == 0 {
			return nil
		}
		if err := w.publishRows(ctx, base, rows, &commit); err != nil {
			return err
		}
		clear(rows)
		rows, rowBytes = rows[:0], 0
		return nil
	}
	for _, resource := range data.ResourceLogs().All() {
		for _, scope := range resource.ScopeLogs().All() {
			for _, record := range scope.LogRecords().All() {
				if err := ctx.Err(); err != nil {
					return err
				}
				if isObserverTopology(scope.Scope().Name(), record) {
					continue
				}
				row, size, err := makeRow(resource, scope, record, batchID, int64(commit.Rows+len(rows)), ingested.UnixNano())
				if err != nil {
					return consumererror.NewPermanent(err)
				}
				if size > w.cfg.MaxBytesPerFile {
					return consumererror.NewPermanent(errors.New("archive record exceeds max_bytes_per_file"))
				}
				if len(rows) != 0 && (len(rows) >= w.cfg.MaxRecordsPerFile || size > w.cfg.MaxBytesPerFile-rowBytes) {
					if err := publish(); err != nil {
						return err
					}
				}
				rows, rowBytes = append(rows, row), rowBytes+size
			}
		}
	}
	if err := publish(); err != nil {
		return err
	}
	body, err := json.Marshal(commit)
	if err != nil {
		return errors.New("cannot encode archive manifest")
	}
	if err := w.putImmutable(ctx, base+"/manifest.json", body, "application/json"); err != nil {
		return errors.New("archive manifest publication failed")
	}
	return nil
}

func (w *archiveWriter) publishRows(ctx context.Context, base string, rows []archiveRow, commit *manifest) error {
	body, err := encodeRows(rows)
	if err != nil {
		return err
	}
	if len(body) > w.cfg.MaxBytesPerFile {
		if len(rows) == 1 {
			return consumererror.NewPermanent(errors.New("archive record exceeds encoded file limit"))
		}
		middle := len(rows) / 2
		if err := w.publishRows(ctx, base, rows[:middle], commit); err != nil {
			return err
		}
		return w.publishRows(ctx, base, rows[middle:], commit)
	}
	key := fmt.Sprintf("%s/data-%06d.parquet", base, len(commit.Files))
	if err := w.putImmutable(ctx, key, body, "application/vnd.apache.parquet"); err != nil {
		return errors.New("archive data publication failed")
	}
	file := manifestFile{Key: key, SHA256: checksum(body), Bytes: len(body), Rows: len(rows)}
	for _, row := range rows {
		timestamp := row.SourceUnixNano
		if timestamp == 0 {
			timestamp = row.ObservedUnixNano
		}
		if timestamp == 0 {
			file.MissingQueryTimes++
			continue
		}
		if file.MinQueryUnixNano == 0 || timestamp < file.MinQueryUnixNano {
			file.MinQueryUnixNano = timestamp
		}
		file.MaxQueryUnixNano = max(file.MaxQueryUnixNano, timestamp)
	}
	commit.Files = append(commit.Files, file)
	commit.Rows += len(rows)
	return nil
}

func checksum(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func (w *archiveWriter) putImmutable(ctx context.Context, key string, body []byte, contentType string) error {
	sum := sha256.Sum256(body)
	_, _ = w.store.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(w.cfg.Bucket), Key: aws.String(key), Body: bytes.NewReader(body),
		ContentType: aws.String(contentType), IfNoneMatch: aws.String("*"),
		ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(sum[:])),
	})
	// Re-read even after a failed PUT: a lost response or identical pre-existing object is safe.
	object, err := w.store.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(w.cfg.Bucket), Key: aws.String(key)})
	if err != nil {
		return errors.New("archive object verification unavailable")
	}
	defer object.Body.Close()
	return verifyObject(object.Body, body)
}

func verifyObject(reader io.Reader, expected []byte) error {
	var buf [32 * 1024]byte
	for len(expected) > 0 {
		chunk := buf[:min(len(buf), len(expected))]
		if _, err := io.ReadFull(reader, chunk); err != nil || !bytes.Equal(chunk, expected[:len(chunk)]) {
			return errors.New("archive object integrity conflict")
		}
		expected = expected[len(chunk):]
	}
	if _, err := io.ReadFull(reader, buf[:1]); err != io.EOF {
		return errors.New("archive object verification did not end at expected length")
	}
	return nil
}
