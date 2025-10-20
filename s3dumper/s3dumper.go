package s3dumper

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"path"
	"time"

	"kafka-ingestion-server/config"
	"kafka-ingestion-server/models"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

type S3Dumper struct {
	client *s3.Client
	bucket string
	region string
}

func NewS3Dumper(ctx context.Context, cfg *config.Config) (*S3Dumper, error) {
	if cfg.S3Bucket == "" {
		return nil, nil
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, err
	}
	client := s3.NewFromConfig(awsCfg)
	return &S3Dumper{
		client: client,
		bucket: cfg.S3Bucket,
		region: cfg.AWSRegion,
	}, nil
}

// Dump writes messages as JSON to S3 under an hour-based prefix.
func (d *S3Dumper) Dump(ctx context.Context, msgs []*models.Message) error {
	if d == nil {
		return fmt.Errorf("s3 dumper not configured")
	}
	if len(msgs) == 0 {
		return nil
	}
	now := time.Now().UTC()
	prefix := path.Join(
		fmt.Sprintf("%04d", now.Year()),
		fmt.Sprintf("%02d", int(now.Month())),
		fmt.Sprintf("%02d", now.Day()),
		fmt.Sprintf("%02d", now.Hour()),
	)
	filename := fmt.Sprintf("ingest-%d-%d.ndjson", now.UnixNano(), time.Now().UnixNano()%1000)

	var buf bytes.Buffer
	for _, m := range msgs {
		var b []byte
		if m.Raw != nil {
			b = m.Raw
		} else {
			bp, err := json.Marshal(m.Payload)
			if err != nil {
				continue
			}
			b = bp
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}

	key := path.Join(prefix, filename)

	_, err := d.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &d.bucket,
		Key:    &key,
		Body:   bytes.NewReader(buf.Bytes()),
	})
	if err != nil {
		log.Printf("s3 putobject err: %v", err)
		return err
	}
	log.Printf("dumped %d messages to s3://%s/%s", len(msgs), d.bucket, key)
	return nil
}

func (d *S3Dumper) Close(ctx context.Context) error {
	return nil
}
