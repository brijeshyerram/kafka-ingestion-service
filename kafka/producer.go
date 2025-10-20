package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"kafka-ingestion-server/config"
	"kafka-ingestion-server/models"
	"kafka-ingestion-server/s3dumper"

	"github.com/confluentinc/confluent-kafka-go/kafka"
)

// ProducerWrapper wraps the confluent kafka producer and handles batch sending with fallback to S3.
type ProducerWrapper struct {
	cfg     *config.Config
	prod    *kafka.Producer
	topic   string
	s3      *s3dumper.S3Dumper
	wg      sync.WaitGroup
	errCh   chan error
	evCh    chan kafka.Event
	closeCh chan struct{}
}

func NewProducer(cfg *config.Config, s3 *s3dumper.S3Dumper) (*ProducerWrapper, error) {
	if len(cfg.KafkaBrokers) == 0 {
		return nil, fmt.Errorf("no kafka brokers provided")
	}
	pcfg := &kafka.ConfigMap{
		"bootstrap.servers":            cfg.KafkaBrokers,
		"queue.buffering.max.messages": 1000000,
		"queue.buffering.max.ms":       5,
		"enable.idempotence":           true,
		"compression.type":             "lz4",
		"acks":                         "all",
	}
	p, err := kafka.NewProducer(pcfg)
	if err != nil {
		return nil, err
	}

	pw := &ProducerWrapper{
		cfg:     cfg,
		prod:    p,
		topic:   cfg.KafkaTopic,
		s3:      s3,
		errCh:   make(chan error, 100),
		evCh:    make(chan kafka.Event, 10000),
		closeCh: make(chan struct{}),
	}
	// start background event handler
	go pw.eventLoop()
	return pw, nil
}

func (pw *ProducerWrapper) Close() {
	close(pw.closeCh)
	pw.prod.Close()
}

func (pw *ProducerWrapper) eventLoop() {
	for {
		select {
		case <-pw.closeCh:
			return
		default:
			ev := pw.prod.Events()
			select {
			case e := <-ev:
				pw.handleEvent(e)
			case <-time.After(200 * time.Millisecond):
			}
		}
	}
}

func (pw *ProducerWrapper) handleEvent(ev kafka.Event) {
	switch e := ev.(type) {
	case *kafka.Message:
		if e.TopicPartition.Error != nil {
			// log delivery error
			log.Printf("delivery failed: %v", e.TopicPartition.Error)
		} else {
			log.Printf("Delived message successfully")
		}
	default:
		// other events can be handled if needed
		_ = e
	}
}

func (pw *ProducerWrapper) SendBatch(ctx context.Context, batch []*models.Message) {
	if len(batch) == 0 {
		return
	}

	for _, m := range batch {
		var payload []byte
		if m.Raw != nil {
			payload = m.Raw
		} else {
			b, err := json.Marshal(m.Payload)
			if err != nil {
				log.Printf("marshal error: %v", err)
				continue
			}
			payload = b
		}

		msg := &kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: &pw.topic, Partition: kafka.PartitionAny},
			Value:          payload,
		}

		// try produce with limited blocking if queue full
		produceErr := pw.prod.Produce(msg, nil)
		if produceErr != nil {
			// if produce error, fallback to S3 for this message
			log.Printf("produce error: %v, falling back to s3", produceErr)
			if pw.s3 != nil {
				if err := pw.s3.Dump(ctx, []*models.Message{m}); err != nil {
					log.Printf("s3 dump failed: %v", err)
				}
			}
		}
	}
}

// Flush waits for outstanding messages to be delivered up to timeout ms
func (pw *ProducerWrapper) Flush(timeoutMs int) int {
	return pw.prod.Flush(timeoutMs)
}
