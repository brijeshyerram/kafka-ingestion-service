package worker

import (
	"context"
	"log"
	"sync"

	"kafka-ingestion-server/config"
	"kafka-ingestion-server/kafka"
	"kafka-ingestion-server/models"
	"kafka-ingestion-server/util"
)

type Ingestor struct {
	cfg     *config.Config
	prod    *kafka.ProducerWrapper
	inputCh chan *models.Message
	wg      sync.WaitGroup
	cancel  context.CancelFunc
	ctx     context.Context
}

func NewIngestor(cfg *config.Config, prod *kafka.ProducerWrapper) *Ingestor {
	ctx, cancel := context.WithCancel(context.Background())
	ing := &Ingestor{
		cfg:     cfg,
		prod:    prod,
		inputCh: make(chan *models.Message, cfg.MaxInflight),
		cancel:  cancel,
		ctx:     ctx,
	}
	ing.startWorkers()
	return ing
}

func (i *Ingestor) startWorkers() {
	for w := 0; w < i.cfg.WorkerCount; w++ {
		i.wg.Add(1)
		go func(id int) {
			defer i.wg.Done()
			i.runWorker(id)
		}(w)
	}
}

func (i *Ingestor) runWorker(id int) {
	batcher := util.NewBatcher(i.cfg.BatchSize, i.cfg.FlushInterval)
	defer func() {
		if batch := batcher.Flush(); len(batch) > 0 {
			i.prod.SendBatch(i.ctx, batch)
		}
	}()

	for {
		select {
		case <-i.ctx.Done():
			return
		case msg, ok := <-i.inputCh:
			if !ok {
				return
			}
			if batcher.Add(msg) {
				batch := batcher.Flush()
				i.prod.SendBatch(i.ctx, batch)
			}
		case <-batcher.Tick():
			// flush interval elapsed
			if batch := batcher.Flush(); len(batch) > 0 {
				i.prod.SendBatch(i.ctx, batch)
			}
		}
	}
}

func (i *Ingestor) Submit(msg *models.Message) {
	select {
	case i.inputCh <- msg:
		// enqueued successfully
	default:
		// buffer is full → push this single message as a forced batch
		log.Println("ingestor buffer full, sending message directly to Kafka")
		i.prod.SendBatch(i.ctx, []*models.Message{msg})
	}
}

func (i *Ingestor) Stop() {
	i.cancel()
	close(i.inputCh)
	i.wg.Wait()
}
