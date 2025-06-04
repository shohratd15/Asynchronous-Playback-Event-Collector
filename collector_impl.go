package homework_5_1

import (
	"context"
	"errors"
	"homework_5_1/model"
	"homework_5_1/stats"
	"sync"
	"sync/atomic"
	"time"
)

type MyEventCollector struct {
	enrichClient EnrichClient

	processedEventsTotal uint64
	collectorStartTime   time.Time
}

func NewMyEventCollector() *MyEventCollector {
	return &MyEventCollector{
		collectorStartTime: time.Now(),
	}
}

// nolint: gochecknoinits
func init() {
	CurrentCollector = NewMyEventCollector()
}

func (c *MyEventCollector) WithEnrichClient(client EnrichClient) EventCollector {
	c.enrichClient = client
	return c
}

func (c *MyEventCollector) Handle(events []*model.PlaybackEvent) (Operation, error) {
	const enrichTimeout = 5 * time.Second

	if c.enrichClient == nil {
		return nil, errors.New("EnrichClient is not installed")
	}

	if len(events) == 0 {
		return NewMyOperation(0, c), nil
	}

	op := NewMyOperation(uint64(len(events)), c)

	go func() {
		defer close(op.progressChan)
		defer close(op.doneChan)

		var wg sync.WaitGroup
		ticker := time.NewTicker(time.Second)

		defer ticker.Stop()

		go func() {
			for range ticker.C {
				processed := atomic.LoadUint64(&op.processedEventsInBatch)
				if op.totalEventsInBatch > 0 {
					progress := uint8(float64(processed) * 100 / float64(op.totalEventsInBatch))
					select {
					case op.progressChan <- progress:
					default:
					}
				} else {
					select {
					case op.progressChan <- 100:
					default:
					}
				}
			}
		}()

		for _, event := range events {
			wg.Add(1)

			go func(e *model.PlaybackEvent) {
				defer wg.Done()

				ctx, cancel := context.WithTimeout(context.Background(), enrichTimeout)
				defer cancel()

				region, _, err := c.enrichClient.GetRegion(ctx, e.UserID)
				if err == nil {
					e.Region = region
				}

				modelName, _, err := c.enrichClient.GetModel(ctx, e.DeviceType)
				if err == nil {
					e.Model = modelName
				}

				atomic.AddUint64(&op.processedEventsInBatch, 1)
				atomic.AddUint64(&c.processedEventsTotal, 1)
			}(event)
		}

		wg.Wait()

		select {
		case op.progressChan <- 100:
		default:
		}

		op.operationEndTime = time.Now()
		op.resultMutex.Lock()
		op.result.HandledEvents = op.processedEventsInBatch
		op.result.Elapsed = op.operationEndTime.Sub(op.operationStartTime)
		op.resultMutex.Unlock()
	}()

	return op, nil
}

func (c *MyEventCollector) Stats() (*stats.Stats, error) {
	processed := atomic.LoadUint64(&c.processedEventsTotal)
	elapsed := time.Since(c.collectorStartTime)

	speed := 0.0
	if elapsed > 0 {
		speed = float64(processed) / elapsed.Seconds()
	}

	return &stats.Stats{
		TotalEvents:     processed,
		ProcessedPerSec: speed,
	}, nil
}

type MyOperation struct {
	progressChan chan uint8
	doneChan     chan struct{}

	result      *OperationResult
	resultMutex sync.RWMutex

	parentCollector *MyEventCollector

	totalEventsInBatch     uint64
	processedEventsInBatch uint64
	operationStartTime     time.Time
	operationEndTime       time.Time
}

func NewMyOperation(totalEvents uint64, parent *MyEventCollector) *MyOperation {
	return &MyOperation{
		progressChan:       make(chan uint8),
		doneChan:           make(chan struct{}),
		totalEventsInBatch: totalEvents,
		parentCollector:    parent,
		operationStartTime: time.Now(),
		result:             &OperationResult{},
	}
}

func (op *MyOperation) ProgressChan() <-chan uint8 {
	return op.progressChan
}

func (op *MyOperation) Done() chan struct{} {
	return op.doneChan
}

func (op *MyOperation) Stats() (*stats.Stats, error) {
	return op.parentCollector.Stats()
}

func (op *MyOperation) Result() *OperationResult {
	return op.result
}
