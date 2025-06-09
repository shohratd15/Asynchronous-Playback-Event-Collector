package homework_5_1

import (
	"context"
	"fmt"
	"homework_5_1/model"
	"homework_5_1/stats"
	"sync"
	"sync/atomic"
	"time"
)

type MyEventCollector struct {
	enrichClient EnrichClient

	processedEventsTotal atomic.Uint64
	collectorStartTime   time.Time
}

func NewMyEventCollector() *MyEventCollector {
	return &MyEventCollector{
		collectorStartTime: time.Now(),
	}
}

//nolint:gochecknoinits // The init function is used here to set up a global EventCollector instance for easy access.
func init() {
	CurrentCollector = NewMyEventCollector()
}

func (c *MyEventCollector) WithEnrichClient(client EnrichClient) EventCollector {
	c.enrichClient = client
	return c
}

type MyOperation struct {
	progressChan chan uint8
	doneChan     chan struct{}

	getCollectorStatsFunc func() (*stats.Stats, error)

	totalEventsInBatch     uint64
	processedEventsInBatch atomic.Uint64
	operationStartTime     time.Time
	operationEndTime       time.Time
}

func NewMyOperation(totalEvents uint64, getStatsFunc func() (*stats.Stats, error)) *MyOperation {
	return &MyOperation{
		progressChan:          make(chan uint8),
		doneChan:              make(chan struct{}),
		totalEventsInBatch:    totalEvents,
		getCollectorStatsFunc: getStatsFunc,
		operationStartTime:    time.Now(),
	}
}

func (op *MyOperation) ProgressChan() <-chan uint8 {
	return op.progressChan
}

func (op *MyOperation) Done() chan struct{} {
	return op.doneChan
}

func (op *MyOperation) Stats() (*stats.Stats, error) {
	if op.getCollectorStatsFunc != nil {
		return op.getCollectorStatsFunc()
	}

	return nil, fmt.Errorf("collector stats function not set for operation")
}

func (op *MyOperation) Result() *OperationResult {
	return &OperationResult{
		HandledEvents: op.processedEventsInBatch.Load(),
		Elapsed:       op.operationEndTime.Sub(op.operationStartTime),
	}
}

func (op *MyOperation) recordProgress() {
	processed := op.processedEventsInBatch.Load()
	progress := uint8(0)

	if op.totalEventsInBatch > 0 {
		progress = uint8(float64(processed) * 100 / float64(op.totalEventsInBatch))
	} else {
		progress = 100
	}

	select {
	case op.progressChan <- progress:
	default:
	}
}

func (op *MyOperation) incrementProcessedEvent() {
	op.processedEventsInBatch.Add(1)
}

func (op *MyOperation) complete() {
	select {
	case op.progressChan <- 100:
	default:
	}

	op.operationEndTime = time.Now()

	close(op.progressChan)
	close(op.doneChan)
}

func (c *MyEventCollector) Handle(events []*model.PlaybackEvent) (Operation, error) {
	if c.enrichClient == nil {
		return nil, fmt.Errorf("EnrichClient is not initialiazed")
	}

	op := NewMyOperation(uint64(len(events)), c.Stats)

	if len(events) == 0 {
		op.complete()
		return op, nil
	}

	go func() {
		var wgEvents sync.WaitGroup
		var wgProgress sync.WaitGroup

		progressCtx, progressCancel := context.WithCancel(context.Background())

		wgProgress.Add(1)

		go func() {
			defer wgProgress.Done()
			ticker := time.NewTicker(time.Second)

			defer ticker.Stop()

			for {
				select {
				case <-progressCtx.Done():
					return
				case <-ticker.C:
					op.recordProgress()
				}
			}
		}()

		for _, event := range events {
			wgEvents.Add(1)

			go func(e *model.PlaybackEvent) {
				defer wgEvents.Done()

				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()

				region, _, err := c.enrichClient.GetRegion(ctx, e.UserID)
				if err == nil {
					e.Region = region
				}

				modelName, _, err := c.enrichClient.GetModel(ctx, e.DeviceType)
				if err == nil {
					e.Model = modelName
				}

				op.incrementProcessedEvent()
				c.processedEventsTotal.Add(1)
			}(event)
		}

		wgEvents.Wait()
		progressCancel()
		wgProgress.Wait()
		op.complete()
	}()

	return op, nil
}

func (c *MyEventCollector) Stats() (*stats.Stats, error) {
	processed := c.processedEventsTotal.Load()
	elapsed := time.Since(c.collectorStartTime)

	processedPerSec := 0.0
	if elapsed > 0 {
		processedPerSec = float64(processed) / elapsed.Seconds()
	}

	return &stats.Stats{
		TotalEvents:     processed,
		ProcessedPerSec: processedPerSec,
	}, nil
}
