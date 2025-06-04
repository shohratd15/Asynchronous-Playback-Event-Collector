package homework_5_1

import (
	"homework_5_1/model"
)

var CurrentCollector EventCollector = nil

type EventCollector interface {
	// WithEnrichClient sets enrich client.
	WithEnrichClient(client EnrichClient) EventCollector
	// Handle spawns an operation that serves events. Should not block
	// the execution.
	Handle(events []*model.PlaybackEvent) (Operation, error)
}
