package event

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"gorm.io/gorm"
)

type RunFinishedPayload struct {
	RunID             uint      `json:"run_id"`
	DefinitionID      uint      `json:"definition_id"`
	DefinitionVersion int       `json:"definition_version"`
	Environment       string    `json:"environment"`
	Status            string    `json:"status"`
	FinishedAt        time.Time `json:"finished_at"`
}

// EnqueueRunFinished receives the transaction that changed the Run. Opening a
// new root DB handle here would recreate the exact commit/crash gap Outbox is
// intended to remove.
func EnqueueRunFinished(tx *gorm.DB, payload RunFinishedPayload) error {
	if tx == nil || payload.RunID == 0 || payload.DefinitionID == 0 || payload.FinishedAt.IsZero() {
		return fmt.Errorf("enqueue run finished event: transaction, run, definition and finished_at are required")
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode run finished event: %w", err)
	}
	eventID, err := newEventID()
	if err != nil {
		return fmt.Errorf("generate run finished event id: %w", err)
	}
	return NewGormRepository(tx).Append(tx.Statement.Context, Outbox{
		EventID: eventID, EventType: RunFinished,
		AggregateType: "pipeline_run", AggregateID: strconv.FormatUint(uint64(payload.RunID), 10),
		Payload: encoded, OccurredAt: payload.FinishedAt.UTC(), CreatedAt: payload.FinishedAt.UTC(),
	})
}
