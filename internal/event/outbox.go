package event

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
	"gorm.io/gorm"
)

const (
	StatusPending    = "pending"
	StatusPublishing = "publishing"
	StatusPublished  = "published"
)

var ErrNoEvent = errors.New("no outbox event ready")

type Outbox struct {
	ID            string     `gorm:"primaryKey;size:32" json:"id"`
	Topic         string     `gorm:"size:128;not null;index" json:"topic"`
	EventType     string     `gorm:"size:128;not null;uniqueIndex:idx_event_aggregate" json:"event_type"`
	AggregateType string     `gorm:"size:64;not null;uniqueIndex:idx_event_aggregate" json:"aggregate_type"`
	AggregateID   string     `gorm:"size:128;not null;uniqueIndex:idx_event_aggregate" json:"aggregate_id"`
	MessageKey    string     `gorm:"size:256;not null" json:"message_key"`
	Payload       string     `gorm:"type:text;not null" json:"payload"`
	Status        string     `gorm:"size:16;not null;index" json:"status"`
	Attempts      int        `gorm:"not null;default:0" json:"attempts"`
	LockToken     string     `gorm:"size:32;not null;default:''" json:"-"`
	LockedUntil   *time.Time `gorm:"index" json:"-"`
	NextAttemptAt time.Time  `gorm:"not null;index" json:"next_attempt_at"`
	LastError     string     `gorm:"type:text;not null;default:''" json:"last_error,omitempty"`
	CreatedAt     time.Time  `gorm:"index" json:"created_at"`
	PublishedAt   *time.Time `json:"published_at,omitempty"`
}

type RunFinishedPayload struct {
	RunID             uint      `json:"run_id"`
	DefinitionID      uint      `json:"definition_id"`
	DefinitionVersion int       `json:"definition_version"`
	Environment       string    `json:"environment"`
	Status            string    `json:"status"`
	FinishedAt        time.Time `json:"finished_at"`
}

// EnqueueRunFinished 必须使用业务状态事务传入的 tx。
// 这样 Run 终态与待发事件要么一起提交，要么一起回滚。
func EnqueueRunFinished(tx *gorm.DB, topic string, payload RunFinishedPayload) error {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode run finished event: %w", err)
	}
	id, err := randomID()
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	item := Outbox{
		ID: id, Topic: topic, EventType: "pipeline.run.finished.v1",
		AggregateType: "pipeline_run", AggregateID: strconv.FormatUint(uint64(payload.RunID), 10),
		MessageKey: strconv.FormatUint(uint64(payload.RunID), 10), Payload: string(encoded),
		Status: StatusPending, NextAttemptAt: now,
	}
	if err := tx.Create(&item).Error; err != nil {
		return fmt.Errorf("enqueue run finished event: %w", err)
	}
	return nil
}

type Repository interface {
	Claim(context.Context, time.Time, time.Duration) (Outbox, error)
	MarkPublished(context.Context, string, string, time.Time) error
	Retry(context.Context, string, string, string, time.Time) error
}

type GormRepository struct{ db *gorm.DB }

func NewGormRepository(db *gorm.DB) *GormRepository { return &GormRepository{db: db} }

func (r *GormRepository) Claim(ctx context.Context, now time.Time, lease time.Duration) (Outbox, error) {
	var claimed Outbox
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var candidate Outbox
		query := tx.Where(
			"(status = ? AND next_attempt_at <= ?) OR (status = ? AND locked_until < ?)",
			StatusPending, now, StatusPublishing, now,
		).Order("created_at ASC")
		if err := query.First(&candidate).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrNoEvent
			}
			return err
		}
		token, err := randomID()
		if err != nil {
			return err
		}
		lockedUntil := now.Add(lease)
		result := tx.Model(&Outbox{}).Where(
			"id = ? AND ((status = ? AND next_attempt_at <= ?) OR (status = ? AND locked_until < ?))",
			candidate.ID, StatusPending, now, StatusPublishing, now,
		).Updates(map[string]any{
			"status": StatusPublishing, "lock_token": token, "locked_until": lockedUntil,
			"attempts": gorm.Expr("attempts + 1"),
		})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return ErrNoEvent
		}
		if err := tx.First(&claimed, "id = ?", candidate.ID).Error; err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return Outbox{}, err
	}
	return claimed, nil
}

func (r *GormRepository) MarkPublished(ctx context.Context, id, token string, now time.Time) error {
	result := r.db.WithContext(ctx).Model(&Outbox{}).
		Where("id = ? AND status = ? AND lock_token = ?", id, StatusPublishing, token).
		Updates(map[string]any{"status": StatusPublished, "published_at": now, "lock_token": "", "locked_until": nil, "last_error": ""})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return fmt.Errorf("outbox publish lease lost")
	}
	return nil
}

func (r *GormRepository) Retry(ctx context.Context, id, token, reason string, next time.Time) error {
	result := r.db.WithContext(ctx).Model(&Outbox{}).
		Where("id = ? AND status = ? AND lock_token = ?", id, StatusPublishing, token).
		Updates(map[string]any{
			"status": StatusPending, "next_attempt_at": next, "last_error": limit(reason),
			"lock_token": "", "locked_until": nil,
		})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return fmt.Errorf("outbox retry lease lost")
	}
	return nil
}

type Message struct {
	Topic string
	Key   []byte
	Value []byte
}

type Producer interface {
	Publish(context.Context, Message) error
	Close() error
}

type configuredKafkaProducer struct {
	brokers []string
	writers sync.Map
}

func NewKafkaProducer(brokers []string) Producer {
	return &configuredKafkaProducer{brokers: append([]string(nil), brokers...)}
}

func (p *configuredKafkaProducer) Publish(ctx context.Context, message Message) error {
	if value, ok := p.writers.Load(message.Topic); ok {
		return value.(*kafka.Writer).WriteMessages(ctx, kafka.Message{
			Key: message.Key, Value: message.Value, Time: time.Now().UTC(),
		})
	}
	candidate := newKafkaWriter(p.brokers, message.Topic)
	value, loaded := p.writers.LoadOrStore(message.Topic, candidate)
	if loaded {
		// 并发调用可能同时创建候选 Writer；没有存进 map 的 loser 也必须关闭。
		_ = candidate.Close()
	}
	return value.(*kafka.Writer).WriteMessages(ctx, kafka.Message{
		Key: message.Key, Value: message.Value, Time: time.Now().UTC(),
	})
}

func newKafkaWriter(brokers []string, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr: kafka.TCP(brokers...), Topic: topic,
		RequiredAcks: kafka.RequireAll, Async: false,
		AllowAutoTopicCreation: false, BatchTimeout: 10 * time.Millisecond,
	}
}

func (p *configuredKafkaProducer) Close() error {
	var result error
	p.writers.Range(func(_, value any) bool {
		if err := value.(*kafka.Writer).Close(); err != nil && result == nil {
			result = err
		}
		return true
	})
	return result
}

type Worker struct {
	repo     Repository
	producer Producer
	log      *slog.Logger
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

func NewWorker(repo Repository, producer Producer, logger *slog.Logger) *Worker {
	return &Worker{repo: repo, producer: producer, log: logger}
}

func (w *Worker) Start(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	w.cancel = cancel
	w.wg.Add(1)
	go w.loop(ctx)
}

func (w *Worker) Close() {
	if w.cancel != nil {
		w.cancel()
	}
	w.wg.Wait()
	if err := w.producer.Close(); err != nil {
		w.log.Warn("close kafka producer failed", "error", err)
	}
}

func (w *Worker) loop(ctx context.Context) {
	defer w.wg.Done()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := w.runOne(ctx); err != nil && !errors.Is(err, ErrNoEvent) && !errors.Is(err, context.Canceled) {
			w.log.Error("outbox dispatcher iteration failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *Worker) runOne(ctx context.Context) error {
	item, err := w.repo.Claim(ctx, time.Now().UTC(), 15*time.Second)
	if err != nil {
		return err
	}
	publishCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = w.producer.Publish(publishCtx, Message{Topic: item.Topic, Key: []byte(item.MessageKey), Value: []byte(item.Payload)})
	cancel()
	finishCtx, finishCancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer finishCancel()
	if err != nil {
		delay := time.Second << min(item.Attempts-1, 6)
		if retryErr := w.repo.Retry(finishCtx, item.ID, item.LockToken, err.Error(), time.Now().UTC().Add(delay)); retryErr != nil {
			return fmt.Errorf("publish event: %v; persist retry: %w", err, retryErr)
		}
		return fmt.Errorf("publish outbox event: %w", err)
	}
	return w.repo.MarkPublished(finishCtx, item.ID, item.LockToken, time.Now().UTC())
}

func randomID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

func limit(value string) string {
	if len(value) > 2000 {
		return value[:2000]
	}
	return value
}
