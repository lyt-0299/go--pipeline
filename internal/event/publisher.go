package event

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
	"gorm.io/gorm"
)

var (
	ErrNoEvent          = errors.New("no outbox event ready")
	ErrOutboxLeaseLost  = errors.New("outbox publish lease was lost")
	ErrPublisherClosed  = errors.New("outbox publisher is closed")
	ErrInvalidPublisher = errors.New("invalid outbox publisher configuration")
)

type PublisherRepository interface {
	Claim(context.Context, time.Time, time.Duration) (Outbox, error)
	MarkPublished(context.Context, uint, string, time.Time) error
	Retry(context.Context, uint, string, string, time.Time) error
}

func (r *GormRepository) Claim(ctx context.Context, now time.Time, lease time.Duration) (Outbox, error) {
	if r == nil || r.db == nil || ctx == nil || lease <= 0 {
		return Outbox{}, fmt.Errorf("%w: repository, context and positive lease are required", ErrInvalidPublisher)
	}
	now = now.UTC()
	var claimed Outbox
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var candidate Outbox
		query := tx.Where(
			"(status = ? AND next_attempt_at <= ?) OR (status = ? AND locked_until IS NOT NULL AND locked_until < ?)",
			StatusPending, now, StatusPublishing, now,
		).Order("created_at ASC, id ASC")
		if err := query.First(&candidate).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrNoEvent
			}
			return err
		}
		token, err := newEventID()
		if err != nil {
			return err
		}
		lockedUntil := now.Add(lease)
		result := tx.Model(&Outbox{}).Where(
			"id = ? AND ((status = ? AND next_attempt_at <= ?) OR (status = ? AND locked_until IS NOT NULL AND locked_until < ?))",
			candidate.ID, StatusPending, now, StatusPublishing, now,
		).Updates(map[string]any{
			"status": StatusPublishing, "lock_token": token, "locked_until": lockedUntil,
			"attempts": gorm.Expr("attempts + 1"),
		})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return ErrNoEvent
		}
		return tx.First(&claimed, candidate.ID).Error
	})
	if err != nil {
		return Outbox{}, err
	}
	return claimed, nil
}

func (r *GormRepository) MarkPublished(ctx context.Context, id uint, token string, now time.Time) error {
	result := r.db.WithContext(ctx).Model(&Outbox{}).
		Where("id = ? AND status = ? AND lock_token = ?", id, StatusPublishing, token).
		Updates(map[string]any{
			"status": StatusPublished, "published_at": now.UTC(), "lock_token": "",
			"locked_until": nil, "last_error": "",
		})
	if result.Error != nil {
		return fmt.Errorf("mark outbox published: %w", result.Error)
	}
	if result.RowsAffected != 1 {
		return ErrOutboxLeaseLost
	}
	return nil
}

func (r *GormRepository) Retry(ctx context.Context, id uint, token, reason string, next time.Time) error {
	result := r.db.WithContext(ctx).Model(&Outbox{}).
		Where("id = ? AND status = ? AND lock_token = ?", id, StatusPublishing, token).
		Updates(map[string]any{
			"status": StatusPending, "next_attempt_at": next.UTC(), "last_error": limit(reason, 2000),
			"lock_token": "", "locked_until": nil,
		})
	if result.Error != nil {
		return fmt.Errorf("schedule outbox retry: %w", result.Error)
	}
	if result.RowsAffected != 1 {
		return ErrOutboxLeaseLost
	}
	return nil
}

type Message struct {
	Key   []byte
	Value []byte
}

type Producer interface {
	Publish(context.Context, Message) error
	Close() error
}

type KafkaProducer struct{ writer *kafka.Writer }

func NewKafkaProducer(brokers []string, topic string) (*KafkaProducer, error) {
	if len(brokers) == 0 || strings.TrimSpace(topic) == "" {
		return nil, fmt.Errorf("%w: brokers and topic are required", ErrInvalidPublisher)
	}
	return &KafkaProducer{writer: newKafkaWriter(append([]string(nil), brokers...), topic)}, nil
}

func newKafkaWriter(brokers []string, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr: kafka.TCP(brokers...), Topic: topic, Balancer: &kafka.Hash{},
		RequiredAcks: kafka.RequireAll, Async: false, AllowAutoTopicCreation: false,
		BatchTimeout: 10 * time.Millisecond,
	}
}

func (p *KafkaProducer) Publish(ctx context.Context, message Message) error {
	if p == nil || p.writer == nil || ctx == nil {
		return ErrInvalidPublisher
	}
	return p.writer.WriteMessages(ctx, kafka.Message{
		Key: bytes.Clone(message.Key), Value: bytes.Clone(message.Value), Time: time.Now().UTC(),
	})
}

func (p *KafkaProducer) Close() error {
	if p == nil || p.writer == nil {
		return nil
	}
	return p.writer.Close()
}

type PublisherObserver interface {
	OutboxFinished(result string, duration time.Duration)
}

type noopPublisherObserver struct{}

func (noopPublisherObserver) OutboxFinished(string, time.Duration) {}

type Publisher struct {
	repo     PublisherRepository
	producer Producer
	observer PublisherObserver
	log      *slog.Logger

	pollInterval   time.Duration
	claimLease     time.Duration
	publishTimeout time.Duration
	finishTimeout  time.Duration

	mu        sync.Mutex
	started   bool
	closed    bool
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

func NewPublisher(repo PublisherRepository, producer Producer, observer PublisherObserver, logger *slog.Logger) (*Publisher, error) {
	if repo == nil || producer == nil {
		return nil, fmt.Errorf("%w: repository and producer are required", ErrInvalidPublisher)
	}
	if observer == nil {
		observer = noopPublisherObserver{}
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Publisher{
		repo: repo, producer: producer, observer: observer, log: logger,
		pollInterval: 250 * time.Millisecond, claimLease: 15 * time.Second,
		publishTimeout: 5 * time.Second, finishTimeout: 2 * time.Second,
	}, nil
}

func (p *Publisher) Start(parent context.Context) error {
	if parent == nil {
		return fmt.Errorf("start outbox publisher: parent context is nil")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrPublisherClosed
	}
	if p.started {
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	p.cancel = cancel
	p.started = true
	p.wg.Add(1)
	go p.loop(ctx)
	return nil
}

func (p *Publisher) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	p.closed = true
	cancel := p.cancel
	p.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	p.wg.Wait()
	p.closeOnce.Do(func() { p.closeErr = p.producer.Close() })
	return p.closeErr
}

func (p *Publisher) loop(ctx context.Context) {
	defer p.wg.Done()
	ticker := time.NewTicker(p.pollInterval)
	defer ticker.Stop()
	for {
		if err := p.runOne(ctx); err != nil && !errors.Is(err, ErrNoEvent) && !errors.Is(err, context.Canceled) {
			p.log.Error("outbox publisher iteration failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *Publisher) runOne(ctx context.Context) error {
	item, err := p.repo.Claim(ctx, time.Now().UTC(), p.claimLease)
	if err != nil {
		return err
	}
	wire, err := json.Marshal(Envelope{
		EventID: item.EventID, EventType: item.EventType, SchemaVersion: 1,
		AggregateType: item.AggregateType, AggregateID: item.AggregateID,
		OccurredAt: item.OccurredAt.UTC(), Payload: bytes.Clone(item.Payload),
	})
	if err != nil {
		return p.persistRetry(ctx, item, fmt.Errorf("encode event envelope: %w", err))
	}

	started := time.Now()
	publishCtx, cancelPublish := context.WithTimeout(ctx, p.publishTimeout)
	publishErr := p.producer.Publish(publishCtx, Message{Key: []byte(item.AggregateID), Value: wire})
	cancelPublish()
	finishCtx, cancelFinish := context.WithTimeout(context.WithoutCancel(ctx), p.finishTimeout)
	defer cancelFinish()
	if publishErr != nil {
		p.observe("retry", time.Since(started))
		return p.persistRetryWithContext(finishCtx, item, publishErr)
	}
	if err := p.repo.MarkPublished(finishCtx, item.ID, item.LockToken, time.Now().UTC()); err != nil {
		p.observe("finish_error", time.Since(started))
		return err
	}
	p.observe("published", time.Since(started))
	return nil
}

func (p *Publisher) persistRetry(ctx context.Context, item Outbox, cause error) error {
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.finishTimeout)
	defer cancel()
	return p.persistRetryWithContext(finishCtx, item, cause)
}

func (p *Publisher) persistRetryWithContext(ctx context.Context, item Outbox, cause error) error {
	next := time.Now().UTC().Add(retryDelay(item.Attempts))
	if err := p.repo.Retry(ctx, item.ID, item.LockToken, cause.Error(), next); err != nil {
		return errors.Join(fmt.Errorf("publish outbox event: %w", cause), fmt.Errorf("persist outbox retry: %w", err))
	}
	return fmt.Errorf("publish outbox event: %w", cause)
}

func (p *Publisher) observe(result string, duration time.Duration) {
	defer func() {
		if recovered := recover(); recovered != nil {
			p.log.Error("outbox observer panicked", "panic", recovered)
		}
	}()
	p.observer.OutboxFinished(result, duration)
}

func retryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	base := time.Second << min(attempt-1, 6)
	return base + time.Duration(rand.Int64N(int64(base/4)+1))
}

func limit(value string, max int) string {
	if len(value) > max {
		value = value[:max]
	}
	return strings.ToValidUTF8(value, "?")
}
