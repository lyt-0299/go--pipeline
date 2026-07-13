package node

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"
)

var (
	ErrNotFound = errors.New("node not found")
	ErrConflict = errors.New("node already exists")
)

type Repository interface {
	List(context.Context, ListQuery, Scope) ([]Node, error)
	Get(context.Context, uint) (Node, error)
	Create(context.Context, *Node) error
	TouchHeartbeat(context.Context, uint, string, int, time.Time) error
}

type GormRepository struct{ db *gorm.DB }

func NewGormRepository(db *gorm.DB) *GormRepository { return &GormRepository{db: db} }

func (r *GormRepository) List(ctx context.Context, query ListQuery, scope Scope) ([]Node, error) {
	// 空范围直接返回空结果，绝不能因为“不追加 WHERE”而意外查询全表。
	if len(scope.Environments) == 0 {
		return []Node{}, nil
	}
	db := r.db.WithContext(ctx).Model(&Node{})
	if !hasWildcard(scope.Environments) {
		db = db.Where("environment IN ?", scope.Environments)
	}
	if query.Environment != "" {
		db = db.Where("environment = ?", query.Environment)
	}
	if query.Keyword != "" {
		// 用户输入只作为占位参数的值，不拼进 SQL 结构。转义 LIKE 特殊字符留到后续搜索专题。
		like := "%" + query.Keyword + "%"
		db = db.Where("name LIKE ? OR address LIKE ?", like, like)
	}
	var items []Node
	if err := db.Order("id DESC").Find(&items).Error; err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	return items, nil
}

func (r *GormRepository) Get(ctx context.Context, id uint) (Node, error) {
	var item Node
	if err := r.db.WithContext(ctx).First(&item, id).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return Node{}, ErrNotFound
		}
		return Node{}, fmt.Errorf("get node: %w", err)
	}
	return item, nil
}

func (r *GormRepository) Create(ctx context.Context, item *Node) error {
	if err := r.db.WithContext(ctx).Create(item).Error; err != nil {
		if errors.Is(err, gorm.ErrDuplicatedKey) {
			return ErrConflict
		}
		return fmt.Errorf("create node: %w", err)
	}
	return nil
}

func (r *GormRepository) TouchHeartbeat(
	ctx context.Context,
	id uint,
	version string,
	capacity int,
	at time.Time,
) error {
	result := r.db.WithContext(ctx).Model(&Node{}).Where("id = ?", id).Updates(map[string]any{
		"agent_version": version,
		"capacity":      capacity,
		"last_seen_at":  at,
	})
	if result.Error != nil {
		return fmt.Errorf("update node heartbeat: %w", result.Error)
	}
	if result.RowsAffected == 0 {
		return ErrNotFound
	}
	return nil
}

func hasWildcard(values []string) bool {
	return len(values) == 1 && values[0] == "*"
}
