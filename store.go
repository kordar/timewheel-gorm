// Package timewheelgorm 提供基于 GORM 的 timewheel 持久化实现。
//
// 内置分表机制：按 task_key 的 FNV-1a 哈希取模，将任务分散到
// {table}_{0..shards-1} 多张物理表（如 timewheel_task_0 ~ timewheel_task_7），
// 单 key 读写仅命中一张表；Load 时合并全部分表。分表数量在建库后不可变更，
// 变更会导致任务路由错乱（需自行迁移数据）。
package timewheelgorm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/kordar/timewheel"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	defaultTable  = "timewheel_task"
	defaultShards = 8
)

// TaskModel 是任务的分表持久化模型。Value 为业务负载的 JSON 编码。
type TaskModel struct {
	Key       string    `gorm:"column:task_key;primaryKey;size:128"`
	Type      int       `gorm:"column:type;not null;default:0"`
	Value     string    `gorm:"column:value;type:mediumtext;not null"`
	Deadline  time.Time `gorm:"column:deadline;index"`
	Interval  int64     `gorm:"column:interval;not null;default:0"` // 周期，纳秒
	Count     int       `gorm:"column:count;not null;default:0"`
	Fired     int       `gorm:"column:fired;not null;default:0"`
	CreatedAt time.Time `gorm:"column:created_at;autoCreateTime"`
	UpdatedAt time.Time `gorm:"column:updated_at;autoUpdateTime"`
}

// TableName 返回默认表名（分表场景由 Store 按分表名覆写）。
func (TaskModel) TableName() string { return defaultTable }

// Store 将任务存储在按 key 哈希分表的 SQL 表中。
type Store struct {
	db     *gorm.DB
	table  string
	shards int
}

var _ timewheel.Store = (*Store)(nil)

// Option 配置 GORM Store。
type Option func(*Store)

// WithTable 设置分表前缀表名（默认 "timewheel_task"，实际表为
// "timewheel_task_0"、"timewheel_task_1"...；shards=1 时直接使用该表名）。
func WithTable(name string) Option {
	return func(s *Store) {
		if name != "" {
			s.table = name
		}
	}
}

// WithShards 设置分表数量（默认 8，最小 1）。同一业务生命周期内保持不变。
func WithShards(n int) Option {
	return func(s *Store) {
		if n >= 1 {
			s.shards = n
		}
	}
}

// New 创建 GORM Store，随后应调用 AutoMigrate 建表。
func New(db *gorm.DB, opts ...Option) (*Store, error) {
	if db == nil {
		return nil, errors.New("timewheel-gorm: db required")
	}
	s := &Store{db: db, table: defaultTable, shards: defaultShards}
	for _, opt := range opts {
		opt(s)
	}
	return s, nil
}

// shardTable 返回 key 所属的分表名。
func (s *Store) shardTable(key string) string {
	if s.shards == 1 {
		return s.table
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return fmt.Sprintf("%s_%d", s.table, h.Sum32()%uint32(s.shards))
}

// ShardTable 返回 key 路由到的分表名（可用于排查与运维）。
func (s *Store) ShardTable(key string) string { return s.shardTable(key) }

// Tables 返回全部物理表名（升序）。
func (s *Store) Tables() []string {
	names := make([]string, 0, s.shards)
	for i := 0; i < s.shards; i++ {
		if s.shards == 1 {
			names = append(names, s.table)
		} else {
			names = append(names, fmt.Sprintf("%s_%d", s.table, i))
		}
	}
	return names
}

// AutoMigrate 创建/更新全部分表。
func (s *Store) AutoMigrate() error {
	for i := 0; i < s.shards; i++ {
		name := s.table
		if s.shards > 1 {
			name = fmt.Sprintf("%s_%d", s.table, i)
		}
		if err := s.db.Table(name).AutoMigrate(&TaskModel{}); err != nil {
			return fmt.Errorf("timewheel-gorm: migrate %s: %w", name, err)
		}
	}
	return nil
}

// Save 以 upsert 语义保存任务到对应分表。
func (s *Store) Save(ctx context.Context, task *timewheel.Task) error {
	if task == nil {
		return errors.New("timewheel-gorm: nil task")
	}
	value, err := json.Marshal(task.Value)
	if err != nil {
		return fmt.Errorf("timewheel-gorm: marshal value (key %q): %w", task.Key, err)
	}
	m := TaskModel{
		Key:       task.Key,
		Type:      int(task.Type),
		Value:     string(value),
		Deadline:  task.Deadline,
		Interval:  int64(task.Interval),
		Count:     task.Count,
		Fired:     task.Fired,
		CreatedAt: task.CreatedAt,
		UpdatedAt: task.UpdatedAt,
	}
	err = s.db.WithContext(ctx).Table(s.shardTable(task.Key)).
		Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "task_key"}},
			DoUpdates: clause.AssignmentColumns([]string{"type", "value", "deadline", "interval", "count", "fired", "updated_at"}),
		}).Create(&m).Error
	if err != nil {
		return fmt.Errorf("timewheel-gorm: save task %q: %w", task.Key, err)
	}
	return nil
}

// Remove 从对应分表删除任务。
func (s *Store) Remove(ctx context.Context, key string) error {
	err := s.db.WithContext(ctx).Table(s.shardTable(key)).
		Where("task_key = ?", key).Delete(&TaskModel{}).Error
	if err != nil {
		return fmt.Errorf("timewheel-gorm: remove task %q: %w", key, err)
	}
	return nil
}

// Load 合并读取全部分表中的任务。
func (s *Store) Load(ctx context.Context) ([]*timewheel.Task, error) {
	var tasks []*timewheel.Task
	for i := 0; i < s.shards; i++ {
		name := s.table
		if s.shards > 1 {
			name = fmt.Sprintf("%s_%d", s.table, i)
		}
		var models []TaskModel
		if err := s.db.WithContext(ctx).Table(name).Find(&models).Error; err != nil {
			return nil, fmt.Errorf("timewheel-gorm: load %s: %w", name, err)
		}
		for i := range models {
			m := &models[i]
			task := &timewheel.Task{
				Key:       m.Key,
				Type:      timewheel.TaskType(m.Type),
				Deadline:  m.Deadline,
				Interval:  time.Duration(m.Interval),
				Count:     m.Count,
				Fired:     m.Fired,
				CreatedAt: m.CreatedAt,
				UpdatedAt: m.UpdatedAt,
			}
			if m.Value != "" {
				var value any
				if err := json.Unmarshal([]byte(m.Value), &value); err == nil {
					task.Value = value
				} else {
					task.Value = m.Value
				}
			}
			tasks = append(tasks, task)
		}
	}
	return tasks, nil
}
