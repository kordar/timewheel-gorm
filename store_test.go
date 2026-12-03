package timewheelgorm_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/kordar/timewheel"
	timewheelgorm "github.com/kordar/timewheel-gorm"
	"gorm.io/gorm"
)

func newTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := filepath.Join(t.TempDir(), "timewheel.db")
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func newTestStore(t *testing.T, opts ...timewheelgorm.Option) (*timewheelgorm.Store, *gorm.DB) {
	t.Helper()
	db := newTestDB(t)
	s, err := timewheelgorm.New(db, opts...)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AutoMigrate(); err != nil {
		t.Fatal(err)
	}
	return s, db
}

func TestNewRequiresDB(t *testing.T) {
	if _, err := timewheelgorm.New(nil); err == nil {
		t.Fatal("expected error")
	}
}

func TestAutoMigrateShardTables(t *testing.T) {
	s, db := newTestStore(t)
	for _, name := range s.Tables() {
		if !db.Migrator().HasTable(name) {
			t.Fatalf("expected shard table %q to exist", name)
		}
	}
}

func TestSaveLoadRoundTrip(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()

	want := &timewheel.Task{
		Key:       "orders:1001",
		Value:     map[string]any{"order": 1001, "op": "close"},
		Type:      timewheel.TaskPeriodic,
		Deadline:  time.Now().Add(time.Minute).UTC(),
		Interval:  30 * time.Second,
		Count:     5,
		Fired:     2,
		CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(),
	}
	if err := s.Save(ctx, want); err != nil {
		t.Fatal(err)
	}
	tasks, err := s.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 1 {
		t.Fatalf("expected 1 task, got %d", len(tasks))
	}
	got := tasks[0]
	if got.Key != want.Key || got.Type != want.Type ||
		got.Deadline.UnixNano() != want.Deadline.UnixNano() ||
		got.Interval != want.Interval || got.Count != want.Count || got.Fired != want.Fired {
		t.Fatalf("roundtrip mismatch:\nwant %+v\ngot  %+v", want, got)
	}
	if m, ok := got.Value.(map[string]any); !ok || m["order"].(float64) != 1001 {
		t.Fatalf("unexpected value roundtrip: %#v", got.Value)
	}
}

func TestUpsert(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()

	first := &timewheel.Task{Key: "k", Type: timewheel.TaskOnce, Deadline: time.Now().Add(time.Minute)}
	if err := s.Save(ctx, first); err != nil {
		t.Fatal(err)
	}
	first.Deadline = first.Deadline.Add(time.Hour)
	first.Fired = 3
	if err := s.Save(ctx, first); err != nil {
		t.Fatal(err)
	}
	tasks, err := s.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 1 || tasks[0].Fired != 3 {
		t.Fatalf("expected upsert, got %+v", tasks)
	}
}

func TestRemove(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()

	if err := s.Save(ctx, &timewheel.Task{Key: "k", Type: timewheel.TaskOnce, Deadline: time.Now().Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if err := s.Remove(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if err := s.Remove(ctx, "missing"); err != nil {
		t.Fatal(err)
	}
	tasks, err := s.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 0 {
		t.Fatalf("expected 0 tasks, got %d", len(tasks))
	}
}

func TestShardDistribution(t *testing.T) {
	s, db := newTestStore(t)
	ctx := context.Background()

	for i := 0; i < 100; i++ {
		key := "task-" + string(rune('a'+i%26)) + "-" + time.Duration(i).String()
		if err := s.Save(ctx, &timewheel.Task{Key: key, Type: timewheel.TaskOnce, Deadline: time.Now().Add(time.Minute)}); err != nil {
			t.Fatal(err)
		}
	}
	tasks, err := s.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 100 {
		t.Fatalf("expected 100 tasks across shards, got %d", len(tasks))
	}
	used := 0
	for _, name := range s.Tables() {
		var n int64
		if err := db.Table(name).Count(&n).Error; err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			used++
		}
	}
	if used < 2 {
		t.Fatalf("expected tasks distributed over multiple shards, used %d/8", used)
	}
}

func TestWheelIntegration(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()

	fn := make(chan string, 16)
	tw := timewheel.New(
		timewheel.WithInterval(10*time.Millisecond),
		timewheel.WithSlots(60),
		timewheel.WithCallback(func(key string, _ any) { fn <- key }),
		timewheel.WithStore(s),
	)
	if err := tw.SetEvery("tick", 1, 30*time.Millisecond, 2); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-fn:
		case <-time.After(time.Second):
			t.Fatal("expected fire")
		}
	}
	tw.Stop()
	tasks, err := s.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 0 {
		t.Fatalf("expected empty store after finish, got %+v", tasks)
	}
}
