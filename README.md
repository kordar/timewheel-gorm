# timewheel-gorm

基于 GORM 的 [timewheel](https://github.com/kordar/timewheel) 持久化实现。按 `task_key` 的 FNV-1a 哈希取模分表。

## 安装

```bash
go get github.com/kordar/timewheel-gorm
```

## 用法

```go
import (
    "github.com/kordar/timewheel"
    timewheelgorm "github.com/kordar/timewheel-gorm"
    "gorm.io/driver/mysql"
    "gorm.io/gorm"
)

db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
store, err := timewheelgorm.New(db,
    timewheelgorm.WithTable("timewheel_task"),
    timewheelgorm.WithShards(8),
)
if err != nil {
    panic(err)
}
if err := store.AutoMigrate(); err != nil {
    panic(err)
}

tw := timewheel.New(
    timewheel.WithInterval(time.Second),
    timewheel.WithCallback(onFire),
    timewheel.WithStore(store),
)
defer tw.Stop()
```

> 分表数量建表后不可变更；扩缩需先迁移数据。

## 配置项

| Option | 默认 | 说明 |
|--------|------|------|
| `WithTable` | `timewheel_task` | 分表前缀；`shards=1` 时即为表名 |
| `WithShards` | `8` | 分表数量，最小 1 |
