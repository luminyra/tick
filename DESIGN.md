# tick 设计

> 状态：v0.1 已实现第 3、4 节。后续模块见第 7 节。
> 日期：2026-12-06

## 1. 定位和依赖

`github.com/luminyra/tick` 是独立发布的 Go 进程内定时任务库：按固定间隔、每天/每周的时刻或 cron 表达式运行任务，并处理重叠、超时、panic、夏令时和多副本去重。

不做的事：持久化任务队列、分布式工作流、管理后台。这些属于 asynq、Temporal 一类系统。

核心模块不引入第三方 Go 库，只依赖标准库和以下 Luminyra 库（它们本身都没有第三方依赖）：

| 库 | 用途 |
|---|---|
| `conc` | `conc.Run` 执行每次运行，panic 转成带原始堆栈的 `conc.Panic`，`runtime.Goexit` 报告为 `conc.ErrGoexit`；`conc.Semaphore` 实现 `Scheduler.MaxConcurrent` |
| `errs` | 所有错误带 `job`、`scheduled` 等 slog 属性和堆栈；`Parse` 的错误带出错字段和位置 |
| `resil` | `Job.Timeout` 用 `resil.Timeout` 实现，任务自身超时（`resil.ErrTimeout`）与关闭时取消可以区分 |
| `obs` | 导出 `tick.LogAttrs`（类型为 `obs.AttrFunc`），任务内的日志自动带上运行信息 |

不依赖但可以直接对接：

- `srv`：`Scheduler` 的方法集满足 `srv.Endpoint`，通过隐式接口接入，go.mod 不引入 srv。
- `conf`、`codec`：`tick.Spec` 实现 `encoding.TextUnmarshaler`，配置里的 `"0 3 * * MON"` 直接加载为调度规则。
- `resil.Retry`：由业务方在 `Job.Run` 里组合，不进入 Job 配置。重试条件因业务而异，闭包嵌套让顺序在调用处可见。

刻意不用的：`conc.Group`（首个错误会取消其他任务，与"一个任务失败不影响其他任务"冲突，改用 `sync.WaitGroup`）。

第三方依赖只放在子模块：

```text
tick/
├── go.mod            github.com/luminyra/tick
├── DESIGN.md
├── doc.go
├── schedule.go       Schedule、Every、Daily、Weekly、Once、In
├── cron.go           Spec、Parse、MustParse，位图与 Next 算法
├── scheduler.go      Scheduler、Job、Overlap，生命周期方法
├── claim.go          Claimer
├── event.go          Event、Outcome
├── attrs.go          LogAttrs 和运行信息的 context 传递
├── examples/         basic、withsrv、overlap、claim
├── claim/redis/      子模块：Redis Claimer
├── claim/pg/         子模块：Postgres Claimer
└── telemetry/        子模块：基于 Observe 的 OpenTelemetry 指标和链路
```

## 2. 使用方式

```go
func main() {
	ctx, stop := srv.SignalContext(context.Background())
	defer stop()

	sched := &tick.Scheduler{
		Location:      time.FixedZone("CST", 8*3600),
		MaxConcurrent: 4,
		Claimer:       redisclaim.New(rdb),
	}
	sched.Add(
		tick.Job{
			Name:     "purge-expired-sessions",
			Schedule: tick.Every(10 * time.Minute),
			Run:      sessions.PurgeExpired,
		},
		tick.Job{
			Name:     "daily-report",
			Schedule: tick.MustParse("0 3 * * *"),
			Timeout:  20 * time.Minute,
			Run: func(ctx context.Context) error {
				return resil.Retry{Attempts: 3}.Do(ctx, reports.Build)
			},
		},
	)

	app := srv.New(srv.Config{})
	app.Add(srv.Serve("jobs", sched))
	if err := app.Run(ctx); err != nil {
		os.Exit(1)
	}
}
```

任务日志带上运行信息：

```go
logger := slog.New(obs.NewHandler(slog.NewJSONHandler(os.Stdout, nil), tick.LogAttrs))
// 任务内 logger.InfoContext(ctx, ...) 自动带 job、scheduled、run 属性
```

## 3. API

### 调度规则

```go
// Schedule 计算下一次运行时间。返回零值表示不再运行。
type Schedule interface {
	Next(after time.Time) time.Time
}

func Every(d time.Duration) Schedule            // 固定间隔
func Daily(hour, minute int) Schedule           // 每天某时刻
func Weekly(day time.Weekday, hour, minute int) Schedule
func Once(at time.Time) Schedule                // 只运行一次
func In(loc *time.Location, s Schedule) Schedule // 为单个任务指定时区

// Spec 是解析后的 cron 表达式，实现 Schedule 和 encoding.TextMarshaler/TextUnmarshaler。
type Spec struct{ /* 位图 */ }

func Parse(spec string) (*Spec, error)
func MustParse(spec string) *Spec
```

参数越界（如 `Daily(25, 0)`、`Every(0)`）属于编程错误，直接 panic，与 `srv` 一致。

### 任务和调度器

```go
type Job struct {
	Name     string
	Schedule Schedule
	Run      func(ctx context.Context) error
	Overlap  Overlap       // 默认 Skip
	Timeout  time.Duration // 0 表示不限
}

type Overlap int

const (
	Skip       Overlap = iota // 上一次未结束则跳过本次
	Queue                     // 最多排队一次，上一次结束后立即运行
	Concurrent                // 并发运行
)

// Scheduler 的零值可用。
type Scheduler struct {
	Location      *time.Location // 默认 time.Local
	MaxConcurrent int            // 所有任务合计的并发上限，0 表示不限
	Claimer       Claimer        // 多副本去重，可选
	Observe       func(Event)    // 每次运行或跳过后同步调用，必须很快返回
	Logger        *slog.Logger   // 默认 slog.Default()
}

func (s *Scheduler) Add(jobs ...Job) // Start 之前调用；名字为空或重复、Run 或 Schedule 为 nil 时 panic
func (s *Scheduler) Start(ctx context.Context) error
func (s *Scheduler) Wait() error
func (s *Scheduler) Shutdown(ctx context.Context) error
func (s *Scheduler) Close() error
func (s *Scheduler) Run(ctx context.Context) error // 独立使用：Start，等待 ctx 结束，再 Shutdown
```

### 多副本去重

```go
// Claimer 在多个副本之间认领单次运行。
type Claimer interface {
	// Claim 报告本进程是否赢得 key 标识的这次运行。认领记录至少保留到 expires。
	Claim(ctx context.Context, key string, expires time.Time) (bool, error)
}
```

### 事件

```go
type Outcome int

const (
	Succeeded Outcome = iota
	Failed           // Run 返回错误、panic 或 Claim 出错
	TimedOut         // 超过 Job.Timeout
	Canceled         // 关闭时被取消
	Overlapped       // 因重叠策略跳过
	ClaimedElsewhere // 其他副本认领了这次运行
)

type Event struct {
	Job       string
	Scheduled time.Time
	Started   time.Time
	Duration  time.Duration
	Outcome   Outcome
	Err       error // errs 构造，带 job、scheduled 属性
}
```

### 日志属性

```go
// LogAttrs 返回 ctx 中当前运行的 job、scheduled、run 属性，不在任务内时返回 nil。
// 类型与 obs.AttrFunc 一致。
func LogAttrs(ctx context.Context) []slog.Attr
```

## 4. 行为

### cron 表达式

- 5 个字段（分 时 日 月 周），或 6 个字段（首位加秒）。
- 支持 `*`、`,`、`-`、`/`，月份和星期的英文缩写，星期中 7 也表示周日。
- 预设：`@yearly`、`@annually`、`@monthly`、`@weekly`、`@daily`、`@midnight`、`@hourly`。
- 不支持 `@every`，固定间隔用 `Every`，避免两种写法。
- 日和周都受限时，满足其一即匹配（传统 cron 语义）。
- 待定：`L`（月末）、`W`（最近工作日）、`#`（第几个星期几）。业务有"每月最后一天"一类需求时加入。

### Next 算法

1. 每个字段用 `uint64` 位图表示允许的值。
2. 在本地墙钟的（年、月、日、时、分、秒）整数上逐级推进：月不匹配跳到下月首日，日不匹配跳到次日零点，依此类推。进位用 `time.Date(..., time.UTC)` 规整，UTC 没有夏令时，得到纯日历运算。
3. 候选墙钟用 `time.Date(..., loc)` 转为时刻，只接受严格晚于 `after` 的结果，否则前进一秒继续。
4. 最多向后搜索 8 年（闰日的最大间隔，如 2096 到 2104），找不到返回零值（如 `0 0 30 2 *`）。

`Daily`、`Weekly` 直接构造位图，复用同一引擎。

### 夏令时

不提供选项，行为由"严格晚于"规则直接得出：

- 春季拨快（如 02:00 跳到 03:00）：落在空缺里的运行在切换后立即执行一次，不丢失、不重复。
- 秋季拨慢（01:00–01:59 出现两遍）：只在第一遍运行，每天 01:30 的任务只跑一次。代价是每 15 分钟一次的任务会在第二遍的一小时内暂停。

### 调度循环

- 每个任务一个 goroutine 和一个 timer。
- 防漂移：运行触发后，下一次用 `Next(本次计划时间)` 计算，不用实际唤醒时间。
- 错过合并：唤醒时若已错过多次（休眠、排队过久），只运行一次，再从当前时间计算下一次，不连续补跑。
- 时间直接使用 `time` 包，测试用 `testing/synctest` 控制，不注入时钟。

### 单次运行

依次执行：

1. 重叠检查：按 `Overlap` 决定运行、排队或发出 `Overlapped`。
2. 认领：设置了 `Claimer` 时调用 `Claim`。其他副本已认领时发出 `ClaimedElsewhere`。认领窗口已关闭或存储出错时记为 `Failed` 并跳过任务。认领因调度器关闭而取消时记为 `Canceled`。
3. 并发上限：`MaxConcurrent > 0` 时从 `conc.Semaphore` 获取名额。每个任务最多有一次运行等待名额，等待期间错过的触发合并，恢复后从当前时间计算下一次。
4. 运行：在 `conc.Run` 中调用 `Run`，外层套 `resil.Timeout`，ctx 带上 `LogAttrs` 所需的运行信息。
5. 结果：panic 和 Goexit 转成 errs 错误；调用 `Observe`；未设置 `Observe` 时，失败通过 `Logger` 记录。

### 认领 key

key 为 `任务名@计划时间（UTC，RFC 3339）`，按单次运行认领，运行结束后不释放，只等过期。`expires` 固定为 `Next(本次计划时间)`，没有下一次时取计划时间加 24 小时。迟醒或排队不会延长窗口。Queue 排队的运行在触发时就认领（在定时器 goroutine 上），因此无论上一次运行多久，都在窗口内完成认领。存储必须在原子写入中使用自己的时钟检查 `now < expires`；窗口已关闭时返回错误。

不按任务名加锁再解锁：副本时钟存在偏差时，A 跑完解锁后，时钟慢的 B 才唤醒，仍能拿到锁，同一次运行被执行两遍。按单次运行认领没有这个问题，实现也更简单：

- Redis：在一次原子操作中读取服务端时间、检查窗口，成功后执行 `SET key 1 NX PXAT expires`。
- Postgres：在原子认领操作中检查数据库时钟，窗口内使用 `INSERT ... ON CONFLICT DO NOTHING`，定期清理过期记录。

### 生命周期

- `Start`：ctx 只约束启动，任务循环的生命周期不绑定它（与 `srv.HTTPServer` 一致）。
- `Shutdown(ctx)`：停止触发新运行，等待已开始的运行；排队的运行和仍在等并发名额的运行记为 `Canceled`，不再执行；ctx 到期则取消任务 ctx（结果记为 `Canceled`），返回错误。
- `Close`：立即取消所有任务 ctx 并等待返回。srv 在 Shutdown 失败时调用。
- `Wait`：阻塞到 Shutdown 或 Close 之后。所有任务都不再触发时也不提前返回，避免 srv 误判组件退出。

## 5. 与开源实现对比

参考了 robfig/cron v3、go-co-op/gocron v2 和 adhocore/gronx 的源码。

| 维度 | robfig/cron v3 | gocron v2 | tick |
|---|---|---|---|
| 维护 | 2021 年后停更 | 活跃 | 新库 |
| 第三方依赖 | 无 | uuid、clockwork、robfig/cron | 无 |
| 任务签名 | `Run()`，无 ctx 和 error | `NewTask(any, ...any)`，反射 | `func(ctx) error` |
| 生命周期 | `Start/Stop` | `Start/Shutdown` | 满足 `srv.Endpoint`，另有 `Run(ctx)` |
| panic | 文档称默认恢复，但 `New()` 实际用空的 `NewChain()`，默认不恢复 | 恢复 | 默认恢复，带原始堆栈，处理 Goexit |
| 超时 | 无 | 依赖 ctx | 有，区分超时和取消 |
| 夏令时 | 零散处理 | 三种可选策略 | 固定行为，不丢不重 |
| 防漂移、错过合并 | 未明确 | 部分 | 明确定义并测试 |
| 重叠策略 | 链中跳过或等待 | 单例模式跳过或排队 | Skip、Queue、Concurrent |
| 全局并发上限 | 无 | 有 | 有 |
| 多副本 | 无 | 选主，或按任务名加锁、运行后解锁 | 按单次运行认领 |
| 可观测性 | Logger 接口 | 事件监听、Monitor | Event、日志属性、OTel 子模块 |
| 测试 | 难 | 注入 clockwork 时钟 | synctest |
| 配置加载 | 无 | 无 | `Spec` 实现 TextUnmarshaler |
| API 规模 | 约 20 个导出符号 | 约 60 个 | 约 20 个 |

tick 不足之处：

- 动态增删任务：gocron 有 `Update`、`RemoveJob`、`RemoveByTags`，tick 首版只能在 Start 前 Add。
- 限定次数、随机间隔：gocron 有，tick 暂不提供（`Once` 覆盖一次性任务）。
- 重启后补跑：三者都没有。
- cron 扩展语法 `L`、`W`、`#`：gronx 支持，robfig 和 tick 首版不支持。
- 成熟度：需要用 robfig 的结果做 Next 对照测试，并对 `Parse` 做模糊测试。

## 6. 首版验收

- cron 引擎：常见表达式的 `Next` 与 robfig/cron 对照；America/New_York、Australia/Sydney 的拨快和拨慢；2 月 29 日；永不触发的表达式；`Parse` 模糊测试。
- 调度器（synctest）：防漂移、错过合并、三种重叠策略、`MaxConcurrent`、超时与取消的区分、panic 和 Goexit、Shutdown 和 Close 时序、`Wait` 不提前返回。
- Claimer：内存实现下多个调度器竞争同一次运行，含时钟偏差场景。
- `LogAttrs` 与 `obs.NewHandler` 组合后，任务内日志带运行属性。
- 覆盖率不低于 95%，Makefile、CI、CHANGELOG、README 结构与 resil 一致。

## 7. 路线

- v0.1：第 3、4 节的全部内容，含 `Once`。
- v0.2：`claim/redis`、`claim/pg`、`telemetry` 子模块。
- 视需求：动态增删任务；cron `L`、`W`、`#`；基于 Claimer 存储记录上次运行时间，实现重启后补跑。
