package metrics

import (
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"tgdb/internal/storage"
	"tgdb/internal/types"
)

const prometheusContentType = "text/plain; version=0.0.4; charset=utf-8"

type httpMetricKey struct {
	method      string
	route       string
	statusClass string
}

type httpMetricVal struct {
	count      uint64
	durMsTotal float64
}

// Collector aggregates engine, bot pool, blob cache, and HTTP request telemetry
// and renders it in standard Prometheus text exposition format (0.0.4).
type Collector struct {
	eng   types.Engine
	store *storage.Service

	mu   sync.RWMutex
	http map[httpMetricKey]*httpMetricVal
}

// New creates a new Prometheus metrics Collector backed by eng and store.
func New(eng types.Engine, store *storage.Service) *Collector {
	return &Collector{
		eng:   eng,
		store: store,
		http:  make(map[httpMetricKey]*httpMetricVal),
	}
}

// RecordHTTP records a single HTTP request observation under low-cardinality labels.
func (c *Collector) RecordHTTP(method, routeGroup string, status int, dur time.Duration) {
	if c == nil {
		return
	}
	m := strings.ToUpper(strings.TrimSpace(method))
	if m == "" {
		m = "UNKNOWN"
	}
	rg := strings.TrimSpace(routeGroup)
	if rg == "" {
		rg = "unknown"
	}
	key := httpMetricKey{
		method:      m,
		route:       rg,
		statusClass: statusClass(status),
	}
	ms := float64(dur.Nanoseconds()) / 1e6
	if ms < 0 {
		ms = 0
	}

	c.mu.Lock()
	val, ok := c.http[key]
	if !ok {
		val = &httpMetricVal{}
		c.http[key] = val
	}
	val.count++
	val.durMsTotal += ms
	c.mu.Unlock()
}

// Handler returns an http.Handler serving metrics in Prometheus text exposition format.
func (c *Collector) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", prometheusContentType)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(c.render()))
	})
}

func (c *Collector) render() string {
	var b strings.Builder
	b.Grow(4096)

	var stats types.EngineStats
	if c.eng != nil {
		stats = c.eng.Stats()
	}

	// Engine state gauges
	writeGaugeUint(&b, "tgdb_epoch", "Current fencing epoch of this TGDB instance.", stats.Epoch)
	writeGaugeUint(&b, "tgdb_checkpoint_seq", "Monotonic checkpoint sequence number.", stats.CheckpointSeq)
	writeGaugeInt(&b, "tgdb_safe_scan_from", "Lowest message ID safe to scan from during crash recovery.", stats.SafeScanFrom)
	fencedVal := int64(0)
	if stats.Fenced {
		fencedVal = 1
	}
	writeGaugeInt(&b, "tgdb_fenced", "Whether this instance is fenced due to a higher epoch (1=fenced, 0=active).", fencedVal)

	writeGaugeInt(&b, "tgdb_outbox_items", "Number of pending async write items in the coalescing outbox.", int64(stats.PendingOutbox))
	writeGaugeInt(&b, "tgdb_outbox_bytes", "Approximate bytes buffered in the async outbox.", int64(stats.PendingOutboxByte))
	writeGaugeInt(&b, "tgdb_delete_queue_items", "Number of Telegram messages queued for background deletion.", int64(stats.PendingDeletes))
	writeGaugeInt(&b, "tgdb_tables_total", "Total number of tables currently loaded in the engine.", int64(len(stats.Tables)))

	// Per-table row counts
	tables := make([]types.TableStats, len(stats.Tables))
	copy(tables, stats.Tables)
	sort.Slice(tables, func(i, j int) bool { return tables[i].Name < tables[j].Name })
	b.WriteString("# HELP tgdb_table_rows Current row count per table.\n")
	b.WriteString("# TYPE tgdb_table_rows gauge\n")
	for _, tbl := range tables {
		fmt.Fprintf(&b, "tgdb_table_rows{table=\"%s\"} %d\n", escapeLabelValue(tbl.Name), tbl.RowCount)
	}

	// Per-bot health & counters
	bots := make([]types.BotStats, len(stats.Bots))
	copy(bots, stats.Bots)
	sort.Slice(bots, func(i, j int) bool { return bots[i].BotID < bots[j].BotID })

	b.WriteString("# HELP tgdb_bot_healthy Whether a bot in the Telegram pool is healthy (1=healthy, 0=unhealthy).\n")
	b.WriteString("# TYPE tgdb_bot_healthy gauge\n")
	for _, bot := range bots {
		hv := 0
		if bot.Healthy {
			hv = 1
		}
		fmt.Fprintf(&b, "tgdb_bot_healthy{bot_id=\"%s\",username=\"%s\"} %d\n",
			strconv.FormatInt(bot.BotID, 10), escapeLabelValue(bot.Username), hv)
	}

	b.WriteString("# HELP tgdb_bot_requests_total Total Bot API requests sent per bot.\n")
	b.WriteString("# TYPE tgdb_bot_requests_total counter\n")
	for _, bot := range bots {
		fmt.Fprintf(&b, "tgdb_bot_requests_total{bot_id=\"%s\",username=\"%s\"} %d\n",
			strconv.FormatInt(bot.BotID, 10), escapeLabelValue(bot.Username), bot.TotalRequests)
	}

	b.WriteString("# HELP tgdb_bot_rate_limit_hits_total Total HTTP 429 rate-limit hits per bot.\n")
	b.WriteString("# TYPE tgdb_bot_rate_limit_hits_total counter\n")
	for _, bot := range bots {
		fmt.Fprintf(&b, "tgdb_bot_rate_limit_hits_total{bot_id=\"%s\",username=\"%s\"} %d\n",
			strconv.FormatInt(bot.BotID, 10), escapeLabelValue(bot.Username), bot.RateLimitHits)
	}

	b.WriteString("# HELP tgdb_bot_errors_total Total Bot API errors encountered per bot.\n")
	b.WriteString("# TYPE tgdb_bot_errors_total counter\n")
	for _, bot := range bots {
		fmt.Fprintf(&b, "tgdb_bot_errors_total{bot_id=\"%s\",username=\"%s\"} %d\n",
			strconv.FormatInt(bot.BotID, 10), escapeLabelValue(bot.Username), bot.Errors)
	}

	// Storage RAM LRU blob cache metrics
	var hits, misses uint64
	var bytesUsed int64
	var entries int
	if c.store != nil {
		hits, misses, bytesUsed, entries = c.store.CacheStats()
	}
	writeCounterUint(&b, "tgdb_blob_cache_hits_total", "Total RAM LRU blob cache hits.", hits)
	writeCounterUint(&b, "tgdb_blob_cache_misses_total", "Total RAM LRU blob cache misses.", misses)
	writeGaugeInt(&b, "tgdb_blob_cache_bytes", "Current bytes stored in the RAM LRU blob cache.", bytesUsed)
	writeGaugeInt(&b, "tgdb_blob_cache_entries", "Current number of entries in the RAM LRU blob cache.", int64(entries))

	// HTTP request metrics
	type httpRow struct {
		key httpMetricKey
		val httpMetricVal
	}
	c.mu.RLock()
	rows := make([]httpRow, 0, len(c.http))
	for k, v := range c.http {
		rows = append(rows, httpRow{key: k, val: *v})
	}
	c.mu.RUnlock()

	sort.Slice(rows, func(i, j int) bool {
		if rows[i].key.method != rows[j].key.method {
			return rows[i].key.method < rows[j].key.method
		}
		if rows[i].key.route != rows[j].key.route {
			return rows[i].key.route < rows[j].key.route
		}
		return rows[i].key.statusClass < rows[j].key.statusClass
	})

	b.WriteString("# HELP tgdb_http_requests_total Total HTTP requests handled grouped by method, route, and status class.\n")
	b.WriteString("# TYPE tgdb_http_requests_total counter\n")
	for _, row := range rows {
		fmt.Fprintf(&b, "tgdb_http_requests_total{method=\"%s\",route=\"%s\",status_class=\"%s\"} %d\n",
			escapeLabelValue(row.key.method), escapeLabelValue(row.key.route), escapeLabelValue(row.key.statusClass), row.val.count)
	}

	b.WriteString("# HELP tgdb_http_request_duration_ms_sum Cumulative HTTP request duration in milliseconds.\n")
	b.WriteString("# TYPE tgdb_http_request_duration_ms_sum counter\n")
	for _, row := range rows {
		fmt.Fprintf(&b, "tgdb_http_request_duration_ms_sum{method=\"%s\",route=\"%s\",status_class=\"%s\"} %.3f\n",
			escapeLabelValue(row.key.method), escapeLabelValue(row.key.route), escapeLabelValue(row.key.statusClass), row.val.durMsTotal)
	}

	b.WriteString("# HELP tgdb_http_request_duration_ms_count Total HTTP request duration observations.\n")
	b.WriteString("# TYPE tgdb_http_request_duration_ms_count counter\n")
	for _, row := range rows {
		fmt.Fprintf(&b, "tgdb_http_request_duration_ms_count{method=\"%s\",route=\"%s\",status_class=\"%s\"} %d\n",
			escapeLabelValue(row.key.method), escapeLabelValue(row.key.route), escapeLabelValue(row.key.statusClass), row.val.count)
	}

	return b.String()
}

func writeGaugeUint(b *strings.Builder, name, help string, val uint64) {
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, help, name, name, val)
}

func writeGaugeInt(b *strings.Builder, name, help string, val int64) {
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, help, name, name, val)
}

func writeCounterUint(b *strings.Builder, name, help string, val uint64) {
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, val)
}

func statusClass(code int) string {
	switch code / 100 {
	case 1:
		return "1xx"
	case 2:
		return "2xx"
	case 3:
		return "3xx"
	case 4:
		return "4xx"
	case 5:
		return "5xx"
	default:
		return "other"
	}
}

func escapeLabelValue(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	s = strings.ReplaceAll(s, "\n", `\n`)
	return s
}
