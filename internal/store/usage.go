package store

import (
	"context"
	"math"
	"sort"
	"strings"
	"sync/atomic"
	"time"
)

const (
	requestLogRetentionDays = 7
	requestLogMaxRows       = 50000
)

var (
	requestLogWriteCounter atomic.Uint64
	requestLogPruneRunning atomic.Bool
)

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	count := 0
	for i := range s {
		if count == maxRunes {
			return s[:i]
		}
		count++
	}
	return s
}

// NormalizeRequestLogsPagination clamps limit/offset consistently for both store queries and HTTP responses.
func NormalizeRequestLogsPagination(limit, offset int) (int, int) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	if offset < 0 {
		offset = 0
	}
	return limit, offset
}

// RequestLogRecord represents a single gateway turn for recent-request analytics and debugging.
type RequestLogRecord struct {
	ID                  int64  `json:"id"`
	RequestID           string `json:"request_id"`
	AccountID           string `json:"account_id"`
	AccountLabel        string `json:"account_label,omitempty"`
	GatewayKeyID        string `json:"gateway_key_id"`
	GatewayKeyName      string `json:"gateway_key_name,omitempty"`
	Provider            string `json:"provider"`
	Model               string `json:"model"`
	StatusCode          int    `json:"status_code"`
	InputTokens         int64  `json:"input_tokens"`
	OutputTokens        int64  `json:"output_tokens"`
	CacheCreationTokens int64  `json:"cache_creation_tokens"`
	CacheReadTokens     int64  `json:"cache_read_tokens"`
	LatencyMs           int64  `json:"latency_ms"`
	TTFTMs              int64  `json:"ttft_ms"`
	ErrorCode           string `json:"error_code,omitempty"`
	ErrorMessage        string `json:"error_message,omitempty"`
	CreatedAt           string `json:"created_at"`
}

type UsageTotals struct {
	Requests            int64   `json:"requests"`
	ErrorRequests       int64   `json:"error_requests"`
	SuccessRate         float64 `json:"success_rate"`
	InputTokens         int64   `json:"input_tokens"`
	OutputTokens        int64   `json:"output_tokens"`
	CacheCreationTokens int64   `json:"cache_creation_tokens"`
	CacheReadTokens     int64   `json:"cache_read_tokens"`
	TotalTokens         int64   `json:"total_tokens"`
	CacheHitRate        float64 `json:"cache_hit_rate"`
	AvgTTFTMs           float64 `json:"avg_ttft_ms"`
	Error400            int64   `json:"error_400"`
	Error401            int64   `json:"error_401"`
	Error429            int64   `json:"error_429"`
	Error529            int64   `json:"error_529"`
	ErrorOther          int64   `json:"error_other"`
}

type UsageSeriesPoint struct {
	Bucket              string `json:"bucket"`
	Requests            int64  `json:"requests"`
	ErrorRequests       int64  `json:"error_requests"`
	InputTokens         int64  `json:"input_tokens"`
	OutputTokens        int64  `json:"output_tokens"`
	CacheCreationTokens int64  `json:"cache_creation_tokens"`
	CacheReadTokens     int64  `json:"cache_read_tokens"`
	TotalTokens         int64  `json:"total_tokens"`
}

type UsageGroupRow struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Sub      string `json:"sub,omitempty"`
	Provider string `json:"provider,omitempty"`
	UsageTotals
}

type UsageSummary struct {
	Period       string             `json:"period"`
	BucketUnit   string             `json:"bucket_unit"` // "hour" | "day"
	Since        string             `json:"since,omitempty"`
	Totals       UsageTotals        `json:"totals"`
	Series       []UsageSeriesPoint `json:"series"`
	ByAccount    []UsageGroupRow    `json:"by_account"`
	ByModel      []UsageGroupRow    `json:"by_model"`
	ByProvider   []UsageGroupRow    `json:"by_provider"`
	ByGatewayKey []UsageGroupRow    `json:"by_gateway_key"`
}

type UsageQueryFilter struct {
	Period       string // "24h" | "7d" | "30d" | "all"
	Provider     string
	AccountID    string
	GatewayKeyID string
}

type RequestLogsFilter struct {
	Provider     string
	AccountID    string
	GatewayKeyID string
	Model        string
	OnlyErrors   bool
	Limit        int
	Offset       int
}

// RecordUsageRollup preserves backward compatibility with existing callers.
func (s *Store) RecordUsageRollup(ctx context.Context, accountID, gatewayKeyID, prov, model string, inTok, outTok, ccTok, crTok int64, statusCode int) error {
	return s.RecordUsageRollupWithTiming(ctx, accountID, gatewayKeyID, prov, model, inTok, outTok, ccTok, crTok, 0, statusCode, statusCode >= 400)
}

// RecordUsageRollupWithTiming atomically increments hourly usage_rollups counters including TTFT and generic errors.
func (s *Store) RecordUsageRollupWithTiming(ctx context.Context, accountID, gatewayKeyID, prov, model string, inTok, outTok, ccTok, crTok, ttftMs int64, statusCode int, isErr bool) error {
	bucket := time.Now().UTC().Format("2006-01-02T15:00:00Z")
	var e400, e401, e429, e529, eOther int
	switch statusCode {
	case 499:
		// Keep the request and usage, but never charge client cancellation as upstream failure.
	case 400:
		e400 = 1
	case 401:
		e401 = 1
	case 429:
		e429 = 1
	case 529:
		e529 = 1
	default:
		if isErr || statusCode >= 400 {
			eOther = 1
		}
	}
	ttftVal := float64(0)
	ttftCnt := int64(0)
	if ttftMs > 0 {
		ttftVal = float64(ttftMs)
		ttftCnt = 1
	}
	_, err := s.writeDB.ExecContext(ctx, `
		INSERT INTO usage_rollups (
			bucket_hour, account_id, gateway_key_id, provider, model,
			requests, input_tokens, output_tokens, cache_creation_tokens, cache_read_tokens,
			error_400_safety, error_401, error_429, error_529, error_other, avg_ttft_ms, ttft_sum_ms, ttft_count
		) VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(bucket_hour, account_id, gateway_key_id, provider, model) DO UPDATE SET
			ttft_sum_ms = usage_rollups.ttft_sum_ms + excluded.ttft_sum_ms,
			ttft_count = usage_rollups.ttft_count + excluded.ttft_count,
			avg_ttft_ms = CASE
				WHEN (usage_rollups.ttft_count + excluded.ttft_count) > 0
					THEN (usage_rollups.ttft_sum_ms + excluded.ttft_sum_ms) / (usage_rollups.ttft_count + excluded.ttft_count)
				ELSE 0
			END,
			requests = usage_rollups.requests + 1,
			input_tokens = usage_rollups.input_tokens + excluded.input_tokens,
			output_tokens = usage_rollups.output_tokens + excluded.output_tokens,
			cache_creation_tokens = usage_rollups.cache_creation_tokens + excluded.cache_creation_tokens,
			cache_read_tokens = usage_rollups.cache_read_tokens + excluded.cache_read_tokens,
			error_400_safety = usage_rollups.error_400_safety + excluded.error_400_safety,
			error_401 = usage_rollups.error_401 + excluded.error_401,
			error_429 = usage_rollups.error_429 + excluded.error_429,
			error_529 = usage_rollups.error_529 + excluded.error_529,
			error_other = usage_rollups.error_other + excluded.error_other`,
		bucket, accountID, gatewayKeyID, prov, model,
		inTok, outTok, ccTok, crTok,
		e400, e401, e429, e529, eOther, ttftVal, ttftVal, ttftCnt,
	)
	return err
}

// RecordRequestLog inserts a single request log row and periodically triggers non-blocking pruning.
func (s *Store) RecordRequestLog(ctx context.Context, rec RequestLogRecord) error {
	now := rec.CreatedAt
	if now == "" {
		now = time.Now().UTC().Format(time.RFC3339)
	}
	errMsg := truncateRunes(strings.TrimSpace(rec.ErrorMessage), 512)
	errCode := truncateRunes(strings.TrimSpace(rec.ErrorCode), 96)
	_, err := s.writeDB.ExecContext(ctx, `
		INSERT INTO request_logs (
			request_id, account_id, gateway_key_id, provider, model,
			status_code, input_tokens, output_tokens, cache_creation_tokens, cache_read_tokens,
			latency_ms, ttft_ms, error_code, error_message, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.RequestID, rec.AccountID, rec.GatewayKeyID, rec.Provider, rec.Model,
		rec.StatusCode, rec.InputTokens, rec.OutputTokens, rec.CacheCreationTokens, rec.CacheReadTokens,
		rec.LatencyMs, rec.TTFTMs, errCode, errMsg, now,
	)
	if err != nil {
		return err
	}
	if strings.TrimSpace(rec.AccountID) != "" {
		_, _ = s.writeDB.ExecContext(ctx, `UPDATE hive_accounts SET last_used_at = ? WHERE id = ? AND (last_used_at = '' OR last_used_at < ?)`, now, rec.AccountID, now)
	}
	if requestLogWriteCounter.Add(1)%200 == 0 && requestLogPruneRunning.CompareAndSwap(false, true) {
		go func() {
			defer requestLogPruneRunning.Store(false)
			pCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cutoff := time.Now().UTC().AddDate(0, 0, -requestLogRetentionDays).Format(time.RFC3339)
			_, _ = s.writeDB.ExecContext(pCtx, `DELETE FROM request_logs WHERE created_at < ?`, cutoff)
			_, _ = s.writeDB.ExecContext(pCtx, `DELETE FROM request_logs WHERE id <= (SELECT id FROM request_logs ORDER BY id DESC LIMIT 1 OFFSET ?)`, requestLogMaxRows)
		}()
	}
	return nil
}

func finalizeUsageTotals(t *UsageTotals, ttftWeightedSum float64, ttftWeight int64) {
	t.ErrorRequests = t.Error400 + t.Error401 + t.Error429 + t.Error529 + t.ErrorOther
	t.TotalTokens = t.InputTokens + t.OutputTokens + t.CacheCreationTokens + t.CacheReadTokens
	if t.Requests > 0 {
		ok := t.Requests - t.ErrorRequests
		if ok < 0 {
			ok = 0
		}
		t.SuccessRate = math.Round(float64(ok)*10000/float64(t.Requests)) / 100
	}
	promptTotal := t.InputTokens + t.CacheCreationTokens + t.CacheReadTokens
	if promptTotal > 0 {
		t.CacheHitRate = math.Round(float64(t.CacheReadTokens)*10000/float64(promptTotal)) / 100
	}
	if ttftWeight > 0 {
		t.AvgTTFTMs = math.Round(ttftWeightedSum*10/float64(ttftWeight)) / 10
	}
}

// QueryUsageSummary aggregates usage_rollups over the requested period into totals, time series, and multi-dimensional groups.
func (s *Store) QueryUsageSummary(ctx context.Context, f UsageQueryFilter) (*UsageSummary, error) {
	period := strings.ToLower(strings.TrimSpace(f.Period))
	now := time.Now().UTC()
	nowHour := now.Truncate(time.Hour)
	nowDay := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	var since string
	var expectedBuckets []string
	bucketUnit := "day"
	switch period {
	case "", "24h":
		period = "24h"
		start := nowHour.Add(-23 * time.Hour)
		since = start.Format("2006-01-02T15:00:00Z")
		bucketUnit = "hour"
		for i := 0; i < 24; i++ {
			expectedBuckets = append(expectedBuckets, start.Add(time.Duration(i)*time.Hour).Format("2006-01-02T15:00:00Z"))
		}
	case "7d":
		start := nowDay.AddDate(0, 0, -6)
		since = start.Format("2006-01-02T00:00:00Z")
		for i := 0; i < 7; i++ {
			expectedBuckets = append(expectedBuckets, start.AddDate(0, 0, i).Format("2006-01-02"))
		}
	case "30d":
		start := nowDay.AddDate(0, 0, -29)
		since = start.Format("2006-01-02T00:00:00Z")
		for i := 0; i < 30; i++ {
			expectedBuckets = append(expectedBuckets, start.AddDate(0, 0, i).Format("2006-01-02"))
		}
	case "all":
		since = ""
	default:
		period = "7d"
		start := nowDay.AddDate(0, 0, -6)
		since = start.Format("2006-01-02T00:00:00Z")
		for i := 0; i < 7; i++ {
			expectedBuckets = append(expectedBuckets, start.AddDate(0, 0, i).Format("2006-01-02"))
		}
	}

	where := []string{"1=1"}
	args := []any{}
	if since != "" {
		where = append(where, "bucket_hour >= ?")
		args = append(args, since)
	}
	if p := strings.TrimSpace(f.Provider); p != "" && p != "all" {
		where = append(where, "provider = ?")
		args = append(args, p)
	}
	if a := strings.TrimSpace(f.AccountID); a != "" {
		where = append(where, "account_id = ?")
		args = append(args, a)
	}
	if k := strings.TrimSpace(f.GatewayKeyID); k != "" {
		where = append(where, "gateway_key_id = ?")
		args = append(args, k)
	}

	// Lookup friendly names for accounts and gateway keys.
	accNames := map[string][2]string{} // id -> [label, email]
	if aRows, err := s.readDB.QueryContext(ctx, `SELECT id, label, email FROM hive_accounts`); err == nil {
		for aRows.Next() {
			var id, label, email string
			if aRows.Scan(&id, &label, &email) == nil {
				accNames[id] = [2]string{label, email}
			}
		}
		_ = aRows.Close()
	}
	keyNames := map[string]string{}
	if kRows, err := s.readDB.QueryContext(ctx, `SELECT id, name FROM gateway_keys`); err == nil {
		for kRows.Next() {
			var id, name string
			if kRows.Scan(&id, &name) == nil {
				keyNames[id] = name
			}
		}
		_ = kRows.Close()
	}

	rows, err := s.readDB.QueryContext(ctx, `
		SELECT bucket_hour, account_id, gateway_key_id, provider, model,
		       requests, input_tokens, output_tokens, cache_creation_tokens, cache_read_tokens,
		       error_400_safety, error_401, error_429, error_529, error_other, avg_ttft_ms, ttft_sum_ms, ttft_count
		FROM usage_rollups
		WHERE `+strings.Join(where, " AND "), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type accum struct {
		row        UsageGroupRow
		ttftSum    float64
		ttftWeight int64
	}
	addTo := func(m map[string]*accum, key, id, name, sub, prov string, reqs, inTok, outTok, ccTok, crTok, e400, e401, e429, e529, eOther int64, ttftSum float64, ttftCount int64) {
		a, ok := m[key]
		if !ok {
			a = &accum{row: UsageGroupRow{ID: id, Name: name, Sub: sub, Provider: prov}}
			m[key] = a
		}
		a.row.Requests += reqs
		a.row.InputTokens += inTok
		a.row.OutputTokens += outTok
		a.row.CacheCreationTokens += ccTok
		a.row.CacheReadTokens += crTok
		a.row.Error400 += e400
		a.row.Error401 += e401
		a.row.Error429 += e429
		a.row.Error529 += e529
		a.row.ErrorOther += eOther
		if ttftCount > 0 && ttftSum > 0 {
			a.ttftSum += ttftSum
			a.ttftWeight += ttftCount
		}
	}

	var totals UsageTotals
	var totTTFTSum float64
	var totTTFTWeight int64
	seriesMap := map[string]*UsageSeriesPoint{}
	for _, b := range expectedBuckets {
		seriesMap[b] = &UsageSeriesPoint{Bucket: b}
	}
	byAcc := map[string]*accum{}
	byMod := map[string]*accum{}
	byProv := map[string]*accum{}
	byKey := map[string]*accum{}

	for rows.Next() {
		var bucketHour, accID, keyID, prov, model string
		var reqs, inTok, outTok, ccTok, crTok, e400, e401, e429, e529, eOther, ttftCount int64
		var avgTTFT, ttftSum float64
		if err := rows.Scan(&bucketHour, &accID, &keyID, &prov, &model, &reqs, &inTok, &outTok, &ccTok, &crTok, &e400, &e401, &e429, &e529, &eOther, &avgTTFT, &ttftSum, &ttftCount); err != nil {
			return nil, err
		}
		if ttftCount == 0 && avgTTFT > 0 && reqs > 0 {
			ttftSum = avgTTFT * float64(reqs)
			ttftCount = reqs
		}
		errCount := e400 + e401 + e429 + e529 + eOther

		totals.Requests += reqs
		totals.InputTokens += inTok
		totals.OutputTokens += outTok
		totals.CacheCreationTokens += ccTok
		totals.CacheReadTokens += crTok
		totals.Error400 += e400
		totals.Error401 += e401
		totals.Error429 += e429
		totals.Error529 += e529
		totals.ErrorOther += eOther
		if ttftCount > 0 && ttftSum > 0 {
			totTTFTSum += ttftSum
			totTTFTWeight += ttftCount
		}

		bucketKey := bucketHour
		if bucketUnit == "day" && len(bucketHour) >= 10 {
			bucketKey = bucketHour[:10]
		}
		pt, ok := seriesMap[bucketKey]
		if !ok {
			pt = &UsageSeriesPoint{Bucket: bucketKey}
			seriesMap[bucketKey] = pt
		}
		pt.Requests += reqs
		pt.ErrorRequests += errCount
		pt.InputTokens += inTok
		pt.OutputTokens += outTok
		pt.CacheCreationTokens += ccTok
		pt.CacheReadTokens += crTok
		pt.TotalTokens += inTok + outTok + ccTok + crTok

		accLabel := accID
		accSub := prov
		if meta, ok := accNames[accID]; ok {
			label := strings.TrimSpace(meta[0])
			email := strings.TrimSpace(meta[1])
			if email != "" {
				accLabel = email
				if label != "" && label != email {
					accSub = label
				}
			} else if label != "" {
				accLabel = label
			}
		}
		addTo(byAcc, accID, accID, accLabel, accSub, prov, reqs, inTok, outTok, ccTok, crTok, e400, e401, e429, e529, eOther, ttftSum, ttftCount)
		addTo(byMod, prov+":"+model, model, model, prov, prov, reqs, inTok, outTok, ccTok, crTok, e400, e401, e429, e529, eOther, ttftSum, ttftCount)
		addTo(byProv, prov, prov, prov, "", prov, reqs, inTok, outTok, ccTok, crTok, e400, e401, e429, e529, eOther, ttftSum, ttftCount)

		kName := keyNames[keyID]
		if kName == "" {
			kName = keyID
		}
		addTo(byKey, keyID, keyID, kName, keyID, "", reqs, inTok, outTok, ccTok, crTok, e400, e401, e429, e529, eOther, ttftSum, ttftCount)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	finalizeUsageTotals(&totals, totTTFTSum, totTTFTWeight)

	series := make([]UsageSeriesPoint, 0, len(seriesMap))
	for _, pt := range seriesMap {
		series = append(series, *pt)
	}
	sort.Slice(series, func(i, j int) bool { return series[i].Bucket < series[j].Bucket })

	toSorted := func(m map[string]*accum) []UsageGroupRow {
		out := make([]UsageGroupRow, 0, len(m))
		for _, a := range m {
			finalizeUsageTotals(&a.row.UsageTotals, a.ttftSum, a.ttftWeight)
			out = append(out, a.row)
		}
		sort.Slice(out, func(i, j int) bool {
			if out[i].TotalTokens != out[j].TotalTokens {
				return out[i].TotalTokens > out[j].TotalTokens
			}
			if out[i].Requests != out[j].Requests {
				return out[i].Requests > out[j].Requests
			}
			return out[i].ID < out[j].ID
		})
		return out
	}

	return &UsageSummary{
		Period:       period,
		BucketUnit:   bucketUnit,
		Since:        since,
		Totals:       totals,
		Series:       series,
		ByAccount:    toSorted(byAcc),
		ByModel:      toSorted(byMod),
		ByProvider:   toSorted(byProv),
		ByGatewayKey: toSorted(byKey),
	}, nil
}

// QueryRequestLogs returns paginated recent request logs filtered by provider/account/key/model/error status.
func (s *Store) QueryRequestLogs(ctx context.Context, f RequestLogsFilter) ([]RequestLogRecord, int64, error) {
	limit, offset := NormalizeRequestLogsPagination(f.Limit, f.Offset)

	where := []string{"1=1"}
	args := []any{}
	if p := strings.TrimSpace(f.Provider); p != "" && p != "all" {
		where = append(where, "provider = ?")
		args = append(args, p)
	}
	if a := strings.TrimSpace(f.AccountID); a != "" {
		where = append(where, "account_id = ?")
		args = append(args, a)
	}
	if k := strings.TrimSpace(f.GatewayKeyID); k != "" {
		where = append(where, "gateway_key_id = ?")
		args = append(args, k)
	}
	if m := strings.TrimSpace(f.Model); m != "" {
		where = append(where, "model = ?")
		args = append(args, m)
	}
	if f.OnlyErrors {
		where = append(where, "(status_code >= 400 OR error_code != '' OR error_message != '')")
	}

	whereSQL := strings.Join(where, " AND ")
	var total int64
	if err := s.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM request_logs WHERE `+whereSQL, args...).Scan(&total); err != nil {
		return nil, 0, err
	}

	accLabels := map[string]string{}
	if aRows, err := s.readDB.QueryContext(ctx, `SELECT id, email, label FROM hive_accounts`); err == nil {
		for aRows.Next() {
			var id, email, label string
			if aRows.Scan(&id, &email, &label) == nil {
				if e := strings.TrimSpace(email); e != "" {
					accLabels[id] = e
				} else if l := strings.TrimSpace(label); l != "" {
					accLabels[id] = l
				}
			}
		}
		_ = aRows.Close()
	}
	keyNames := map[string]string{}
	if kRows, err := s.readDB.QueryContext(ctx, `SELECT id, name FROM gateway_keys`); err == nil {
		for kRows.Next() {
			var id, name string
			if kRows.Scan(&id, &name) == nil && name != "" {
				keyNames[id] = name
			}
		}
		_ = kRows.Close()
	}

	qArgs := append(append([]any{}, args...), limit, offset)
	rows, err := s.readDB.QueryContext(ctx, `
		SELECT id, request_id, account_id, gateway_key_id, provider, model,
		       status_code, input_tokens, output_tokens, cache_creation_tokens, cache_read_tokens,
		       latency_ms, ttft_ms, error_code, error_message, created_at
		FROM request_logs
		WHERE `+whereSQL+`
		ORDER BY id DESC
		LIMIT ? OFFSET ?`, qArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	out := make([]RequestLogRecord, 0, limit)
	for rows.Next() {
		var r RequestLogRecord
		if err := rows.Scan(
			&r.ID, &r.RequestID, &r.AccountID, &r.GatewayKeyID, &r.Provider, &r.Model,
			&r.StatusCode, &r.InputTokens, &r.OutputTokens, &r.CacheCreationTokens, &r.CacheReadTokens,
			&r.LatencyMs, &r.TTFTMs, &r.ErrorCode, &r.ErrorMessage, &r.CreatedAt,
		); err != nil {
			return nil, 0, err
		}
		r.AccountLabel = accLabels[r.AccountID]
		r.GatewayKeyName = keyNames[r.GatewayKeyID]
		out = append(out, r)
	}
	return out, total, rows.Err()
}
