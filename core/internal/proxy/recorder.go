package proxy

import (
	"context"
	"net/http"
	"time"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/pkg/logger"
)

// recordSink is the seam under OutcomeRecorder. UsageTracker satisfies it
// in production; tests provide an in-memory sink.
type recordSink interface {
	RecordRequest(ctx context.Context, record RequestRecord) error
}

// OutcomeRecorder turns upstream attempt outcomes into RequestRecords and
// schedules their write. It is the single place that knows the recording
// rules: only successful attempts contribute a response time, HTTP success
// requires a response, CONNECT failure carries no status code, and every
// record carries the proxy address when known.
type OutcomeRecorder struct {
	sink   recordSink
	logger *logger.Logger
}

// NewOutcomeRecorder builds a recorder over the given sink.
func NewOutcomeRecorder(sink recordSink, log *logger.Logger) *OutcomeRecorder {
	return &OutcomeRecorder{sink: sink, logger: log}
}

// HTTPAttempt records the outcome of one selected upstream proxy for an
// HTTP request (after any per-proxy retries).
func (r *OutcomeRecorder) HTTPAttempt(proxy *models.Proxy, req *http.Request, resp *http.Response, err error, elapsed time.Duration, ts time.Time) {
	if r == nil || proxy == nil || req == nil {
		return
	}
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	success := err == nil && resp != nil
	r.record(proxy, req.Method, req.URL.String(), status, success, elapsed, err, ts)
}

// TunnelAttempt records a failed CONNECT establishment attempt. A
// successful establishment is recorded later by TunnelClosed, once the
// tunnel outcome is known.
func (r *OutcomeRecorder) TunnelAttempt(proxy *models.Proxy, host string, err error, elapsed time.Duration, ts time.Time) {
	if r == nil || proxy == nil || err == nil {
		return
	}
	r.record(proxy, "CONNECT", "CONNECT://"+host, 0, false, elapsed, err, ts)
}

// TunnelClosed records the final outcome of an established CONNECT tunnel.
func (r *OutcomeRecorder) TunnelClosed(proxy *models.Proxy, host string, copyErr error, elapsed time.Duration, ts time.Time) {
	if r == nil || proxy == nil {
		return
	}
	r.record(proxy, "CONNECT", "CONNECT://"+host, http.StatusOK, copyErr == nil, elapsed, copyErr, ts)
}

func (r *OutcomeRecorder) record(proxy *models.Proxy, method, url string, status int, success bool, elapsed time.Duration, err error, ts time.Time) {
	if r == nil || r.sink == nil || proxy == nil || proxy.ID <= 0 {
		return
	}
	if ts.IsZero() {
		ts = time.Now()
	}
	record := RequestRecord{
		ProxyID:      proxy.ID,
		ProxyAddress: proxy.Address,
		RequestedURL: url,
		Method:       method,
		Success:      success,
		StatusCode:   status,
		Timestamp:    ts,
	}
	// Only record response time for successful attempts so failures don't
	// pollute avg_response_time / MaxResponseTime toward 0 (AUD-38).
	if success {
		record.ResponseTime = int(elapsed.Milliseconds())
	}
	if err != nil {
		record.ErrorMessage = err.Error()
	}

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if recordErr := r.sink.RecordRequest(ctx, record); recordErr != nil && r.logger != nil {
			r.logger.Error("failed to record proxy request", "error", recordErr)
		}
	}()
}
