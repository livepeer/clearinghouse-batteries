package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/big"
	"strings"
	"time"

	"github.com/livepeer/clearinghouse/internal/metrics"
	"github.com/livepeer/clearinghouse/internal/units"
	"github.com/prometheus/client_golang/prometheus"
)

type Envelope struct {
	ID   string          `json:"id"`
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}
type SignedTicketEvent struct {
	SessionID       string      `json:"session_id"`
	AuthID          string      `json:"auth_id"`
	App             string      `json:"app"`
	Pipeline        string      `json:"pipeline"`
	RequestID       string      `json:"request_id"`
	ManifestID      string      `json:"manifest_id"`
	Orchestrator    string      `json:"orch_address"`
	PMSessionID     string      `json:"pm_session_id"`
	ComputedFee     string      `json:"computed_fee"`
	ComputedFeeUSD  *string     `json:"computed_fee_usd"`
	Sequence        uint64      `json:"sequence_number"`
	NumTickets      int         `json:"num_tickets"`
	Started         int64       `json:"previous_time_unix"`
	Ended           int64       `json:"current_time_unix"`
	BillableSeconds json.Number `json:"billable_secs"`
	Pixels          json.Number `json:"pixels"`
}

// KafkaStream identifies a topic/partition checkpoint.
func KafkaStream(topic string, partition int) string {
	return fmt.Sprintf("%s:%d", topic, partition)
}

// Ingest commits an audit record, any financial postings, and the next Kafka offset together.
func (s *Store) Ingest(ctx context.Context, topic string, partition int, offset int64, raw []byte) error {
	if partition < 0 || partition > math.MaxInt32 {
		return errors.New("invalid Kafka partition")
	}
	if offset < 0 || offset == math.MaxInt64 {
		return errors.New("invalid Kafka offset")
	}
	if raw == nil {
		raw = []byte{} // SQLite binds a nil slice as NULL.
	}
	start := time.Now()
	var charge *big.Int
	var applied SignedTicketEvent
	var chargedCurrency string
	var outcome, detail, overdraw, overdrawCurrency string
	stream := KafkaStream(topic, partition)
	err := s.Write(ctx, func(tx *sql.Tx) error {
		var next int64
		err := tx.QueryRowContext(ctx, `SELECT next_position FROM ingestion_checkpoints WHERE source='kafka' AND stream=?`, stream).Scan(&next)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if offset < next {
			return nil
		}
		if offset > next {
			return fmt.Errorf("kafka offset gap for %s partition %d: expected %d, received %d", topic, partition, next, offset)
		}
		uid, now := ID(), time.Now().UnixMilli()
		status, reason := "applied", ""
		var env Envelope
		var ev SignedTicketEvent
		var eventID any
		var sessionID any
		if err := json.Unmarshal(raw, &env); err != nil || env.ID == "" || env.Type == "" || len(env.Data) == 0 {
			status, reason = "quarantined", "malformed envelope or missing event id/type/data"
		} else {
			eventID = env.ID
			var previous []byte
			err := tx.QueryRowContext(ctx, `SELECT raw_payload FROM usage_events WHERE event_id=?`, env.ID).Scan(&previous)
			if err == nil {
				eventID = nil
				if bytes.Equal(previous, raw) {
					status = "duplicate"
				} else {
					status, reason = "quarantined", "event id reused with different payload"
				}
			} else if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if status == "applied" {
				if env.Type != "create_signed_ticket" {
					status = "ignored"
				} else if err := json.Unmarshal(env.Data, &ev); err != nil {
					status, reason = "quarantined", "malformed signed-ticket data"
				}
			}
		}
		var allocation, currency string
		var feeUSD any
		var usdUnits *big.Int
		if status == "applied" {
			var state, app, paymentType, orch string
			err := tx.QueryRowContext(ctx, `SELECT s.allocation_id,s.state_id,s.app,s.payment_type,s.orchestrator,a.currency FROM payment_sessions s JOIN grant_allocations a ON a.id=s.allocation_id WHERE s.id=?`, ev.AuthID).Scan(&allocation, &state, &app, &paymentType, &orch, &currency)
			if errors.Is(err, sql.ErrNoRows) {
				status, reason = "quarantined", "missing auth_id or unknown payment session"
			} else if err != nil {
				return err
			} else {
				_, feeErr := Amount(ev.ComputedFee)
				if ev.ComputedFeeUSD != nil {
					rawUnits, err := units.DecimalToUnits(*ev.ComputedFeeUSD, "USD")
					if err != nil {
						feeErr = err
					} else {
						usdUnits, _ = Amount(rawUnits)
						feeUSD, _ = units.UnitsToDecimal(rawUnits)
					}
				}
				eventOrch, addrErr := Address(ev.Orchestrator)
				if ev.SessionID != state || ev.App != app || ev.Pipeline != paymentType || eventOrch != orch || addrErr != nil {
					status, reason = "quarantined", "event does not match session binding"
				} else if feeErr != nil || ev.NumTickets < 1 || ev.NumTickets > 100 || ev.RequestID == "" || !validHash(ev.PMSessionID) || ev.Ended <= 0 || ev.Started < 0 {
					status, reason = "quarantined", "invalid fee, ticket count, request, timestamp, or PM session"
				} else if currency == "usd" && usdUnits == nil {
					status, reason = "quarantined", "USD fee unavailable"
				} else {
					sessionID = ev.AuthID
					ev.Orchestrator = eventOrch
					ev.PMSessionID = strings.ToLower(ev.PMSessionID)
				}
			}
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO usage_events(id,event_id,topic,partition,offset,raw_payload,payment_session_id,pipeline,request_id,manifest_id,started_at_ms,ended_at_ms,billable_seconds,pixels,computed_fee_wei,computed_fee_usd,status,error,created_at_ms) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, uid, eventID, topic, partition, offset, raw, sessionID, ev.Pipeline, ev.RequestID, ev.ManifestID, ev.Started, ev.Ended, string(ev.BillableSeconds), string(ev.Pixels), ev.ComputedFee, feeUSD, status, reason, now); err != nil {
			return err
		}
		outcome, detail = status, reason
		if status == "quarantined" {
			if err := changeMetricCount(ctx, tx, "quarantines", QuarantineReason(reason), "", 1); err != nil {
				return err
			}
		}
		if status == "applied" {
			applied, chargedCurrency = ev, currency
			aid := ID()
			if _, err := tx.ExecContext(ctx, `INSERT INTO signing_authorizations VALUES (?,?,?,?,?,?,?,?,?,?,'signed',?)`, aid, uid, ev.AuthID, ev.RequestID, fmt.Sprint(ev.Sequence), ev.PMSessionID, ev.Orchestrator, ev.ComputedFee, feeUSD, ev.NumTickets, ev.Ended); err != nil {
				return err
			}
			n, _ := Amount(ev.ComputedFee)
			if currency == "usd" {
				n = usdUnits
			}
			charge = n
			if err := TransferCurrency(ctx, tx, "usage:"+env.ID, "signed usage", "signing_authorization", aid, "allocation_available", allocation, "allocation_spent", allocation, currency, n); err != nil {
				return err
			}
			balance, err := BalanceCurrency(ctx, tx, "allocation_available", allocation, currency)
			if err != nil {
				return err
			}
			if balance.Sign() <= 0 {
				if balance.Sign() < 0 {
					overdraw, overdrawCurrency = balance.String(), currency
				}
				r, err := tx.ExecContext(ctx, `UPDATE grant_allocations SET status='exhausted' WHERE id=? AND status='active'`, allocation)
				if err != nil {
					return err
				}
				n, err := r.RowsAffected()
				if err != nil {
					return err
				}
				if n > 0 {
					if err := changeInventory(ctx, tx, "allocations", currency, "active", "exhausted"); err != nil {
						return err
					}
				}
			}
			if err := rematch(ctx, tx, ev.PMSessionID, ev.Orchestrator); err != nil {
				return err
			}
		}
		return SetCheckpoint(ctx, tx, "kafka", stream, offset+1, "")
	})
	s.Metrics.Observe("accounting_ingest_duration_seconds", time.Since(start).Seconds(), nil)
	if err == nil && outcome != "" && s.Metrics != nil {
		s.Metrics.Add("usage_events_total", 1, []string{"topic", "partition", "outcome", "reason"}, topic, fmt.Sprint(partition), outcome, QuarantineReason(detail))
		s.Metrics.Snapshot("commit_"+stream, []prometheus.Metric{metrics.Gauge("accounting_last_commit_timestamp_seconds", float64(time.Now().UnixMilli())/1000, []string{"topic", "partition"}, topic, fmt.Sprint(partition))})
		if outcome == "applied" {
			s.Metrics.Add("accounting_tickets_total", float64(applied.NumTickets), nil)

			s.Metrics.AddAmount("accounting_charged_"+chargedCurrency+"_total", charge)
			delay := float64(time.Now().UnixMilli()-applied.Ended) / 1000
			if delay >= 0 && applied.Ended > 0 {
				s.Metrics.Observe("accounting_apply_delay_seconds", delay, nil)
			} else {
				s.Metrics.Add("accounting_invalid_event_timestamps_total", 1, nil)
			}
		}
	}
	if err == nil {
		if outcome == "quarantined" {
			slog.Warn("usage quarantined", "topic", topic, "partition", partition, "offset", offset, "reason", detail)
		}
		if overdraw != "" {
			available, conversionErr := units.UnitsToDecimal(overdraw)
			if conversionErr != nil {
				slog.Error("allocation overdraw amount invalid", "topic", topic, "partition", partition, "offset", offset, "error", conversionErr)
			} else {
				slog.Warn("allocation overdraw recorded", "topic", topic, "partition", partition, "offset", offset, "available", available, "currency", overdrawCurrency)
			}
		}
	}
	return err
}

func validHash(s string) bool {
	if len(s) != 66 || !strings.HasPrefix(s, "0x") {
		return false
	}
	for _, c := range strings.ToLower(s[2:]) {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func rematch(ctx context.Context, tx *sql.Tx, pm, orch string) error {
	rows, err := tx.QueryContext(ctx, `SELECT DISTINCT payment_session_id FROM signing_authorizations WHERE pm_session_id=? AND orchestrator=?`, pm, orch)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	status := "unmatched"
	var id any
	if len(ids) == 1 {
		status, id = "matched", ids[0]
	} else if len(ids) > 1 {
		status = "ambiguous"
	}
	// Stable attribution must not rewrite historical settlements or their counts.
	const changed = `pm_session_id=? AND recipient=? AND (match_status<>? OR payment_session_id IS NOT ?)`
	rows, err = tx.QueryContext(ctx, `SELECT status,match_status,count(*) FROM settlements WHERE `+changed+` GROUP BY status,match_status`, pm, orch, status, id)
	if err != nil {
		return err
	}
	type bucket struct {
		state, match string
		count        int64
	}
	var buckets []bucket
	for rows.Next() {
		var b bucket
		if err := rows.Scan(&b.state, &b.match, &b.count); err != nil {
			rows.Close()
			return err
		}
		buckets = append(buckets, b)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if len(buckets) == 0 {
		return nil
	}
	for _, b := range buckets {
		if b.match == status {
			continue
		}
		if err := changeMetricCount(ctx, tx, "settlements", b.state, b.match, -b.count); err != nil {
			return err
		}
		if err := changeMetricCount(ctx, tx, "settlements", b.state, status, b.count); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE settlements SET payment_session_id=?,match_status=? WHERE `+changed, id, status, pm, orch, status, id)
	return err
}

func QuarantineReason(detail string) string {
	switch detail {
	case "":
		return "none"
	case "malformed envelope or missing event id/type/data":
		return "envelope"
	case "event id reused with different payload":
		return "conflicting_id"
	case "malformed signed-ticket data":
		return "ticket_data"
	case "missing auth_id or unknown payment session":
		return "unknown_session"
	case "event does not match session binding":
		return "session_binding"
	case "invalid fee, ticket count, request, timestamp, or PM session":
		return "invalid_ticket"
	case "USD fee unavailable":
		return "missing_usd_fee"
	default:
		return "other"
	}
}
func MetricAmount(value string) float64 {
	n, ok := new(big.Int).SetString(value, 10)
	if !ok {
		return 0
	}
	f, _ := new(big.Rat).SetFrac(n, new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil)).Float64()
	return f
}
