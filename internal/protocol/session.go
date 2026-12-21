package protocol

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgproto3/v2"

	"github.com/dersuercan/pg-shard-smart-router/internal/metrics"
	"github.com/dersuercan/pg-shard-smart-router/internal/parser"
	"github.com/dersuercan/pg-shard-smart-router/internal/pool"
	"github.com/dersuercan/pg-shard-smart-router/internal/router"
)

type session struct {
	id       uint64
	conn     net.Conn
	backend  *pgproto3.Backend
	analyzer *parser.Analyzer
	router   *router.Router
	pools    *pool.Manager
	metrics  *metrics.Metrics
	logger   *slog.Logger

	tenant      string
	inTx        bool
	txShardID   string
	txConn      *pool.BackendConn
	lastWriteAt map[string]time.Time

	prepared map[string]*pgproto3.Parse
	extBuf   []pgproto3.FrontendMessage
}

func newSession(
	id uint64,
	conn net.Conn,
	analyzer *parser.Analyzer,
	rtr *router.Router,
	pools *pool.Manager,
	m *metrics.Metrics,
	logger *slog.Logger,
) *session {
	return &session{
		id:          id,
		conn:        conn,
		backend:     pgproto3.NewBackend(pgproto3.NewChunkReader(conn), conn),
		analyzer:    analyzer,
		router:      rtr,
		pools:       pools,
		metrics:     m,
		logger:      logger.With("session_id", id, "client", conn.RemoteAddr().String()),
		lastWriteAt: make(map[string]time.Time),
		prepared:    make(map[string]*pgproto3.Parse),
	}
}

func (s *session) serve(ctx context.Context) {
	defer func() {
		s.cleanupTx()
		_ = s.conn.Close()
	}()

	if err := s.handleStartup(); err != nil {
		if !errors.Is(err, io.EOF) {
			s.logger.Debug("startup failed", "error", err)
		}
		return
	}

	for ctx.Err() == nil {
		msg, err := s.backend.Receive()
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				s.logger.Debug("client read error", "error", err)
			}
			return
		}

		switch m := msg.(type) {
		case *pgproto3.Query:
			if err := s.handleSimpleQuery(ctx, m); err != nil {
				s.logger.Debug("simple query failed", "error", err)
				return
			}
		case *pgproto3.Parse:
			cp := *m
			s.prepared[m.Name] = &cp
			s.extBuf = append(s.extBuf, &cp)
		case *pgproto3.Bind:
			cp := *m
			s.extBuf = append(s.extBuf, &cp)
		case *pgproto3.Describe:
			cp := *m
			s.extBuf = append(s.extBuf, &cp)
		case *pgproto3.Execute:
			cp := *m
			s.extBuf = append(s.extBuf, &cp)
		case *pgproto3.Close:
			cp := *m
			if m.ObjectType == 'S' {
				delete(s.prepared, m.Name)
			}
			s.extBuf = append(s.extBuf, &cp)
		case *pgproto3.Sync:
			if err := s.handleExtendedSync(ctx); err != nil {
				s.logger.Debug("extended query sync failed", "error", err)
				return
			}
		case *pgproto3.Flush:
		case *pgproto3.Terminate:
			return
		default:
			s.logger.Debug("ignoring unsupported client message", "type", fmt.Sprintf("%T", msg))
		}
	}
}

func (s *session) handleStartup() error {
	for {
		msg, err := s.backend.ReceiveStartupMessage()
		if err != nil {
			return err
		}

		switch m := msg.(type) {
		case *pgproto3.SSLRequest:
			if _, err := s.conn.Write([]byte{'N'}); err != nil {
				return err
			}
		case *pgproto3.CancelRequest:
			return io.EOF
		case *pgproto3.StartupMessage:
			s.extractStartupTenant(m.Parameters)
			return s.writeMessages(
				&pgproto3.AuthenticationOk{},
				&pgproto3.ParameterStatus{Name: "server_version", Value: "16.0"},
				&pgproto3.ParameterStatus{Name: "server_encoding", Value: "UTF8"},
				&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"},
				&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"},
				&pgproto3.ParameterStatus{Name: "DateStyle", Value: "ISO, MDY"},
				&pgproto3.BackendKeyData{ProcessID: uint32(s.id), SecretKey: 1},
				&pgproto3.ReadyForQuery{TxStatus: 'I'},
			)
		default:
			return fmt.Errorf("unexpected startup message %T", msg)
		}
	}
}

func (s *session) extractStartupTenant(params map[string]string) {
	if user, ok := params["user"]; ok {
		if idx := strings.IndexByte(user, '.'); idx > 0 && idx < len(user)-1 {
			s.tenant = user[idx+1:]
		}
	}
	if opts, ok := params["options"]; ok && s.tenant == "" {
		for _, tok := range strings.Fields(opts) {
			if k, v, found := strings.Cut(tok, "="); found && strings.HasSuffix(strings.ToLower(k), "tenant_id") {
				s.tenant = strings.Trim(v, "'\"")
			}
		}
	}
}

func (s *session) handleSimpleQuery(ctx context.Context, q *pgproto3.Query) error {
	analysis, err := s.analyzer.Analyze(q.String)
	if err != nil {
		return s.sendError("42601", fmt.Sprintf("syntax error: %v", err))
	}

	completeSimple := func(tag string) error {
		return s.writeMessages(
			&pgproto3.CommandComplete{CommandTag: []byte(tag)},
			&pgproto3.ReadyForQuery{TxStatus: s.txStatusByte()},
		)
	}

	switch analysis.Kind {
	case parser.StmtSetTenant:
		s.tenant = analysis.TenantValue
		return completeSimple("SET")
	case parser.StmtResetTenant:
		s.tenant = ""
		return completeSimple("RESET")
	case parser.StmtTxBegin:
		if !s.inTx {
			s.inTx = true
			s.txShardID = ""
		}
		return completeSimple("BEGIN")
	case parser.StmtTxCommit, parser.StmtTxRollback:
		return s.endTx(analysis.Kind == parser.StmtTxCommit, func(bc *pool.BackendConn) error {
			return bc.Send(q)
		}, completeSimple)
	}

	shardKey := analysis.ShardKey
	if shardKey == "" {
		shardKey = s.tenant
	}
	return s.execute(ctx, analysis.Kind, shardKey, func(bc *pool.BackendConn) error {
		return bc.Send(q)
	})
}

func (s *session) handleExtendedSync(ctx context.Context) error {
	batch := s.extBuf
	s.extBuf = nil

	if len(batch) == 0 {
		return s.writeMessages(&pgproto3.ReadyForQuery{TxStatus: s.txStatusByte()})
	}

	var sqlText string
	var bindMsg *pgproto3.Bind
	var hasParse bool

	for _, msg := range batch {
		switch m := msg.(type) {
		case *pgproto3.Parse:
			sqlText = m.Query
			hasParse = true
		case *pgproto3.Bind:
			bindMsg = m
			if sqlText == "" {
				if p, ok := s.prepared[m.PreparedStatement]; ok {
					sqlText = p.Query
				}
			}
		}
	}

	if sqlText == "" {
		var resp []pgproto3.BackendMessage
		for _, msg := range batch {
			if _, ok := msg.(*pgproto3.Close); ok {
				resp = append(resp, &pgproto3.CloseComplete{})
			}
		}
		resp = append(resp, &pgproto3.ReadyForQuery{TxStatus: s.txStatusByte()})
		return s.writeMessages(resp...)
	}

	analysis, err := s.analyzer.Analyze(sqlText)
	if err != nil {
		return s.sendError("42601", fmt.Sprintf("syntax error: %v", err))
	}

	completeExtended := func(tag string) error {
		return s.sendExtendedSyntheticComplete(batch, tag)
	}

	switch analysis.Kind {
	case parser.StmtSetTenant:
		s.tenant = analysis.TenantValue
		return completeExtended("SET")
	case parser.StmtResetTenant:
		s.tenant = ""
		return completeExtended("RESET")
	case parser.StmtTxBegin:
		if !s.inTx {
			s.inTx = true
			s.txShardID = ""
		}
		return completeExtended("BEGIN")
	case parser.StmtTxCommit, parser.StmtTxRollback:
		return s.endTx(analysis.Kind == parser.StmtTxCommit, func(bc *pool.BackendConn) error {
			return sendBatchWithSync(bc, batch)
		}, completeExtended)
	}

	shardKey := analysis.ShardKey
	if shardKey == "" && analysis.ShardKeyParamIdx > 0 && bindMsg != nil {
		shardKey = extractBindParam(bindMsg, analysis.ShardKeyParamIdx-1)
	}
	if shardKey == "" {
		shardKey = s.tenant
	}

	return s.execute(ctx, analysis.Kind, shardKey, func(bc *pool.BackendConn) error {
		if !hasParse && bindMsg != nil && bindMsg.PreparedStatement != "" {
			if p, ok := s.prepared[bindMsg.PreparedStatement]; ok {
				if err := bc.Send(p); err != nil {
					return err
				}
			}
		}
		return sendBatchWithSync(bc, batch)
	})
}

func (s *session) execute(ctx context.Context, kind parser.StmtKind, shardKey string, sendFn func(*pool.BackendConn) error) error {
	target, err := s.resolveTarget(kind, shardKey)
	if err != nil {
		return s.sendRoutingError(err)
	}

	start := time.Now()
	bc, release, err := s.acquireForExecution(ctx, target)
	if err != nil {
		s.recordMetric(target, "error", time.Since(start))
		return s.sendError("08006", fmt.Sprintf("backend connection failed: %v", err))
	}

	if err := sendFn(bc); err != nil {
		s.discardConn(bc)
		s.recordMetric(target, "error", time.Since(start))
		return s.sendError("08006", fmt.Sprintf("backend write failed: %v", err))
	}

	hadPGError, proxyErr := s.relayUntilReady(bc)
	if proxyErr != nil {
		s.discardConn(bc)
		s.recordMetric(target, "error", time.Since(start))
		return proxyErr
	}

	if release {
		s.pools.Release(bc)
	}
	if !hadPGError && kind == parser.StmtWrite {
		s.lastWriteAt[target.ShardID] = time.Now()
	}

	status := "ok"
	if hadPGError {
		status = "pg_error"
	}
	s.recordMetric(target, status, time.Since(start))
	return nil
}

func (s *session) endTx(isCommit bool, sendFn func(*pool.BackendConn) error, completeNoOp func(string) error) error {
	tag := "ROLLBACK"
	if isCommit {
		tag = "COMMIT"
	}

	bc := s.txConn
	shardID := s.txShardID
	s.resetTxState()

	if bc == nil {
		return completeNoOp(tag)
	}

	if err := sendFn(bc); err != nil {
		s.pools.Discard(bc)
		return s.sendError("08006", fmt.Sprintf("backend %s failed: %v", tag, err))
	}
	hadPGError, proxyErr := s.relayUntilReady(bc)
	if proxyErr != nil {
		s.pools.Discard(bc)
		return proxyErr
	}
	s.pools.Release(bc)
	if isCommit && !hadPGError {
		s.lastWriteAt[shardID] = time.Now()
	}
	return nil
}

func (s *session) resolveTarget(kind parser.StmtKind, shardKey string) (router.Target, error) {
	if s.txConn != nil && shardKey != "" {
		resolved, err := s.router.ResolveShard(shardKey)
		if err == nil && resolved != s.txShardID {
			return router.Target{}, fmt.Errorf("cross-shard transaction not supported (pinned to %s, query targets %s)", s.txShardID, resolved)
		}
	}

	return s.router.Route(router.RouteRequest{
		Kind:          kind,
		ShardKey:      shardKey,
		InTx:          s.inTx,
		PinnedShardID: s.txShardID,
		LastWriteAt:   s.lastWriteAt,
	})
}

func (s *session) acquireForExecution(ctx context.Context, target router.Target) (*pool.BackendConn, bool, error) {
	if s.inTx {
		if s.txConn != nil {
			return s.txConn, false, nil
		}
		bc, err := s.pools.Acquire(ctx, target.Node.ID)
		if err != nil {
			return nil, false, err
		}
		if err := sendAndDrainSimple(bc, "BEGIN"); err != nil {
			s.pools.Discard(bc)
			return nil, false, fmt.Errorf("start backend transaction: %w", err)
		}
		s.txConn = bc
		s.txShardID = target.ShardID
		return bc, false, nil
	}

	bc, err := s.pools.Acquire(ctx, target.Node.ID)
	if err != nil {
		return nil, false, err
	}
	return bc, true, nil
}

func (s *session) sendExtendedSyntheticComplete(batch []pgproto3.FrontendMessage, tag string) error {
	var resp []pgproto3.BackendMessage
	for _, msg := range batch {
		switch msg.(type) {
		case *pgproto3.Parse:
			resp = append(resp, &pgproto3.ParseComplete{})
		case *pgproto3.Bind:
			resp = append(resp, &pgproto3.BindComplete{})
		case *pgproto3.Describe:
			resp = append(resp, &pgproto3.NoData{})
		case *pgproto3.Execute:
			resp = append(resp, &pgproto3.CommandComplete{CommandTag: []byte(tag)})
		case *pgproto3.Close:
			resp = append(resp, &pgproto3.CloseComplete{})
		}
	}
	resp = append(resp, &pgproto3.ReadyForQuery{TxStatus: s.txStatusByte()})
	return s.writeMessages(resp...)
}

func (s *session) relayUntilReady(bc *pool.BackendConn) (bool, error) {
	var hadPGError bool
	for {
		msg, err := bc.Receive()
		if err != nil {
			return hadPGError, err
		}
		if _, isErr := msg.(*pgproto3.ErrorResponse); isErr {
			hadPGError = true
		}
		if err := s.writeMessages(msg); err != nil {
			return hadPGError, err
		}
		if _, done := msg.(*pgproto3.ReadyForQuery); done {
			return hadPGError, nil
		}
	}
}

func (s *session) discardConn(bc *pool.BackendConn) {
	if s.txConn == bc {
		s.resetTxState()
	}
	s.pools.Discard(bc)
}

func (s *session) cleanupTx() {
	if s.txConn != nil {
		_ = sendAndDrainSimple(s.txConn, "ROLLBACK")
		s.pools.Discard(s.txConn)
	}
	s.resetTxState()
}

func (s *session) resetTxState() {
	s.inTx = false
	s.txConn = nil
	s.txShardID = ""
}

func (s *session) sendRoutingError(err error) error {
	code := "0A000"
	reason := "routing_error"
	switch {
	case errors.Is(err, router.ErrMissingShardKey):
		reason = "missing_shard_key"
	case errors.Is(err, router.ErrShardUnavailable):
		code = "57P03"
		reason = "shard_unavailable"
	}
	if s.metrics != nil {
		s.metrics.RoutingErrors.WithLabelValues(reason).Inc()
	}
	return s.sendError(code, err.Error())
}

func (s *session) sendError(code, message string) error {
	return s.writeMessages(
		&pgproto3.ErrorResponse{Severity: "ERROR", Code: code, Message: message},
		&pgproto3.ReadyForQuery{TxStatus: s.txStatusByte()},
	)
}

func (s *session) writeMessages(msgs ...pgproto3.BackendMessage) error {
	var buf []byte
	var err error
	for _, m := range msgs {
		buf, err = m.Encode(buf)
		if err != nil {
			return err
		}
	}
	_, err = s.conn.Write(buf)
	return err
}

func (s *session) txStatusByte() byte {
	if s.inTx {
		return 'T'
	}
	return 'I'
}

func (s *session) recordMetric(target router.Target, status string, d time.Duration) {
	if s.metrics == nil {
		return
	}
	s.metrics.QueriesTotal.WithLabelValues(target.ShardID, string(target.Role), target.Reason, status).Inc()
	s.metrics.QueryDuration.WithLabelValues(target.ShardID, string(target.Role)).Observe(d.Seconds())
}

func sendBatchWithSync(bc *pool.BackendConn, batch []pgproto3.FrontendMessage) error {
	for _, msg := range batch {
		if err := bc.Send(msg); err != nil {
			return err
		}
	}
	return bc.Send(&pgproto3.Sync{})
}

func sendAndDrainSimple(bc *pool.BackendConn, sql string) error {
	if err := bc.Send(&pgproto3.Query{String: sql}); err != nil {
		return err
	}
	for {
		msg, err := bc.Receive()
		if err != nil {
			return err
		}
		switch m := msg.(type) {
		case *pgproto3.ErrorResponse:
			return errors.New(m.Message)
		case *pgproto3.ReadyForQuery:
			return nil
		}
	}
}

func extractBindParam(bind *pgproto3.Bind, idx int) string {
	if idx < 0 || idx >= len(bind.Parameters) || bind.Parameters[idx] == nil {
		return ""
	}
	raw := bind.Parameters[idx]
	format := int16(0)
	if len(bind.ParameterFormatCodes) == 1 {
		format = bind.ParameterFormatCodes[0]
	} else if idx < len(bind.ParameterFormatCodes) {
		format = bind.ParameterFormatCodes[idx]
	}

	if format == 0 {
		return string(raw)
	}
	switch len(raw) {
	case 2:
		return strconv.FormatInt(int64(int16(binary.BigEndian.Uint16(raw))), 10)
	case 4:
		return strconv.FormatInt(int64(int32(binary.BigEndian.Uint32(raw))), 10)
	case 8:
		return strconv.FormatInt(int64(binary.BigEndian.Uint64(raw)), 10)
	default:
		return string(raw)
	}
}
