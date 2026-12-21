package pool

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/jackc/pgproto3/v2"

	"github.com/dersuercan/pg-shard-smart-router/internal/config"
)

type BackendConn struct {
	nodeID   string
	conn     net.Conn
	frontend *pgproto3.Frontend
	lastUsed time.Time
	closed   bool
}

func DialBackend(ctx context.Context, node config.NodeConfig, timeout time.Duration) (*BackendConn, error) {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	dialer := &net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(ctx, "tcp", node.Addr())
	if err != nil {
		return nil, fmt.Errorf("dial %s (%s): %w", node.ID, node.Addr(), err)
	}

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Now().Add(timeout))
	}

	bc := &BackendConn{
		nodeID:   node.ID,
		conn:     conn,
		frontend: pgproto3.NewFrontend(pgproto3.NewChunkReader(conn), conn),
		lastUsed: time.Now(),
	}

	if err := bc.handshake(node); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("handshake %s: %w", node.ID, err)
	}

	_ = conn.SetDeadline(time.Time{})
	return bc, nil
}

func (b *BackendConn) handshake(node config.NodeConfig) error {
	startup := &pgproto3.StartupMessage{
		ProtocolVersion: pgproto3.ProtocolVersionNumber,
		Parameters: map[string]string{
			"user":     node.User,
			"database": node.Database,
		},
	}
	if err := b.Send(startup); err != nil {
		return fmt.Errorf("send startup: %w", err)
	}

	for {
		msg, err := b.Receive()
		if err != nil {
			return fmt.Errorf("receive startup response: %w", err)
		}

		switch m := msg.(type) {
		case *pgproto3.AuthenticationOk, *pgproto3.ParameterStatus, *pgproto3.BackendKeyData, *pgproto3.NoticeResponse:
		case *pgproto3.AuthenticationCleartextPassword:
			if err := b.Send(&pgproto3.PasswordMessage{Password: node.Password}); err != nil {
				return fmt.Errorf("send cleartext password: %w", err)
			}
		case *pgproto3.AuthenticationMD5Password:
			if err := b.Send(&pgproto3.PasswordMessage{Password: md5Password(node.User, node.Password, m.Salt)}); err != nil {
				return fmt.Errorf("send md5 password: %w", err)
			}
		case *pgproto3.ReadyForQuery:
			return nil
		case *pgproto3.ErrorResponse:
			return fmt.Errorf("postgres auth error (%s): %s", m.Code, m.Message)
		default:
			return fmt.Errorf("unsupported startup message %T", msg)
		}
	}
}

func md5Password(user, password string, salt [4]byte) string {
	inner := md5.Sum([]byte(password + user))
	outer := md5.Sum(append([]byte(hex.EncodeToString(inner[:])), salt[:]...))
	return "md5" + hex.EncodeToString(outer[:])
}

func (b *BackendConn) Send(msg pgproto3.FrontendMessage) error {
	buf, err := msg.Encode(nil)
	if err != nil {
		return err
	}
	_, err = b.conn.Write(buf)
	return err
}

func (b *BackendConn) Receive() (pgproto3.BackendMessage, error) {
	return b.frontend.Receive()
}

func (b *BackendConn) Ping(ctx context.Context) error {
	if deadline, ok := ctx.Deadline(); ok {
		_ = b.conn.SetDeadline(deadline)
		defer func() { _ = b.conn.SetDeadline(time.Time{}) }()
	}
	if err := b.Send(&pgproto3.Query{String: "SELECT 1"}); err != nil {
		return err
	}
	for {
		msg, err := b.Receive()
		if err != nil {
			return err
		}
		switch m := msg.(type) {
		case *pgproto3.ReadyForQuery:
			return nil
		case *pgproto3.ErrorResponse:
			return errors.New(m.Message)
		}
	}
}

func (b *BackendConn) NodeID() string {
	return b.nodeID
}

func (b *BackendConn) Close() error {
	if b.closed {
		return nil
	}
	b.closed = true
	_ = b.Send(&pgproto3.Terminate{})
	return b.conn.Close()
}
