package dblog

import (
	"context"
	"database/sql"
	"strings"

	_ "github.com/denisenkom/go-mssqldb"
)

type DatabaseOperation struct {
	ConnectString string
	DatabaseName  string
	db            *sql.DB
}

type DBSession struct {
	conn *sql.Conn
}

func NewDatabaseOperation(connectString string) *DatabaseOperation {
	return &DatabaseOperation{
		ConnectString: connectString,
		DatabaseName:  parseDatabaseName(connectString),
	}
}

func (d *DatabaseOperation) RefreshConnect(ctx context.Context) error {
	if d.db != nil {
		if err := d.db.PingContext(ctx); err == nil {
			return nil
		}
	}

	logf("connecting with conn=%s", redactConnString(d.ConnectString))
	db, err := sql.Open("sqlserver", d.ConnectString)
	if err != nil {
		logf("sql.Open error: %v", err)
		return err
	}

	d.db = db
	if err := d.db.PingContext(ctx); err != nil {
		logf("Ping error: %v", err)
		return err
	}
	return nil
}

func (d *DatabaseOperation) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if err := d.RefreshConnect(ctx); err != nil {
		return nil, err
	}
	return d.db.QueryContext(ctx, query, args...)
}

func (d *DatabaseOperation) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	_ = d.RefreshConnect(ctx)
	return d.db.QueryRowContext(ctx, query, args...)
}

func (d *DatabaseOperation) ExecContext(ctx context.Context, query string, args ...any) error {
	if err := d.RefreshConnect(ctx); err != nil {
		return err
	}
	_, err := d.db.ExecContext(ctx, query, args...)
	return err
}

func (d *DatabaseOperation) Close() error {
	if d.db != nil {
		return d.db.Close()
	}
	return nil
}

func (d *DatabaseOperation) OpenSession(ctx context.Context) (*DBSession, error) {
	if err := d.RefreshConnect(ctx); err != nil {
		return nil, err
	}
	conn, err := d.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	return &DBSession{conn: conn}, nil
}

func (s *DBSession) Close() error {
	if s == nil || s.conn == nil {
		return nil
	}
	return s.conn.Close()
}

func (s *DBSession) ExecContext(ctx context.Context, query string, args ...any) error {
	_, err := s.conn.ExecContext(ctx, query, args...)
	return err
}

func (s *DBSession) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return s.conn.QueryContext(ctx, query, args...)
}

func (s *DBSession) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return s.conn.QueryRowContext(ctx, query, args...)
}

func parseDatabaseName(connectString string) string {
	parts := strings.Split(connectString, ";")
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(kv[0]))
		val := strings.TrimSpace(kv[1])
		if key == "database" || key == "initial catalog" {
			return val
		}
	}
	return ""
}
