package storage

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
	_ "github.com/mattn/go-sqlite3"
)

const schema = `
CREATE TABLE v2_meta(version INTEGER NOT NULL, cutover INTEGER NOT NULL);
CREATE TABLE v2_series(id INTEGER PRIMARY KEY, kind TEXT NOT NULL, identity TEXT UNIQUE NOT NULL, charge INTEGER NOT NULL);
CREATE INDEX v2_kind ON v2_series(kind);
CREATE TABLE v2_points(series_id INTEGER NOT NULL REFERENCES v2_series(id), at_ms INTEGER NOT NULL, body BLOB NOT NULL, charge INTEGER NOT NULL, PRIMARY KEY(series_id,at_ms)) WITHOUT ROWID;
CREATE INDEX v2_time ON v2_points(at_ms);
CREATE TABLE v2_cutoffs(kind TEXT PRIMARY KEY, at_ms INTEGER NOT NULL);`

func (s *Store) openSQL(ctx context.Context, path string) error {
	if path == "" || strings.HasPrefix(path, "file:") || strings.ContainsAny(path, "?\x00") || path == ":memory:" {
		return contract.ErrInvalid
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	db, err := sql.Open("sqlite3", abs+"?_busy_timeout=1500&_foreign_keys=on&_txlock=immediate")
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(1)
	s.path = abs
	success := false
	defer func() {
		if !success {
			db.Close()
		}
	}()
	var meta, legacy, other int
	err = db.QueryRowContext(ctx, `SELECT count(CASE WHEN name='v2_meta' THEN 1 END),
 count(CASE WHEN name IN ('nodes','pods') THEN 1 END),
 count(CASE WHEN name NOT IN ('nodes','pods') THEN 1 END)
 FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'`).Scan(&meta, &legacy, &other)
	if err != nil {
		return err
	}
	if meta == 0 {
		s.db = db
		if err = s.diskRoom(ctx); err != nil {
			return err
		}
		if other != 0 || legacy == 1 {
			return fmt.Errorf("unrecognized SQLite schema")
		}
		if legacy == 2 {
			for _, q := range []string{"SELECT uid,name,cpu,memory,storage,time FROM nodes LIMIT 0", "SELECT uid,name,namespace,container,cpu,memory,storage,time FROM pods LIMIT 0"} {
				rows, e := db.QueryContext(ctx, q)
				if e != nil {
					return e
				}
				rows.Close()
			}
			if err = backup(ctx, db, abs); err != nil {
				return err
			}
		}
		tx, e := db.BeginTx(ctx, nil)
		if e != nil {
			return e
		}
		defer tx.Rollback()
		if _, e = tx.ExecContext(ctx, schema); e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, "INSERT INTO v2_meta VALUES(1,?)", time.Now().UTC().UnixMilli()); e != nil {
			return e
		}
		if e = tx.Commit(); e != nil {
			return e
		}
	}
	var version, versions int
	if err = db.QueryRowContext(ctx, "SELECT version,cutover,count(*) OVER() FROM v2_meta").Scan(&version, &s.cutover, &versions); err != nil {
		return err
	}
	if version != 1 || versions != 1 || s.cutover <= 0 {
		return fmt.Errorf("unsupported storage schema %d", version)
	}
	if legacy != 2 {
		s.cutover = 0
	}
	if err = loadStats(ctx, db, &s.stats); err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, "SELECT kind,at_ms FROM v2_cutoffs")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var kind string
		var ms int64
		if err = rows.Scan(&kind, &ms); err != nil {
			return err
		}
		s.cutoffs[kind] = ms
	}
	if err = rows.Err(); err != nil {
		return err
	}
	s.db = db
	success = true
	return nil
}

// VACUUM INTO creates a consistent, independent snapshot including committed WAL data.
func backup(ctx context.Context, db *sql.DB, path string) error {
	available, err := freeBytes(filepath.Dir(path))
	if err != nil {
		return err
	}
	var pages, size uint64
	if err = db.QueryRowContext(ctx, "PRAGMA page_count").Scan(&pages); err != nil {
		return err
	}
	if err = db.QueryRowContext(ctx, "PRAGMA page_size").Scan(&size); err != nil {
		return err
	}
	if available < 2*pages*size+(8<<20) {
		return fmt.Errorf("insufficient migration space: %w", contract.ErrBudget)
	}
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".pre-v2-*.db")
	if err != nil {
		return err
	}
	name := f.Name()
	if err = f.Close(); err != nil {
		return err
	}
	if _, err = db.ExecContext(ctx, "VACUUM INTO ?", name); err != nil {
		os.Remove(name)
		return fmt.Errorf("backup failed: %w", err)
	}
	snap, err := sql.Open("sqlite3", name)
	if err != nil {
		return err
	}
	defer snap.Close()
	var check string
	if err = snap.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&check); err != nil {
		return err
	}
	if check != "ok" {
		return fmt.Errorf("backup failed integrity check")
	}
	return nil
}

type reader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func loadStats(ctx context.Context, db reader, st *contract.Stats) error {
	return db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM v2_series),count(*),
 coalesce(sum(charge),0)+(SELECT coalesce(sum(charge),0) FROM v2_series) FROM v2_points`).Scan(&st.Series, &st.Points, &st.Bytes)
}
func (s *Store) writeSQL(ctx context.Context, groups map[contract.Key]map[int64]point) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	st := s.stats
	insert, err := tx.PrepareContext(ctx, "INSERT INTO v2_points VALUES(?,?,?,?) ON CONFLICT(series_id,at_ms) DO NOTHING")
	if err != nil {
		return err
	}
	defer insert.Close()
	lookup, err := tx.PrepareContext(ctx, "SELECT id FROM v2_series WHERE identity=?")
	if err != nil {
		return err
	}
	defer lookup.Close()
	for key, rows := range groups {
		text := keyText(key)
		var id int64
		err = lookup.QueryRowContext(ctx, text).Scan(&id)
		if err == sql.ErrNoRows {
			res, e := tx.ExecContext(ctx, "INSERT INTO v2_series(kind,identity,charge) VALUES(?,?,?)", key.Resource.Kind, text, seriesCost(text))
			if e != nil {
				return e
			}
			id, err = res.LastInsertId()
			st.Series++
			st.Bytes += seriesCost(text)
		}
		if err != nil {
			return err
		}
		for _, p := range rows {
			res, e := insert.ExecContext(ctx, id, p.at, p.data, p.cost())
			if e != nil {
				return e
			}
			n, e := res.RowsAffected()
			if e != nil {
				return e
			}
			st.Points += n
			st.Bytes += n * p.cost()
			if n > 0 && !s.fits(st) {
				return contract.ErrBudget
			}
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	s.stats = st
	return nil
}
func (s *Store) rangeSQL(ctx context.Context, k contract.Key, start, end int64, max int) ([]contract.Sample, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT at_ms,body FROM v2_points WHERE series_id=(SELECT id FROM v2_series WHERE identity=?) AND at_ms>=? AND at_ms<? ORDER BY at_ms`, keyText(k), start, end)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []contract.Sample{}
	for rows.Next() {
		if len(out) >= max {
			return nil, contract.ErrBudget
		}
		var p point
		if err = rows.Scan(&p.at, &p.data); err != nil {
			return nil, err
		}
		v, e := p.sample(k)
		if e != nil {
			return nil, e
		}
		out = append(out, v)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *Store) pruneSQL(ctx context.Context, next map[string]int64) error {
	if len(next) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	st := s.stats
	// Count only the indexed ranges being removed. Keep accounting in the same transaction.
	for kind, ms := range next {
		if _, err = tx.ExecContext(ctx, "INSERT OR REPLACE INTO v2_cutoffs VALUES(?,?)", kind, ms); err != nil {
			return err
		}
		var n, charge int64
		if err = tx.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(p.charge),0) FROM v2_series s CROSS JOIN v2_points p WHERE s.kind=? AND p.series_id=s.id AND p.at_ms<?`, kind, ms).Scan(&n, &charge); err != nil {
			return err
		}
		if n == 0 {
			continue
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM v2_points WHERE series_id IN (SELECT id FROM v2_series WHERE kind=?) AND at_ms<?`, kind, ms); err != nil {
			return err
		}
		st.Points -= n
		st.Bytes -= charge
	}
	if st.Points != s.stats.Points {
		var n, charge int64
		const empty = " NOT EXISTS(SELECT 1 FROM v2_points WHERE series_id=v2_series.id)"
		if err = tx.QueryRowContext(ctx, "SELECT count(*),coalesce(sum(charge),0) FROM v2_series WHERE"+empty).Scan(&n, &charge); err != nil {
			return err
		}
		if n > 0 {
			if _, err = tx.ExecContext(ctx, "DELETE FROM v2_series WHERE"+empty); err != nil {
				return err
			}
		}
		st.Series -= n
		st.Bytes -= charge
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	st.Evicted += s.stats.Points - st.Points
	s.stats = st
	return nil
}

// Reserve half the quota for journal and temporary work. Reapply the connection
// limit before writes in case database/sql discarded a cancelled connection.
func (s *Store) diskRoom(ctx context.Context) error {
	quota := s.limit.MaxDiskBytes
	if quota == 0 {
		quota = 2 << 30
	}
	if quota < 16<<20 {
		return contract.ErrBudget
	}
	var pageSize, used int64
	if err := s.db.QueryRowContext(ctx, "PRAGMA page_size").Scan(&pageSize); err != nil {
		return err
	}
	ceiling := quota / 2 / pageSize
	if err := s.db.QueryRowContext(ctx, fmt.Sprintf("PRAGMA max_page_count=%d", ceiling)).Scan(&used); err != nil {
		return err
	}
	if used > ceiling {
		return contract.ErrBudget
	}
	remaining := quota
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		info, err := os.Stat(s.path + suffix)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		remaining -= info.Size()
	}
	if remaining < quota/4 {
		return contract.ErrBudget
	}
	return nil
}
