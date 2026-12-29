package state

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/JohnThuan/sampan/internal/raft"
)

// The store doubles as Raft's disk. SQLite syncs every commit by default,
// which is what Raft needs.

func (s *Store) LoadRaft() (raft.Saved, error) {
	var saved raft.Saved
	var members []byte
	err := s.db.QueryRow(`SELECT term, voted_for, applied, base, base_term, members FROM raft_state`).
		Scan(&saved.Term, &saved.VotedFor, &saved.Applied, &saved.Base, &saved.BaseTerm, &members)
	if err != nil {
		return saved, err
	}
	if err := json.Unmarshal(members, &saved.Members); err != nil {
		return saved, err
	}
	rows, err := s.db.Query(`SELECT term, data, members FROM raft_log ORDER BY idx`)
	if err != nil {
		return saved, err
	}
	defer rows.Close()
	for rows.Next() {
		var e raft.Entry
		if err := rows.Scan(&e.Term, &e.Data, &members); err != nil {
			return saved, err
		}
		if err := json.Unmarshal(members, &e.Members); err != nil {
			return saved, err
		}
		saved.Log = append(saved.Log, e)
	}
	return saved, rows.Err()
}

// SaveMembers records the group a brand new control plane starts out with.
func (s *Store) SaveMembers(members map[int]string) error {
	return s.Compact(0, 0, members)
}

func (s *Store) SaveVote(term, votedFor int) error {
	_, err := s.db.Exec(`UPDATE raft_state SET term = ?, voted_for = ?`, term, votedFor)
	return err
}

func (s *Store) SaveLog(index int, entries []raft.Entry) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`DELETE FROM raft_log WHERE idx >= ?`, index); err != nil {
		return err
	}
	for i, e := range entries {
		members, err := json.Marshal(e.Members)
		if err != nil {
			return err
		}
		_, err = tx.Exec(`INSERT INTO raft_log (idx, term, data, members) VALUES (?, ?, ?, ?)`,
			index+i, e.Term, e.Data, string(members))
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) Compact(index, term int, members map[int]string) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := compact(tx, index, term, members); err != nil {
		return err
	}
	return tx.Commit()
}

func compact(tx *sql.Tx, index, term int, members map[int]string) error {
	who, err := json.Marshal(members)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM raft_log WHERE idx <= ?`, index); err != nil {
		return err
	}
	_, err = tx.Exec(`UPDATE raft_state SET base = ?, base_term = ?, members = ?`, index, term, string(who))
	return err
}

// These tables are the cluster's state. sqlite_sequence is in there so that
// a restored copy hands out the same epochs as everyone else.
var snapshotTables = []string{"jobs", "nodes", "tasks", "secrets", "volumes", "addresses", "sqlite_sequence"}

type table struct {
	Columns []string `json:"columns"`
	Rows    [][]any  `json:"rows"`
}

func (s *Store) Snapshot() (int, []byte, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return 0, nil, err
	}
	defer tx.Rollback()

	var index int
	if err := tx.QueryRow(`SELECT applied FROM raft_state`).Scan(&index); err != nil {
		return 0, nil, err
	}
	dump := map[string]table{}
	for _, name := range snapshotTables {
		if dump[name], err = readTable(tx, name); err != nil {
			return 0, nil, err
		}
	}
	data, err := json.Marshal(dump)
	return index, data, err
}

func readTable(tx *sql.Tx, name string) (table, error) {
	var t table
	rows, err := tx.Query(`SELECT * FROM ` + name)
	if err != nil {
		return t, err
	}
	defer rows.Close()
	if t.Columns, err = rows.Columns(); err != nil {
		return t, err
	}
	for rows.Next() {
		row, ptrs := make([]any, len(t.Columns)), make([]any, len(t.Columns))
		for i := range row {
			ptrs[i] = &row[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return t, err
		}
		for i, v := range row {
			if b, ok := v.([]byte); ok {
				row[i] = string(b)
			}
		}
		t.Rows = append(t.Rows, row)
	}
	return t, rows.Err()
}

func (s *Store) Restore(m raft.Message, keepRest bool) error {
	index, term, members := m.Index, m.LogTerm, m.Members
	var dump map[string]table
	dec := json.NewDecoder(bytes.NewReader(m.State))
	dec.UseNumber() // a float can't hold every int64
	if err := dec.Decode(&dump); err != nil {
		return err
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	for _, name := range snapshotTables {
		t, ok := dump[name]
		if !ok {
			return fmt.Errorf("snapshot has no table %s", name)
		}
		if err := writeTable(tx, name, t); err != nil {
			return fmt.Errorf("table %s: %w", name, err)
		}
	}
	if !keepRest {
		if _, err := tx.Exec(`DELETE FROM raft_log`); err != nil {
			return err
		}
	}
	if err := compact(tx, index, term, members); err != nil {
		return err
	}
	if _, err := tx.Exec(`UPDATE raft_state SET applied = ?`, index); err != nil {
		return err
	}
	return tx.Commit()
}

func writeTable(tx *sql.Tx, name string, t table) error {
	if _, err := tx.Exec(`DELETE FROM ` + name); err != nil {
		return err
	}
	marks := strings.TrimSuffix(strings.Repeat("?,", len(t.Columns)), ",")
	insert := fmt.Sprintf(`INSERT INTO %s (%s) VALUES (%s)`, name, strings.Join(t.Columns, ", "), marks)
	for _, row := range t.Rows {
		for i, v := range row {
			if n, ok := v.(json.Number); ok {
				whole, err := n.Int64()
				if err != nil {
					return err
				}
				row[i] = whole
			}
		}
		if _, err := tx.Exec(insert, row...); err != nil {
			return err
		}
	}
	return nil
}
