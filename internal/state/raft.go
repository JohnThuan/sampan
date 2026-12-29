package state

import "github.com/JohnThuan/sampan/internal/raft"

// The store doubles as Raft's disk. SQLite syncs every commit by default,
// which is what Raft needs.

func (s *Store) LoadRaft() (raft.Saved, error) {
	var saved raft.Saved
	err := s.db.QueryRow(`SELECT term, voted_for, applied FROM raft_state`).
		Scan(&saved.Term, &saved.VotedFor, &saved.Applied)
	if err != nil {
		return saved, err
	}
	rows, err := s.db.Query(`SELECT term, data FROM raft_log ORDER BY idx`)
	if err != nil {
		return saved, err
	}
	defer rows.Close()
	for rows.Next() {
		var e raft.Entry
		if err := rows.Scan(&e.Term, &e.Data); err != nil {
			return saved, err
		}
		saved.Log = append(saved.Log, e)
	}
	return saved, rows.Err()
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
		if _, err := tx.Exec(`INSERT INTO raft_log (idx, term, data) VALUES (?, ?, ?)`, index+i, e.Term, e.Data); err != nil {
			return err
		}
	}
	return tx.Commit()
}
