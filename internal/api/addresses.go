package api

import (
	"net/http"
	"time"

	"github.com/JohnThuan/sampan/internal/cluster"
	"github.com/JohnThuan/sampan/internal/state"
)

type holdRequest struct {
	Holder  string `json:"holder"`
	Release bool   `json:"release"`
}

// holdAddress gives a load balancer the lease on a shared address, or renews
// it. The reply says whether it has it. Only a new holder goes through Raft.
// Like heartbeats, renewals stay in the leader's memory.
func (s *Server) holdAddress(w http.ResponseWriter, r *http.Request) {
	var req holdRequest
	if !readJSON(w, r, &req) {
		return
	}
	if req.Holder == "" {
		http.Error(w, "need a holder", http.StatusBadRequest)
		return
	}
	name, now := r.PathValue("name"), time.Now()
	key := "address/" + name

	mine := false
	err := s.Cluster.Update(func() ([]state.Cmd, error) {
		held, err := s.Cluster.Store.Addresses()
		if err != nil {
			return nil, err
		}
		holder := held[name]
		if req.Release {
			if holder == req.Holder {
				return []state.Cmd{{Op: state.DropAddress, ID: name, At: now}}, nil
			}
			return nil, nil
		}
		at, _ := s.Cluster.LastSeen(key)
		if holder != "" && holder != req.Holder && now.Sub(at) <= state.AddressTTL+state.AddressMargin {
			return nil, nil
		}
		mine = true
		if holder == req.Holder {
			return nil, nil
		}
		return []state.Cmd{{Op: state.HoldAddress, ID: name, Addr: req.Holder, At: now}}, nil
	})
	if err == nil && !s.Cluster.Leading() {
		err = cluster.ErrNotLeader
	}
	if err != nil {
		fail(w, err)
		return
	}
	if mine {
		s.Cluster.Saw(key, now)
	}
	writeJSON(w, mine)
}
