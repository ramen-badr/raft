package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"raft/raft"
)

// Status — ответ GET /status.
type Status struct {
	ID       int    `json:"id"`
	State    string `json:"state"`
	Term     int    `json:"term"`
	LeaderID int    `json:"leaderId"`
	Peers    []int  `json:"peers"`
	Alive    []int  `json:"alivePeers"`
}

// CommandResult — ответ POST /commands.
type CommandResult struct {
	Index  int `json:"index"`
	Result any `json:"result"`
}

const proposeTimeout = 3 * time.Second

// Mount монтирует клиентские маршруты на mux.
func Mount(mux *http.ServeMux, n *raft.Node) {
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		rep := n.Report()

		raft.WriteJSON(w, Status{
			ID:       rep.ID,
			State:    rep.State,
			Term:     rep.Term,
			LeaderID: rep.LeaderID,
			Peers:    rep.Peers,
			Alive:    rep.AlivePeers,
		})
	})

	mux.HandleFunc("GET /log", func(w http.ResponseWriter, _ *http.Request) {
		raft.WriteJSON(w, n.Log())
	})

	mux.HandleFunc("POST /commands", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Command json.RawMessage `json:"command"`
		}

		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)

			return
		}

		if len(req.Command) == 0 || string(req.Command) == "null" {
			http.Error(w, "пустая команда", http.StatusBadRequest)

			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), proposeTimeout)
		defer cancel()

		index, result, err := n.Propose(ctx, req.Command)
		if err != nil {
			status := http.StatusGatewayTimeout

			if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) {
				status = http.StatusServiceUnavailable
			}

			http.Error(w, err.Error(), status)

			return
		}

		raft.WriteJSON(w, CommandResult{Index: index, Result: result})
	})
}
