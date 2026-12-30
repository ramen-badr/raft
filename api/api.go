package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"time"

	"raft/kv"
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

// WriteResult — ответ 200 на запись: индекс примененной записи журнала.
type WriteResult struct {
	LeaderLogIndex int `json:"leader_log_index"`
}

// ReadResult — ответ 200 на чтение. Value — JSON null, если было записано null.
type ReadResult struct {
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

// ValidationError — элемент списка detail ответа 422.
type ValidationError struct {
	Loc  []string `json:"loc"`
	Msg  string   `json:"msg"`
	Type string   `json:"type"`
}

const (
	proposeTimeout = 3 * time.Second
	leaderWait     = 2 * time.Second
	leaderPoll     = 50 * time.Millisecond
)

// API — клиентские маршруты узла.
type API struct {
	n     *raft.Node
	addrs map[int]string
}

// Mount монтирует клиентские маршруты на mux.
func Mount(mux *http.ServeMux, n *raft.Node, addrs map[int]string) {
	a := API{n: n, addrs: addrs}

	mux.HandleFunc("GET /status", a.status)
	mux.HandleFunc("GET /log", a.log)
	mux.HandleFunc("POST /query", a.queryPost)
	mux.HandleFunc("GET /query", a.queryGet)
}

func (a API) status(w http.ResponseWriter, _ *http.Request) {
	rep := a.n.Report()

	raft.WriteJSON(w, Status{
		ID:       rep.ID,
		State:    rep.State,
		Term:     rep.Term,
		LeaderID: rep.LeaderID,
		Peers:    rep.Peers,
		Alive:    rep.AlivePeers,
	})
}

// log отдает команды set из локального журнала: GET /log. Узел отвечает своим журналом без обращения к лидеру.
func (a API) log(w http.ResponseWriter, _ *http.Request) {
	entries := a.n.Log().Entries
	out := make([]ReadResult, 0, len(entries))

	for _, e := range entries {
		var cmd kv.Command

		if err := json.Unmarshal(e.Command, &cmd); err != nil || cmd.Op != kv.OpSet {
			continue
		}

		out = append(out, ReadResult{Key: cmd.Key, Value: cmd.Value})
	}

	raft.WriteJSON(w, out)
}

// queryPost записывает значение: {"key": "...", "value": <любой JSON>}.
func (a API) queryPost(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Key   json.RawMessage `json:"key"`
		Value json.RawMessage `json:"value"`
	}

	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(&req); err != nil || dec.Decode(new(json.RawMessage)) != io.EOF {
		invalid(w, "json_invalid", "JSON decode error", "body")

		return
	}

	var key string

	switch {
	case len(req.Key) == 0:
		invalid(w, "missing", "Field required", "body", "key")

		return
	case json.Unmarshal(req.Key, &key) != nil || string(req.Key) == "null":
		invalid(w, "string_type", "Input should be a valid string", "body", "key")

		return
	case len(req.Value) == 0:
		invalid(w, "missing", "Field required", "body", "value")

		return
	}

	if index, _, ok := a.propose(w, r, kv.Command{Op: kv.OpSet, Key: key, Value: req.Value}); ok {
		raft.WriteJSON(w, WriteResult{LeaderLogIndex: index})
	}
}

// queryGet читает значение: GET /query?key=...
func (a API) queryGet(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")

	keys, present := r.URL.Query()["key"]

	switch {
	case !present:
		invalid(w, "missing", "Field required", "query", "key")

		return
	case keys[0] == "":
		invalid(w, "string_too_short", "String should have at least 1 character", "query", "key")

		return
	}

	_, result, ok := a.propose(w, r, kv.Command{Op: kv.OpGet, Key: keys[0]})
	if !ok {
		return
	}

	read, isRead := result.(kv.Read)
	if !isRead {
		writeError(w, http.StatusInternalServerError, "internal")

		return
	}

	if !read.Found {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	raft.WriteJSON(w, ReadResult{Key: keys[0], Value: read.Value})
}

// propose передает команду через журнал Raft и ждет ее применения.
func (a API) propose(w http.ResponseWriter, r *http.Request, cmd kv.Command) (int, any, bool) {
	if !a.toLeader(w, r) {
		return 0, nil, false
	}

	command, err := json.Marshal(cmd)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal")

		return 0, nil, false
	}

	ctx, cancel := context.WithTimeout(r.Context(), proposeTimeout)
	defer cancel()

	index, result, err := a.n.Propose(ctx, command)
	if err != nil {
		switch {
		case errors.Is(err, raft.ErrLeadershipLost):
			writeError(w, http.StatusConflict, "entry_lost")
		case errors.Is(err, raft.ErrNotLeader):
			if a.toLeader(w, r) {
				writeError(w, http.StatusServiceUnavailable, "leader_unknown")
			}
		default:
			writeError(w, http.StatusServiceUnavailable, "apply_timeout")
		}

		return 0, nil, false
	}

	return index, result, true
}

// toLeader проверяет, что запрос пришел лидеру. Пока идут выборы, ждет появления лидера.
func (a API) toLeader(w http.ResponseWriter, r *http.Request) bool {
	rep := a.n.Report()

	for started := time.Now(); rep.LeaderID == -1 && time.Since(started) < leaderWait; {
		time.Sleep(leaderPoll)

		rep = a.n.Report()
	}

	if rep.State == "Leader" {
		return true
	}

	if leader, ok := a.addrs[rep.LeaderID]; ok {
		w.Header().Set("Location", "http://"+leader+r.URL.RequestURI())
		w.WriteHeader(http.StatusTemporaryRedirect)

		return false
	}

	writeError(w, http.StatusServiceUnavailable, "leader_unknown")

	return false
}

func invalid(w http.ResponseWriter, typ, msg string, loc ...string) {
	writeJSON(w, http.StatusUnprocessableEntity, map[string][]ValidationError{
		"detail": {{Loc: loc, Msg: msg, Type: typ}},
	})
}

func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, map[string]string{"error": code})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("запись ответа: %v", err)
	}
}
