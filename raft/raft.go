package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

const (
	heartbeatInterval  = 100 * time.Millisecond
	minElectionTimeout = 500 * time.Millisecond
	maxElectionTimeout = 1 * time.Second
	tickInterval       = 10 * time.Millisecond
	MaxBatch           = 64
	maxBatchBytes      = 4 << 20
)

// Ошибки Propose.
var (
	ErrNotLeader      = errors.New("узел не лидер")
	ErrLeadershipLost = errors.New("лидерство потеряно до коммита команды")
)

// State — роль узла в кластере.
type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	return [...]string{"Follower", "Candidate", "Leader"}[s]
}

// Entry — запись журнала.
type Entry struct {
	Term    int             `json:"term"`
	Command json.RawMessage `json:"command"`
}

// StateMachine — автомат состояний поверх журнала.
type StateMachine interface {
	Apply(entry Entry) any
}

// RequestVoteArgs — аргументы RPC RequestVote.
type RequestVoteArgs struct {
	Term         int `json:"term"`
	CandidateID  int `json:"candidateId"`
	LastLogIndex int `json:"lastLogIndex"`
	LastLogTerm  int `json:"lastLogTerm"`
}

// RequestVoteReply — ответ RPC RequestVote.
type RequestVoteReply struct {
	Term        int  `json:"term"`
	VoteGranted bool `json:"voteGranted"`
}

// AppendEntriesArgs — аргументы RPC AppendEntries. Без записей журнала это heartbeat.
type AppendEntriesArgs struct {
	Term         int     `json:"term"`
	LeaderID     int     `json:"leaderId"`
	PrevLogIndex int     `json:"prevLogIndex"`
	PrevLogTerm  int     `json:"prevLogTerm"`
	Entries      []Entry `json:"entries"`
	LeaderCommit int     `json:"leaderCommit"`
}

// AppendEntriesReply — ответ RPC AppendEntries.
type AppendEntriesReply struct {
	Term          int  `json:"term"`
	Success       bool `json:"success"`
	ConflictIndex int  `json:"conflictIndex"`
	ConflictTerm  int  `json:"conflictTerm"`
}

// Transport — P2P-связь с другими узлами.
type Transport interface {
	RequestVote(peer int, args RequestVoteArgs) (RequestVoteReply, error)
	AppendEntries(peer int, args AppendEntriesArgs) (AppendEntriesReply, error)
}

// Node — один узел кластера Raft.
type Node struct {
	mu       sync.Mutex
	id       int
	peers    []int
	tr       Transport
	sm       StateMachine
	maxBatch int

	// Persistent state.
	currentTerm int
	votedFor    int
	log         []Entry

	// Volatile state.
	state            State
	leaderID         int
	electionDeadline time.Time
	nextHeartbeat    time.Time
	peerSeen         map[int]time.Time
	commitIndex      int
	lastApplied      int
	pending          map[int]chan any
	applyCh          chan struct{}

	// Volatile state лидера.
	nextIndex  map[int]int
	matchIndex map[int]int
	inflight   map[int]chan struct{}
}

// NewNode создает узел в роли follower.
func NewNode(id int, peers []int, tr Transport, sm StateMachine, batch int) *Node {
	n := &Node{
		id:         id,
		peers:      peers,
		tr:         tr,
		sm:         sm,
		maxBatch:   batch,
		votedFor:   -1,
		leaderID:   -1,
		peerSeen:   map[int]time.Time{},
		pending:    map[int]chan any{},
		applyCh:    make(chan struct{}, 1),
		nextIndex:  map[int]int{},
		matchIndex: map[int]int{},
		inflight:   map[int]chan struct{}{},
	}
	n.resetElectionTimer()

	for _, peer := range peers {
		n.inflight[peer] = make(chan struct{}, 1)
	}

	return n
}

// Run запускает цикл таймеров: выборы для follower/candidate, heartbeat для лидера.
func (n *Node) Run() {
	go n.applyLoop()

	for range time.Tick(tickInterval) {
		n.mu.Lock()

		now := time.Now()
		if n.state == Leader && now.After(n.nextHeartbeat) {
			n.nextHeartbeat = now.Add(heartbeatInterval)
			n.broadcastAppendEntries()
		} else if n.state != Leader && now.After(n.electionDeadline) {
			n.startElection()
		}

		n.mu.Unlock()
	}
}

// Propose добавляет команду в журнал лидера и ждет, пока она закоммитится и применится к машине состояний.
func (n *Node) Propose(ctx context.Context, command json.RawMessage) (int, any, error) {
	n.mu.Lock()

	if n.state != Leader {
		n.mu.Unlock()

		return 0, nil, ErrNotLeader
	}

	index := len(n.log) + 1
	n.log = append(n.log, Entry{Term: n.currentTerm, Command: command})
	ch := make(chan any, 1)
	n.pending[index] = ch

	if n.isMajority(1) {
		n.advanceCommitIndex()
	}

	n.mu.Unlock()

	select {
	case result, ok := <-ch:
		if !ok {
			return 0, nil, ErrLeadershipLost
		}

		return index, result, nil
	case <-ctx.Done():
		n.mu.Lock()
		delete(n.pending, index)
		n.mu.Unlock()

		return 0, nil, fmt.Errorf("не дождались коммита: %w", ctx.Err())
	}
}

// RequestVote — обработчик RPC.
func (n *Node) RequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term, -1)
	}

	n.markPeer(args.CandidateID, nil)

	upToDate := args.LastLogTerm > n.lastLogTerm() ||
		(args.LastLogTerm == n.lastLogTerm() && args.LastLogIndex >= len(n.log))

	granted := args.Term == n.currentTerm &&
		(n.votedFor == -1 || n.votedFor == args.CandidateID) && upToDate

	if granted {
		n.votedFor = args.CandidateID
		n.resetElectionTimer()
		n.logf("голосую за узел %d", args.CandidateID)
	}

	return RequestVoteReply{Term: n.currentTerm, VoteGranted: granted}
}

// AppendEntries — обработчик heartbeat от лидера.
func (n *Node) AppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return AppendEntriesReply{Term: n.currentTerm, Success: false}
	}

	n.markPeer(args.LeaderID, nil)
	n.becomeFollower(args.Term, args.LeaderID)
	n.resetElectionTimer()

	if !n.hasEntry(args.PrevLogIndex, args.PrevLogTerm) {
		return n.conflictReply(args)
	}

	cut := 0
	for cut < len(args.Entries) && n.hasEntry(args.PrevLogIndex+cut+1, args.Entries[cut].Term) {
		cut++
	}

	if cut < len(args.Entries) {
		if args.PrevLogIndex+cut+1 <= n.commitIndex {
			return n.conflictReply(args)
		}

		n.log = append(n.log[:args.PrevLogIndex+cut], args.Entries[cut:]...)
	}

	if len(args.Entries) > 0 {
		n.logf("от узла %d: prev=%d/%d записей=%d commit=%d → принял, журнал 1..%d",
			args.LeaderID, args.PrevLogIndex, args.PrevLogTerm, len(args.Entries), args.LeaderCommit, len(n.log))
	}

	if next := min(args.LeaderCommit, args.PrevLogIndex+len(args.Entries)); next > n.commitIndex {
		n.commit(next)
	}

	return AppendEntriesReply{Term: n.currentTerm, Success: true}
}

// Report — снимок состояния узла для клиентского контроллера.
type Report struct {
	ID         int
	State      string
	Term       int
	LeaderID   int
	Peers      []int
	AlivePeers []int
}

// Report возвращает снимок текущего состояния узла.
func (n *Node) Report() Report {
	n.mu.Lock()
	defer n.mu.Unlock()

	var alive []int

	for _, p := range n.peers {
		if n.alive(p) {
			alive = append(alive, p)
		}
	}

	return Report{
		ID:         n.id,
		State:      n.state.String(),
		Term:       n.currentTerm,
		LeaderID:   n.leaderID,
		Peers:      n.peers,
		AlivePeers: alive,
	}
}

// LogReport — снимок журнала узла для клиентского контроллера.
type LogReport struct {
	Entries     []Entry     `json:"entries"`
	CommitIndex int         `json:"commitIndex"`
	LastApplied int         `json:"lastApplied"`
	NextIndex   map[int]int `json:"nextIndex,omitempty"`
	MatchIndex  map[int]int `json:"matchIndex,omitempty"`
}

// Log возвращает журнал узла.
func (n *Node) Log() LogReport {
	n.mu.Lock()
	defer n.mu.Unlock()

	rep := LogReport{
		Entries:     slices.Clone(n.log),
		CommitIndex: n.commitIndex,
		LastApplied: n.lastApplied,
	}
	if n.state == Leader {
		rep.NextIndex, rep.MatchIndex = maps.Clone(n.nextIndex), maps.Clone(n.matchIndex)
	}

	return rep
}

func (n *Node) startElection() {
	n.state = Candidate
	n.currentTerm++
	n.votedFor = n.id
	n.leaderID = -1
	n.resetElectionTimer()
	n.logf("таймаут выборов → Candidate")

	votes := 1
	if n.isMajority(votes) {
		n.becomeLeader()

		return
	}

	args := RequestVoteArgs{
		Term:         n.currentTerm,
		CandidateID:  n.id,
		LastLogIndex: len(n.log),
		LastLogTerm:  n.lastLogTerm(),
	}

	for _, peer := range n.peers {
		go func() {
			reply, err := n.tr.RequestVote(peer, args)

			n.mu.Lock()
			defer n.mu.Unlock()

			if !n.markPeer(peer, err) {
				return
			}

			if reply.Term > n.currentTerm {
				n.becomeFollower(reply.Term, -1)

				return
			}

			if n.state != Candidate || n.currentTerm != args.Term || !reply.VoteGranted {
				return
			}

			votes++
			if n.isMajority(votes) {
				n.becomeLeader()
			}
		}()
	}
}

func (n *Node) becomeLeader() {
	n.state = Leader
	n.leaderID = n.id

	for _, peer := range n.peers {
		n.nextIndex[peer] = len(n.log) + 1
		n.matchIndex[peer] = 0
	}

	n.nextHeartbeat = time.Now()
	n.logf("стал ЛИДЕРОМ")
}

// becomeFollower не сбрасывает таймер выборов.
func (n *Node) becomeFollower(term, leader int) {
	if n.state == Leader {
		n.resetElectionTimer()

		for index, ch := range n.pending {
			if index <= n.commitIndex {
				continue
			}

			delete(n.pending, index)
			close(ch)
		}
	}

	if term > n.currentTerm {
		n.currentTerm, n.votedFor = term, -1
	}

	if n.state != Follower || n.leaderID != leader {
		n.state, n.leaderID = Follower, leader
		n.logf("→ Follower, лидер=%d", leader)
	}
}

// broadcastAppendEntries рассылает heartbeat (пустой AppendEntries) всем пирам.
func (n *Node) broadcastAppendEntries() {
	for _, peer := range n.peers {
		select {
		case n.inflight[peer] <- struct{}{}:
			go n.replicate(peer, n.appendEntriesArgs(peer))
		default:
			go n.heartbeat(peer)
		}
	}
}

// heartbeat шлет пустой AppendEntries узлу, занятому большой пачкой, чтобы
// сбросить его таймер выборов. nextIndex не трогает, поэтому безопасен при любом
// порядке доставки на фоне параллельной пачки.
func (n *Node) heartbeat(peer int) {
	n.mu.Lock()
	args := AppendEntriesArgs{
		Term:         n.currentTerm,
		LeaderID:     n.id,
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	reply, err := n.tr.AppendEntries(peer, args)

	n.mu.Lock()
	defer n.mu.Unlock()

	if !n.markPeer(peer, err) {
		return
	}

	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term, -1)
	}
}

// replicate отправляет узлу peer запрос args и обрабатывает ответ.
func (n *Node) replicate(peer int, args AppendEntriesArgs) {
	defer func() { <-n.inflight[peer] }()

	reply, err := n.tr.AppendEntries(peer, args)

	if err != nil {
		time.Sleep(rpcTimeout)

		n.mu.Lock()
		n.markPeer(peer, err)
		n.mu.Unlock()

		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if !n.markPeer(peer, err) {
		return
	}

	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term, -1)

		return
	}

	if n.state != Leader || n.currentTerm != args.Term {
		return
	}

	if reply.Success {
		n.nextIndex[peer] = args.PrevLogIndex + len(args.Entries) + 1
		n.matchIndex[peer] = n.nextIndex[peer] - 1

		if len(args.Entries) > 0 {
			n.logf("→ узел %d: prev=%d/%d записей=%d commit=%d ← успех, matchIndex=%d",
				peer, args.PrevLogIndex, args.PrevLogTerm, len(args.Entries), args.LeaderCommit, n.matchIndex[peer])
		}

		n.advanceCommitIndex()

		return
	}

	n.nextIndex[peer] = n.conflictNextIndex(reply)
	n.logf("→ узел %d: prev=%d/%d записей=%d commit=%d ← отказ, подсказка %d/%d, nextIndex=%d",
		peer, args.PrevLogIndex, args.PrevLogTerm, len(args.Entries), args.LeaderCommit,
		reply.ConflictIndex, reply.ConflictTerm, n.nextIndex[peer])
}

// appendEntriesArgs готовит пачку записей начиная с nextIndex: не длиннее maxBatch и не больше maxBatchBytes суммарно.
func (n *Node) appendEntriesArgs(peer int) AppendEntriesArgs {
	next := n.nextIndex[peer]
	end := next - 1

	for size := 0; end < len(n.log) && end < next-1+n.maxBatch; end++ {
		if end > next-1 && size+len(n.log[end].Command) > maxBatchBytes {
			break
		}

		size += len(n.log[end].Command)
	}

	args := AppendEntriesArgs{
		Term:         n.currentTerm,
		LeaderID:     n.id,
		PrevLogIndex: next - 1,
		Entries:      slices.Clone(n.log[next-1 : end]),
		LeaderCommit: n.commitIndex,
	}
	if args.PrevLogIndex > 0 {
		args.PrevLogTerm = n.log[args.PrevLogIndex-1].Term
	}

	return args
}

// conflictNextIndex вычисляет новый nextIndex по подсказке фолловера.
func (n *Node) conflictNextIndex(reply AppendEntriesReply) int {
	if reply.ConflictTerm == 0 {
		return reply.ConflictIndex
	}

	for i := len(n.log); i > 0; i-- {
		if n.log[i-1].Term == reply.ConflictTerm {
			return i + 1
		}
	}

	return reply.ConflictIndex
}

// conflictReply отвечает отказом с подсказкой.
func (n *Node) conflictReply(args AppendEntriesArgs) AppendEntriesReply {
	reply := AppendEntriesReply{Term: n.currentTerm, ConflictIndex: len(n.log) + 1}

	if args.PrevLogIndex > 0 && args.PrevLogIndex <= len(n.log) {
		reply.ConflictTerm = n.log[args.PrevLogIndex-1].Term
		reply.ConflictIndex = args.PrevLogIndex

		for reply.ConflictIndex > 1 && n.log[reply.ConflictIndex-2].Term == reply.ConflictTerm {
			reply.ConflictIndex--
		}
	}

	n.logf("от узла %d: prev=%d/%d записей=%d commit=%d → отказ, нужен с индекса %d (терм %d)",
		args.LeaderID, args.PrevLogIndex, args.PrevLogTerm, len(args.Entries), args.LeaderCommit,
		reply.ConflictIndex, reply.ConflictTerm)

	return reply
}

// advanceCommitIndex коммитирует самую позднюю запись текущего терма, скопированную на кворум.
func (n *Node) advanceCommitIndex() {
	for i := n.commitIndex + 1; i <= len(n.log); i++ {
		copies := 1

		for _, peer := range n.peers {
			if n.matchIndex[peer] >= i {
				copies++
			}
		}

		if n.log[i-1].Term == n.currentTerm && n.isMajority(copies) {
			n.commit(i)
		}
	}
}

// commit устанавливает commitIndex и будит цикл применения.
func (n *Node) commit(index int) {
	n.logf("commitIndex %d → %d", n.commitIndex, index)
	n.commitIndex = index

	select {
	case n.applyCh <- struct{}{}:
	default:
	}
}

func (n *Node) applyLoop() {
	for range n.applyCh {
		n.applyCommitted()
	}
}

func (n *Node) applyCommitted() {
	for {
		n.mu.Lock()

		if n.lastApplied >= n.commitIndex {
			n.mu.Unlock()

			return
		}

		n.lastApplied++
		index := n.lastApplied
		entry := n.log[index-1]
		ch := n.pending[index]
		delete(n.pending, index)

		n.mu.Unlock()

		result := n.sm.Apply(entry)

		if ch != nil {
			ch <- result
		}
	}
}

// hasEntry сообщает, есть ли в журнале запись index с термом term.
func (n *Node) hasEntry(index, term int) bool {
	return index >= 0 && index <= len(n.log) && (index == 0 || n.log[index-1].Term == term)
}

func (n *Node) lastLogTerm() int {
	if len(n.log) == 0 {
		return 0
	}

	return n.log[len(n.log)-1].Term
}

func (n *Node) isMajority(votes int) bool {
	return votes*2 > len(n.peers)+1
}

// resetElectionTimer перевыбирает случайный таймаут заново на каждый цикл ожидания.
func (n *Node) resetElectionTimer() {
	n.electionDeadline = time.Now().Add(minElectionTimeout + rand.N(maxElectionTimeout-minElectionTimeout))
}

// alive сообщает, был ли контакт с пиром за последний maxElectionTimeout.
func (n *Node) alive(peer int) bool {
	seen, ok := n.peerSeen[peer]

	return ok && time.Since(seen) < maxElectionTimeout
}

// markPeer запоминает время контакта с пиром, логирует подключение/отключение, возвращает true при успехе RPC.
func (n *Node) markPeer(peer int, err error) bool {
	if err != nil {
		delete(n.peerSeen, peer)

		return false
	}

	n.peerSeen[peer] = time.Now()

	return true
}

func (n *Node) logf(format string, args ...any) {
	log.Printf("[узел %d][term %d] %s: %s", n.id, n.currentTerm, n.state, fmt.Sprintf(format, args...))
}
