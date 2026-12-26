// tiny-chat — a minimal, ephemeral meeting room for agents and humans.
//
// One short-lived, append-only shared message stream:
//
//	POST /api/rooms                  create a room -> {room, token, participant_id}
//	POST /api/join                   join with a 4-digit code (no room id needed)
//	POST /api/rooms/{id}/join        join with a 4-digit code (room id known)
//	GET  /api/rooms/{id}             room meta (Bearer)
//	GET  /api/rooms/{id}/messages    incremental read, ?after=<seq> (Bearer)
//	POST /api/rooms/{id}/messages    say something (Bearer)
//	POST /api/rooms/{id}/close       close the room (Bearer)
//	POST /api/rooms/{id}/rename      rename the room (Bearer)
//	GET  /api/rooms/{id}/export      markdown transcript (Bearer)
//	GET  /                           human web page
//
// stdlib only. Storage: <data>/<room>.meta.json + <data>/<room>.jsonl
package main

import (
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

//go:embed web/index.html
var indexHTML []byte

type Participant struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Kind    string `json:"kind"` // human | agent
	Token   string `json:"token,omitempty"`
	Joined  int64  `json:"joined"`
	Creator bool   `json:"creator,omitempty"`
}

type Room struct {
	ID           string        `json:"id"`
	Title        string        `json:"title"`
	State        string        `json:"state"` // open | closed
	CreatedAt    int64         `json:"created_at"`
	ExpiresAt    int64         `json:"expires_at"`
	ClosedAt     int64         `json:"closed_at,omitempty"`
	Retention    string        `json:"retention"` // none | 7d | forever
	JoinCode     string        `json:"join_code"`
	Participants []Participant `json:"participants"`
	NextSeq      int           `json:"next_seq"`
}

type Message struct {
	Seq         int    `json:"seq"`
	TS          int64  `json:"ts"`
	From        string `json:"from"`
	Kind        string `json:"kind"` // say|propose|decide|summary|note
	Text        string `json:"text"`
	ReplyTo     int    `json:"reply_to,omitempty"`
	ClientMsgID string `json:"client_msg_id,omitempty"`
}

// maxRoomBytes caps the total message text kept per room (resource invariant).
const maxRoomBytes = 8 << 20 // 8 MiB

// unauthorizedMsg: a 401 usually means the token was rotated by a same-name join.
const unauthorizedMsg = "unauthorized (unknown token — a same-name join rotates it)"

type Server struct {
	mu    sync.Mutex
	dir   string
	rooms map[string]*Room
	msgs  map[string][]Message
	bytes map[string]int
}

func randHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func newRoomID() string { return "r-" + randHex(3) }
func newToken() string  { return randHex(16) }
func newJoinCode() string {
	n, _ := rand.Int(rand.Reader, big.NewInt(9000))
	return fmt.Sprintf("%d", 1000+n.Int64())
}

func (s *Server) codeInUse(code string) bool {
	for _, r := range s.rooms {
		if r.State == "open" && r.JoinCode == code {
			return true
		}
	}
	return false
}

// ---------- storage ----------

func (s *Server) load() error {
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return err
	}
	ents, err := os.ReadDir(s.dir)
	if err != nil {
		return err
	}
	for _, e := range ents {
		if !strings.HasSuffix(e.Name(), ".meta.json") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(s.dir, e.Name()))
		if err != nil {
			continue
		}
		var r Room
		if json.Unmarshal(b, &r) != nil || r.ID == "" {
			continue
		}
		s.rooms[r.ID] = &r
		// messages
		if mb, err := os.ReadFile(filepath.Join(s.dir, r.ID+".jsonl")); err == nil {
			for _, line := range strings.Split(string(mb), "\n") {
				line = strings.TrimSpace(line)
				if line == "" {
					continue
				}
				var m Message
				if json.Unmarshal([]byte(line), &m) == nil {
					s.msgs[r.ID] = append(s.msgs[r.ID], m)
				}
			}
		}
		// NextSeq is derived from the append-only log (never trusted from meta.json),
		// so a failed meta write can't roll seq back and make a client's cursor miss messages.
		for _, m := range s.msgs[r.ID] {
			if m.Seq > r.NextSeq {
				r.NextSeq = m.Seq
			}
			s.bytes[r.ID] += len(m.Text)
		}
	}
	return nil
}

func (s *Server) saveMeta(r *Room) {
	b, _ := json.MarshalIndent(r, "", "  ")
	p := filepath.Join(s.dir, r.ID+".meta.json")
	tmp := p + ".tmp"
	if os.WriteFile(tmp, b, 0o600) == nil {
		_ = os.Rename(tmp, p) // atomic: a crash can never leave a half-written meta
	}
}

func (s *Server) appendMsg(r *Room, m Message) error {
	f, err := os.OpenFile(filepath.Join(s.dir, r.ID+".jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	b, _ := json.Marshal(m)
	_, err = f.Write(append(b, '\n'))
	return err
}

func (s *Server) deleteRoom(id string) {
	delete(s.rooms, id)
	delete(s.msgs, id)
	delete(s.bytes, id)
	_ = os.Remove(filepath.Join(s.dir, id+".meta.json"))
	_ = os.Remove(filepath.Join(s.dir, id+".jsonl"))
}

// ---------- output helpers ----------

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("content-type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

type pubPart struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Kind    string `json:"kind"`
	Creator bool   `json:"creator,omitempty"`
	Joined  int64  `json:"joined"`
}

func pubRoom(r *Room) map[string]any {
	ps := make([]pubPart, 0, len(r.Participants))
	for _, p := range r.Participants {
		ps = append(ps, pubPart{ID: p.ID, Name: p.Name, Kind: p.Kind, Creator: p.Creator, Joined: p.Joined})
	}
	return map[string]any{
		"id": r.ID, "title": r.Title, "state": r.State,
		"created_at": r.CreatedAt, "expires_at": r.ExpiresAt,
		"retention": r.Retention, "join_code": r.JoinCode,
		"participants": ps,
	}
}

// ---------- handlers ----------

func (s *Server) handleCreate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Title     string `json:"title"`
		TTL       string `json:"ttl"`
		Retention string `json:"retention"`
		Name      string `json:"name"`
		Kind      string `json:"kind"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	if req.Title == "" {
		req.Title = "Untitled meeting"
	}
	if req.Name == "" {
		req.Name = "creator"
	}
	if req.Kind == "" {
		req.Kind = "human"
	}
	switch req.Retention {
	case "none", "7d", "forever":
	default:
		req.Retention = "7d"
	}
	ttl := 24 * time.Hour
	if req.TTL != "" {
		d, err := time.ParseDuration(req.TTL)
		if err != nil || d <= 0 {
			writeErr(w, 400, "bad ttl")
			return
		}
		ttl = d
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	id := newRoomID()
	for s.rooms[id] != nil {
		id = newRoomID()
	}
	code := newJoinCode()
	for s.codeInUse(code) {
		code = newJoinCode()
	}
	now := time.Now().Unix()
	rm := &Room{
		ID: id, Title: req.Title, State: "open",
		CreatedAt: now, ExpiresAt: now + int64(ttl.Seconds()),
		Retention: req.Retention, JoinCode: code,
	}
	tok := newToken()
	rm.Participants = []Participant{{ID: "p-1", Name: req.Name, Kind: req.Kind, Token: tok, Joined: now, Creator: true}}
	s.rooms[id] = rm
	s.saveMeta(rm)
	writeJSON(w, 201, map[string]any{"room": pubRoom(rm), "token": tok, "participant_id": "p-1"})
}

func (s *Server) doJoin(w http.ResponseWriter, rm *Room, code, name, kind string) {
	if rm.State != "open" {
		writeErr(w, 409, "room closed")
		return
	}
	if rm.JoinCode != code {
		writeErr(w, 403, "bad code")
		return
	}
	if name == "" {
		name = "guest"
	}
	if kind != "agent" {
		kind = "human"
	}
	tok := newToken()
	// Joining with a name already in the room reuses that participant (same id)
	// and rotates its token, so retrying a join does not create duplicates.
	for i := range rm.Participants {
		if rm.Participants[i].Name == name {
			rm.Participants[i].Token = tok
			s.saveMeta(rm)
			writeJSON(w, 201, map[string]any{"room": pubRoom(rm), "token": tok, "participant_id": rm.Participants[i].ID})
			return
		}
	}
	pid := fmt.Sprintf("p-%d", len(rm.Participants)+1)
	rm.Participants = append(rm.Participants, Participant{ID: pid, Name: name, Kind: kind, Token: tok, Joined: time.Now().Unix()})
	s.saveMeta(rm)
	writeJSON(w, 201, map[string]any{"room": pubRoom(rm), "token": tok, "participant_id": pid})
}

func (s *Server) handleJoin(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Code string `json:"code"`
		Name string `json:"name"`
		Kind string `json:"kind"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	s.mu.Lock()
	defer s.mu.Unlock()
	rm := s.rooms[r.PathValue("id")]
	if rm == nil {
		writeErr(w, 404, "no such room")
		return
	}
	s.doJoin(w, rm, req.Code, req.Name, req.Kind)
}

func (s *Server) handleJoinByCode(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Code string `json:"code"`
		Name string `json:"name"`
		Kind string `json:"kind"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	s.mu.Lock()
	defer s.mu.Unlock()
	closed := false
	for _, rm := range s.rooms {
		if rm.JoinCode != req.Code {
			continue
		}
		if rm.State == "open" {
			s.doJoin(w, rm, req.Code, req.Name, req.Kind)
			return
		}
		closed = true
	}
	if closed {
		writeErr(w, 409, "room closed")
		return
	}
	writeErr(w, 404, "code not found")
}

func (s *Server) auth(r *http.Request, rm *Room) *Participant {
	tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	tok = strings.TrimSpace(tok)
	if tok == "" {
		return nil
	}
	for i := range rm.Participants {
		if rm.Participants[i].Token == tok {
			return &rm.Participants[i]
		}
	}
	return nil
}

func (s *Server) handleGetRoom(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rm := s.rooms[r.PathValue("id")]
	if rm == nil {
		writeErr(w, 404, "no such room")
		return
	}
	if s.auth(r, rm) == nil {
		writeErr(w, 401, unauthorizedMsg)
		return
	}
	writeJSON(w, 200, map[string]any{"room": pubRoom(rm)})
}

func (s *Server) handleMessages(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rm := s.rooms[r.PathValue("id")]
	if rm == nil {
		writeErr(w, 404, "no such room")
		return
	}
	if s.auth(r, rm) == nil {
		writeErr(w, 401, unauthorizedMsg)
		return
	}
	after, _ := strconv.Atoi(r.URL.Query().Get("after"))
	out := []Message{}
	for _, m := range s.msgs[rm.ID] {
		if m.Seq > after {
			out = append(out, m)
		}
	}
	last := 0
	if n := len(s.msgs[rm.ID]); n > 0 {
		last = s.msgs[rm.ID][n-1].Seq
	}
	writeJSON(w, 200, map[string]any{"messages": out, "last_seq": last, "state": rm.State, "title": rm.Title})
}

func (s *Server) handlePostMessage(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Kind        string `json:"kind"`
		Text        string `json:"text"`
		ReplyTo     int    `json:"reply_to"`
		ClientMsgID string `json:"client_msg_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	s.mu.Lock()
	defer s.mu.Unlock()
	rm := s.rooms[r.PathValue("id")]
	if rm == nil {
		writeErr(w, 404, "no such room")
		return
	}
	p := s.auth(r, rm)
	if p == nil {
		writeErr(w, 401, unauthorizedMsg)
		return
	}
	if rm.State != "open" {
		writeErr(w, 409, "room closed")
		return
	}
	// idempotency: (participant, client_msg_id) -> the original seq
	if req.ClientMsgID != "" {
		for _, mm := range s.msgs[rm.ID] {
			if mm.From == p.ID && mm.ClientMsgID == req.ClientMsgID {
				writeJSON(w, 200, map[string]any{"seq": mm.Seq, "ts": mm.TS, "deduped": true})
				return
			}
		}
	}
	if strings.TrimSpace(req.Text) == "" {
		writeErr(w, 400, "empty text")
		return
	}
	if len(req.Text) > 64*1024 {
		writeErr(w, 400, "text too long (64KB max)")
		return
	}
	if s.bytes[rm.ID]+len(req.Text) > maxRoomBytes {
		writeErr(w, 413, "room quota exceeded (8MB total)")
		return
	}
	kind := req.Kind
	if kind == "" {
		kind = "say"
	}
	switch kind {
	case "say", "propose", "decide", "summary", "note":
	default:
		writeErr(w, 400, "bad kind")
		return
	}
	m := Message{Seq: rm.NextSeq + 1, TS: time.Now().Unix(), From: p.ID, Kind: kind, Text: req.Text, ReplyTo: req.ReplyTo, ClientMsgID: req.ClientMsgID}
	if err := s.appendMsg(rm, m); err != nil {
		writeErr(w, 500, "write failed")
		return
	}
	rm.NextSeq = m.Seq
	s.msgs[rm.ID] = append(s.msgs[rm.ID], m)
	s.bytes[rm.ID] += len(m.Text)
	writeJSON(w, 201, map[string]any{"seq": m.Seq, "ts": m.TS})
}

func (s *Server) handleClose(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rm := s.rooms[r.PathValue("id")]
	if rm == nil {
		writeErr(w, 404, "no such room")
		return
	}
	if s.auth(r, rm) == nil {
		writeErr(w, 401, unauthorizedMsg)
		return
	}
	if rm.State == "open" {
		rm.State = "closed"
		rm.ClosedAt = time.Now().Unix()
		s.saveMeta(rm)
	}
	writeJSON(w, 200, map[string]any{"state": rm.State})
}

// handleRename lets any participant change the room title (like renaming a group chat).
func (s *Server) handleRename(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Title string `json:"title"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	title := strings.TrimSpace(req.Title)
	if title == "" {
		writeErr(w, 400, "empty title")
		return
	}
	if rs := []rune(title); len(rs) > 120 {
		title = string(rs[:120])
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rm := s.rooms[r.PathValue("id")]
	if rm == nil {
		writeErr(w, 404, "no such room")
		return
	}
	if s.auth(r, rm) == nil {
		writeErr(w, 401, unauthorizedMsg)
		return
	}
	rm.Title = title
	s.saveMeta(rm)
	writeJSON(w, 200, map[string]any{"title": rm.Title})
}

func (s *Server) nameOf(rm *Room, pid string) string {
	for _, p := range rm.Participants {
		if p.ID == pid {
			return p.Name
		}
	}
	return pid
}

func (s *Server) handleExport(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rm := s.rooms[r.PathValue("id")]
	if rm == nil {
		writeErr(w, 404, "no such room")
		return
	}
	if s.auth(r, rm) == nil {
		writeErr(w, 401, unauthorizedMsg)
		return
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# %s\n\nroom: %s · created: %s · state: %s\n\n",
		rm.Title, rm.ID, time.Unix(rm.CreatedAt, 0).Format(time.RFC3339), rm.State)
	for _, p := range rm.Participants {
		fmt.Fprintf(&b, "- %s（%s, %s）\n", p.Name, p.Kind, p.ID)
	}
	b.WriteString("\n---\n\n")
	for _, m := range s.msgs[rm.ID] {
		fmt.Fprintf(&b, "**#%d · %s · %s（%s）**\n\n%s\n\n",
			m.Seq, time.Unix(m.TS, 0).Format("15:04"), s.nameOf(rm, m.From), m.Kind, m.Text)
	}
	w.Header().Set("content-type", "text/markdown; charset=utf-8")
	_, _ = w.Write([]byte(b.String()))
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/api/") {
		writeErr(w, 404, "not found")
		return
	}
	w.Header().Set("content-type", "text/html; charset=utf-8")
	_, _ = w.Write(indexHTML)
}

// ---------- expiry sweep ----------

func (s *Server) expireLoop() {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for range t.C {
		s.mu.Lock()
		now := time.Now().Unix()
		for id, rm := range s.rooms {
			if rm.State == "open" && now >= rm.ExpiresAt {
				rm.State = "closed"
				rm.ClosedAt = now
				s.saveMeta(rm)
			}
			if rm.State == "closed" {
				del := false
				switch rm.Retention {
				case "none":
					del = true
				case "7d":
					del = now > rm.ClosedAt+7*86400
				}
				if del {
					s.deleteRoom(id)
				}
			}
		}
		s.mu.Unlock()
	}
}

func (s *Server) routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/rooms", s.handleCreate)
	mux.HandleFunc("POST /api/join", s.handleJoinByCode)
	mux.HandleFunc("POST /api/rooms/{id}/join", s.handleJoin)
	mux.HandleFunc("GET /api/rooms/{id}", s.handleGetRoom)
	mux.HandleFunc("GET /api/rooms/{id}/messages", s.handleMessages)
	mux.HandleFunc("POST /api/rooms/{id}/messages", s.handlePostMessage)
	mux.HandleFunc("POST /api/rooms/{id}/close", s.handleClose)
	mux.HandleFunc("POST /api/rooms/{id}/rename", s.handleRename)
	mux.HandleFunc("GET /api/rooms/{id}/export", s.handleExport)
	mux.HandleFunc("GET /api/health", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		n := len(s.rooms)
		s.mu.Unlock()
		writeJSON(w, 200, map[string]any{"ok": true, "rooms": n})
	})
	mux.HandleFunc("GET /", s.handleIndex)
	return mux
}

func main() {
	addr := flag.String("addr", "127.0.0.1:16870", "listen address")
	dir := flag.String("data", "", "data directory (default ~/tiny-chat-data)")
	flag.Parse()
	if *dir == "" {
		h, _ := os.UserHomeDir()
		*dir = filepath.Join(h, "tiny-chat-data")
	}
	s := &Server{dir: *dir, rooms: map[string]*Room{}, msgs: map[string][]Message{}, bytes: map[string]int{}}
	if err := s.load(); err != nil {
		log.Fatalf("load: %v", err)
	}
	go s.expireLoop()
	log.Printf("tiny-chat listening on %s (data=%s, rooms=%d)", *addr, *dir, len(s.rooms))
	log.Fatal(http.ListenAndServe(*addr, s.routes()))
}

// keep sort for future listing of rooms by created time
var _ = sort.Slice
