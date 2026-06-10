package main

import (
	"encoding/json"
	"log"
	"math/rand"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

var prompts = []string{
	"The quick brown fox jumps over the lazy dog near the river bank.",
	"Programming is the art of telling another human what one wants the computer to do.",
	"A good programmer looks both ways before crossing a one way street.",
	"The best way to predict the future is to invent it with your own hands.",
	"Code is like humor. When you have to explain it, it is probably bad.",
	"Experience is the name everyone gives to their mistakes in life.",
	"The only way to learn a new programming language is by writing programs in it.",
}

type MsgType string
const (
	MsgJoin      MsgType = "join"
	MsgReady     MsgType = "ready"
	MsgProgress  MsgType = "progress"
	MsgFinish    MsgType = "finish"
	MsgCountdown MsgType = "countdown"
	MsgStart     MsgType = "start"
	MsgUpdate    MsgType = "update"
	MsgDone      MsgType = "done"
	MsgWaiting   MsgType = "waiting"
	MsgResults   MsgType = "results"
)

type Message struct {
	Type     MsgType          `json:"type"`
	Username string           `json:"username,omitempty"`
	Progress int              `json:"progress,omitempty"`
	WPM      float64          `json:"wpm,omitempty"`
	Accuracy float64          `json:"accuracy,omitempty"`
	Prompt   string           `json:"prompt,omitempty"`
	Players  []PlayerSnapshot `json:"players,omitempty"`
	Countdown int             `json:"countdown,omitempty"`
	Message  string           `json:"message,omitempty"`
}

type PlayerSnapshot struct {
	Username string  `json:"username"`
	Progress int     `json:"progress"`
	WPM      float64 `json:"wpm"`
	Accuracy float64 `json:"accuracy"`
	Finished bool    `json:"finished"`
	Place    int     `json:"place"`
}

type Player struct {
	conn      *websocket.Conn
	send      chan Message
	username  string
	ready     bool
	progress  int
	wpm       float64
	accuracy  float64
	finished  bool
	place     int
	startTime time.Time
}

type GameState int
const (
	StateWaiting   GameState = iota
	StateCountdown
	StateRunning
	StateFinished
)

type Room struct {
	sync.Mutex
	players   map[string]*Player
	state     GameState
	prompt    string
	finishCount int
}

var (
	roomsMu sync.Mutex
	rooms   = make(map[string]*Room)
)

func getOrCreateRoom(name string) *Room {
	roomsMu.Lock()
	defer roomsMu.Unlock()
	if _, ok := rooms[name]; !ok {
		rooms[name] = &Room{players: make(map[string]*Player)}
	}
	return rooms[name]
}

func (r *Room) broadcast(msg Message) {
	for _, p := range r.players {
		select {
		case p.send <- msg:
		default:
		}
	}
}

func (r *Room) snapshot() []PlayerSnapshot {
	snaps := []PlayerSnapshot{}
	for _, p := range r.players {
		snaps = append(snaps, PlayerSnapshot{
			Username: p.username,
			Progress: p.progress,
			WPM:      p.wpm,
			Accuracy: p.accuracy,
			Finished: p.finished,
			Place:    p.place,
		})
	}
	return snaps
}

func (r *Room) tryStartCountdown() {
	if r.state != StateWaiting {
		return
	}
	readyCount := 0
	for _, p := range r.players {
		if p.ready {
			readyCount++
		}
	}
	if readyCount < 2 {
		return
	}
	allReady := true
	for _, p := range r.players {
		if !p.ready {
			allReady = false
			break
		}
	}
	if !allReady {
		return
	}
	r.state = StateCountdown
	r.prompt = prompts[rand.Intn(len(prompts))]
	go r.runCountdown()
}

func (r *Room) runCountdown() {
	for i := 3; i >= 1; i-- {
		r.Lock()
		r.broadcast(Message{Type: MsgCountdown, Countdown: i})
		r.Unlock()
		time.Sleep(1 * time.Second)
	}
	r.Lock()
	r.state = StateRunning
	now := time.Now()
	for _, p := range r.players {
		p.startTime = now
		p.progress = 0
		p.finished = false
		p.place = 0
	}
	r.finishCount = 0
	r.broadcast(Message{Type: MsgStart, Prompt: r.prompt})
	r.Unlock()
}

func (r *Room) handleProgress(username string, progress int, wpm float64, accuracy float64) {
	r.Lock()
	defer r.Unlock()
	p, ok := r.players[username]
	if !ok || r.state != StateRunning {
		return
	}
	p.progress = progress
	p.wpm = wpm
	p.accuracy = accuracy
	r.broadcast(Message{Type: MsgUpdate, Players: r.snapshot()})
}

func (r *Room) handleFinish(username string, wpm float64, accuracy float64) {
	r.Lock()
	defer r.Unlock()
	p, ok := r.players[username]
	if !ok || p.finished {
		return
	}
	r.finishCount++
	p.finished = true
	p.place = r.finishCount
	p.progress = 100
	p.wpm = wpm
	p.accuracy = accuracy
	r.broadcast(Message{Type: MsgUpdate, Players: r.snapshot()})

	if r.finishCount == len(r.players) {
		r.state = StateFinished
		r.broadcast(Message{Type: MsgResults, Players: r.snapshot()})
		go func() {
			time.Sleep(5 * time.Second)
			r.Lock()
			r.state = StateWaiting
			r.finishCount = 0
			for _, pl := range r.players {
				pl.ready = false
				pl.progress = 0
				pl.finished = false
				pl.place = 0
				pl.wpm = 0
				pl.accuracy = 0
			}
			r.broadcast(Message{Type: MsgWaiting, Message: "New round starting! Click Ready."})
			r.Unlock()
		}()
	}
}

func handleWS(w http.ResponseWriter, r *http.Request) {
	username := r.URL.Query().Get("user")
	roomName := r.URL.Query().Get("room")
	if username == "" { username = "Anonymous" }
	if roomName == "" { roomName = "race1" }

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil { return }

	room := getOrCreateRoom(roomName)
	player := &Player{conn: conn, send: make(chan Message, 64), username: username}

	room.Lock()
	room.players[username] = player
	room.broadcast(Message{Type: MsgUpdate, Players: room.snapshot()})
	state := room.state
	room.Unlock()

	if state == StateWaiting {
		player.send <- Message{Type: MsgWaiting, Message: "Waiting for players... Click Ready when set!"}
	}

	log.Printf("+ %s joined room %s", username, roomName)

	// writer
	go func() {
		defer conn.Close()
		for msg := range player.send {
			data, _ := json.Marshal(msg)
			if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
				break
			}
		}
	}()

	// reader
	defer func() {
		room.Lock()
		delete(room.players, username)
		room.broadcast(Message{Type: MsgUpdate, Players: room.snapshot()})
		room.Unlock()
		close(player.send)
		log.Printf("- %s left room %s", username, roomName)
	}()

	for {
		_, data, err := conn.ReadMessage()
		if err != nil { break }
		var msg Message
		if err := json.Unmarshal(data, &msg); err != nil { continue }

		switch msg.Type {
		case MsgReady:
			room.Lock()
			player.ready = true
			room.broadcast(Message{Type: MsgUpdate, Players: room.snapshot()})
			room.tryStartCountdown()
			room.Unlock()
		case MsgProgress:
			room.handleProgress(username, msg.Progress, msg.WPM, msg.Accuracy)
		case MsgFinish:
			room.handleFinish(username, msg.WPM, msg.Accuracy)
		}
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())
	http.Handle("/", http.FileServer(http.Dir("./web")))
	http.HandleFunc("/ws", handleWS)
	log.Println("Typing Race server -> http://localhost:8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}