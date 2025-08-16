// main.go
package main

import (
	"log"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
)

// WebSocket 연결을 업그레이드하는 Upgrader 설정
// CheckOrigin은 모든 출처의 요청을 허용하도록 설정합니다 (개발용).
var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

// Client는 채팅에 참여하는 단일 사용자를 나타냅니다.
type Client struct {
	conn *websocket.Conn
	send chan []byte
}

// Hub는 모든 클라이언트를 관리하고 메시지를 브로드캐스트합니다.
type Hub struct {
	clients    map[*Client]bool
	broadcast  chan []byte
	register   chan *Client
	unregister chan *Client
	mutex      sync.Mutex
}

// 새로운 Hub를 생성합니다.
func newHub() *Hub {
	return &Hub{
		clients:    make(map[*Client]bool),
		broadcast:  make(chan []byte),
		register:   make(chan *Client),
		unregister: make(chan *Client),
	}
}

// Hub를 실행하여 클라이언트 등록/해제 및 메시지 브로드캐스트를 처리합니다.
func (h *Hub) run() {
	for {
		select {
		// 새로운 클라이언트 등록
		case client := <-h.register:
			h.mutex.Lock()
			h.clients[client] = true
			h.mutex.Unlock()
			log.Println("새로운 클라이언트가 연결되었습니다.")

		// 클라이언트 연결 해제
		case client := <-h.unregister:
			h.mutex.Lock()
			if _, ok := h.clients[client]; ok {
				delete(h.clients, client)
				close(client.send)
			}
			h.mutex.Unlock()
			log.Println("클라이언트 연결이 해제되었습니다.")

		// 메시지 브로드캐스트
		case message := <-h.broadcast:
			h.mutex.Lock()
			for client := range h.clients {
				select {
				case client.send <- message:
				default: // 체널이 꽉 차면 채널을 닫고 클라이언트 제거
					// 왜 제거? 처리가 느린 클라이언트를 제거하는 과정
					close(client.send)
					delete(h.clients, client)
				}
			}
			h.mutex.Unlock()
		}
	}
}

// Message는 클라이언트와 서버 간에 주고받는 메시지 구조체입니다.
type Message struct {
	Username string `json:"username"`
	Content  string `json:"content"`
}

// 클라이언트로부터 메시지를 읽어 Hub로 전달합니다.
func (c *Client) readPump(hub *Hub) {
	defer func() {
		hub.unregister <- c
		c.conn.Close()
	}()
	for {
		_, message, err := c.conn.ReadMessage()
		if err != nil {
			log.Printf("read error: %v", err)
			break
		}
		hub.broadcast <- message
	}
}

// Hub로부터 받은 메시지를 클라이언트에게 전달합니다.
func (c *Client) writePump() {
	defer func() {
		c.conn.Close()
	}()
	for {
		message, ok := <-c.send
		if !ok {
			// Hub가 채널을 닫았습니다.
			c.conn.WriteMessage(websocket.CloseMessage, []byte{})
			return
		}
		c.conn.WriteMessage(websocket.TextMessage, message)
	}
}

// HTTP 요청을 WebSocket 연결로 업그레이드하는 핸들러입니다.
func serveWs(hub *Hub, w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println(err)
		return
	}
	client := &Client{conn: conn, send: make(chan []byte, 256)}

	hub.register <- client

	go client.writePump()
	go client.readPump(hub)
}

func main() {
	// Hub를 생성하고 별도의 고루틴에서 실행합니다.
	hub := newHub()
	go hub.run()

	// 정적 파일(HTML, CSS, JS)을 제공하기 위한 파일 서버 설정
	fs := http.FileServer(http.Dir("./public"))
	http.Handle("/", fs)

	// WebSocket 핸들러를 "/ws" 경로에 등록합니다.
	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		serveWs(hub, w, r)
	})

	log.Println("서버가 http://localhost:8080 에서 시작되었습니다.")
	// HTTP 서버를 시작합니다.
	err := http.ListenAndServe(":8080", nil)
	if err != nil {
		log.Fatal("ListenAndServe: ", err)
	}
}
