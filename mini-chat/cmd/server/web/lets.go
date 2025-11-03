package main

import (
	"flag"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// Configuráveis
var (
	addr           = flag.String("addr", ":8081", "endereço do servidor")
	allowedOrigins = strings.Split(os.Getenv("ALLOWED_ORIGINS"), ",") // ex: "https://meusite.com,http://localhost:3000"
	maxMessageSize = int64(512)                                       // bytes por mensagem
	writeWait      = 10 * time.Second
	pongWait       = 60 * time.Second
	pingPeriod     = (pongWait * 9) / 10
)

// MessageType usa para diferenciar payloads (chat, join, leave, system, private etc)
type MessageType string

const (
	MsgTypeChat    MessageType = "chat"
	MsgTypeJoin    MessageType = "join"
	MsgTypeLeave   MessageType = "leave"
	MsgTypeSystem  MessageType = "system"
	MsgTypePrivate MessageType = "private"
)

// Message estrutura enviada entre clientes/servidor
type Message struct {
	Type      MessageType `json:"type"`
	User      string      `json:"user,omitempty"`
	Room      string      `json:"room,omitempty"`
	Target    string      `json:"target,omitempty"` // para private
	Text      string      `json:"text,omitempty"`
	Timestamp int64       `json:"timestamp,omitempty"`
}

// Hub coordena conexões, rooms e broadcast
type Hub struct {
	// registros
	clients map[*Client]bool

	// rooms: roomName -> set of clients
	rooms map[string]map[*Client]bool

	// canais
	register   chan *Client
	unregister chan *Client
	broadcast  chan Message

	// sincronização para mapas
	mu sync.RWMutex
}

// Client representa uma conexão websocket ativa
type Client struct {
	hub  *Hub
	conn *websocket.Conn
	send chan Message
	id   string // identificador do cliente (p.ex. nome ou UUID)
}

// upgrader com CheckOrigin configurável
var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		origin := r.Header.Get("Origin")
		if len(allowedOrigins) == 0 || (len(allowedOrigins) == 1 && allowedOrigins[0] == "") {
			// permitir todos (desenvolvimento). Em produção defina ALLOWED_ORIGINS.
			return true
		}
		for _, o := range allowedOrigins {
			if o == origin {
				return true
			}
		}
		return false
	},
}
