package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
)

// dispatch envia mensagem conforme tipo e room/target
func (h *Hub) dispatch(msg Message) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	switch msg.Type {
	case MsgTypeChat:
		// broadcast para room se especificada, senão para todos
		if msg.Room != "" {
			if clients, ok := h.rooms[msg.Room]; ok {
				for c := range clients {
					select {
					case c.send <- msg:
					default:
						// cliente muito lento -> remover
						go func(cl *Client) { h.unregister <- cl }(c)
					}
				}
			}
		} else {
			for c := range h.clients {
				select {
				case c.send <- msg:
				default:
					go func(cl *Client) { h.unregister <- cl }(c)
				}
			}
		}
	case MsgTypePrivate:
		// enviar para usuário alvo (field Target contém id do usuário)
		for c := range h.clients {
			if c.id == msg.Target {
				select {
				case c.send <- msg:
				default:
					go func(cl *Client) { h.unregister <- cl }(c)
				}
				break
			}
		}
	case MsgTypeJoin:
		// adicionar client(s) na room
		// User contém id do cliente (ou name), Room contém room
		for c := range h.clients {
			if c.id == msg.User {
				if _, ok := h.rooms[msg.Room]; !ok {
					h.rooms[msg.Room] = make(map[*Client]bool)
				}
				h.rooms[msg.Room][c] = true
				// opcional: notificar room
				notify := Message{Type: MsgTypeSystem, Text: fmt.Sprintf("%s entrou em %s", msg.User, msg.Room)}
				for rc := range h.rooms[msg.Room] {
					select {
					case rc.send <- notify:
					default:
						go func(cl *Client) { h.unregister <- cl }(rc)
					}
				}
				break
			}
		}
	case MsgTypeLeave:
		for c := range h.clients {
			if c.id == msg.User {
				if r, ok := h.rooms[msg.Room]; ok {
					delete(r, c)
					if len(r) == 0 {
						delete(h.rooms, msg.Room)
					} else {
						notify := Message{Type: MsgTypeSystem, Text: fmt.Sprintf("%s saiu de %s", msg.User, msg.Room)}
						for rc := range r {
							select {
							case rc.send <- notify:
							default:
								go func(cl *Client) { h.unregister <- cl }(rc)
							}
						}
					}
				}
				break
			}
		}
	default:
		// outros tipos
		for c := range h.clients {
			select {
			case c.send <- msg:
			default:
				go func(cl *Client) { h.unregister <- cl }(c)
			}
		}
	}
}

func (c *Client) readPump() {
	defer func() {
		c.hub.unregister <- c
		c.conn.Close()
	}()

	c.conn.SetReadLimit(maxMessageSize)
	_ = c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(appData string) error {
		_ = c.conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	for {
		_, raw, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("erro read: %v", err)
			}
			break
		}

		var msg Message
		if err := json.Unmarshal(raw, &msg); err != nil {
			log.Println("payload inválido:", err)
			// opcional: enviar erro ao cliente
			c.send <- Message{Type: MsgTypeSystem, Text: "payload inválido"}
			continue
		}

		// sanitize/validate message
		if msg.Text == "" && msg.Type == MsgTypeChat {
			continue
		}

		// set sender id if not provided
		if msg.User == "" {
			msg.User = c.id
		}

		// broadcast via hub
		c.hub.broadcast <- msg
	}
}

func (c *Client) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.conn.Close()
	}()

	for {
		select {
		case msg, ok := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				// hub fechou
				_ = c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			// escrever JSON
			if err := c.conn.WriteJSON(msg); err != nil {
				log.Println("erro WriteJSON:", err)
				return
			}

		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func serveWs(hub *Hub, w http.ResponseWriter, r *http.Request) {
	// opcional: autenticação por token (Authorization header ou query param)
	// aqui apenas um exemplo simples: id do usuário via query param ?id=nome
	id := r.URL.Query().Get("id")
	if id == "" {
		http.Error(w, "id do usuário é requerido (query param ?id=...)", http.StatusBadRequest)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("upgrade:", err)
		return
	}

	client := &Client{
		hub:  hub,
		conn: conn,
		send: make(chan Message, 256), // buffer para evitar bloqueio imediato
		id:   id,
	}

	client.hub.register <- client

	// start pumps
	go client.writePump()
	go client.readPump()
}
