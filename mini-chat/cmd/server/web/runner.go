package main

import (
	"context"
	"log"
	"time"

	"github.com/gorilla/websocket"
)

func (h *Hub) Run(ctx context.Context) {
	for {
		select {
		case c := <-h.register:
			h.mu.Lock()
			h.clients[c] = true
			h.mu.Unlock()
			log.Printf("cliente registrado: %s", c.id)
			// optionally announce
		case c := <-h.unregister:
			h.mu.Lock()
			if _, ok := h.clients[c]; ok {
				delete(h.clients, c)
				// remove from rooms
				for room := range h.rooms {
					delete(h.rooms[room], c)
					if len(h.rooms[room]) == 0 {
						delete(h.rooms, room)
					}
				}
				close(c.send)
			}
			h.mu.Unlock()
			log.Printf("cliente desconectado: %s", c.id)
		case msg := <-h.broadcast:
			msg.Timestamp = time.Now().UnixMilli()
			h.dispatch(msg)
		case <-ctx.Done():
			// shutdown: fechar conexões
			h.mu.Lock()
			for c := range h.clients {
				c.conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "server shutdown"), time.Now().Add(1*time.Second))
				c.conn.Close()
				close(c.send)
			}
			h.mu.Unlock()
			return
		}
	}
}
