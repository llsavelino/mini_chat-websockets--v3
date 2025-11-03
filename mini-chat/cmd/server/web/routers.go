package main

import "net/http"

func InitRouters(dir string, hub *Hub) {
	// rotas
	fs := http.FileServer(http.Dir("./static/html"))
	http.Handle("/", fs)
	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		serveWs(hub, w, r)
	})
}
