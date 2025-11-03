package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	flag.Parse()
	hub := NewHub()

	// contexto para shutdown gracioso
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go hub.Run(ctx)

	// rotas
	InitRouters("./static/html", hub)
	// servidor com shutdown gracioso
	srv := &http.Server{Addr: *addr}

	// signal handling
	idleConnsClosed := make(chan struct{})
	go func() {
		c := make(chan os.Signal, 1)
		signal.Notify(c, os.Interrupt, syscall.SIGTERM)
		<-c
		log.Println("shutdown iniciado...")
		// cancelar hub
		cancel()

		// grace period
		ctxShut, cancelShut := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelShut()
		if err := srv.Shutdown(ctxShut); err != nil {
			log.Printf("Erro no shutdown do servidor: %v", err)
		}
		close(idleConnsClosed)
	}()

	log.Printf("Servidor iniciado em %s. Acesse http://localhost%s", *addr, *addr)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("ListenAndServe: %v", err)
	}

	<-idleConnsClosed
	log.Println("Servidor finalizado")
}
