package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/google/uuid"
)

func runAPI(ctx context.Context, repo *Repository, addr string) {
	mux := buildRoutes(repo)
	startHTTPServer(ctx, addr, mux)
}

func buildRoutes(repo *Repository) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/orders", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		orderID := uuid.New()
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()

		if err := repo.CreateOrderWithOutbox(ctx, orderID.String()); err != nil {
			log.Printf("error creating order with outbox: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}

		log.Printf("transaction (order + outbox) committed successfully.")

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"order_id": orderID.String()})
	})

	return mux
}

func startHTTPServer(ctx context.Context, addr string, handler http.Handler) {
	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		<-ctx.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()
}
