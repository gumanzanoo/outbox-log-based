package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"
)

func main() {
	log.SetFlags(0)

	mode := "both"
	dbDSN := "postgres://postgres:postgres@postgres:5432/orders?sslmode=disable"
	kafkaBrokers := []string{"kafka:9092"}
	topic := "outbox.order.created"
	httpAddr := ":8080"

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	repo := mustOpenRepository(ctx, dbDSN)
	defer repo.Close()

	switch mode {
	case "producer":
		runAPI(ctx, repo, httpAddr)
		<-ctx.Done()
	case "consumer":
		runConsumer(ctx, repo, kafkaBrokers, topic)
	case "both":
		runAPI(ctx, repo, httpAddr)
		runConsumer(ctx, repo, kafkaBrokers, topic)
		<-ctx.Done()
	default:
		log.Fatalf("MODE invalido: %s", mode)
	}
}
