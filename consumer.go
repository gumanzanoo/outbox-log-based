package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
)

type eventHandler func(ctx context.Context, repo *Repository, payload map[string]any)

func runConsumer(ctx context.Context, repo *Repository, brokers []string, topic string) {
	client := mustKafkaClient(brokers, topic)
	defer client.Close()

	handlers := map[string]eventHandler{
		"order.created": handleOrderCreated,
	}

	log.Printf("consumer started: awaiting CDC events")

	for {
		switch {
		case ctx.Err() != nil:
			return
		default:
		}

		pollAndHandle(ctx, repo, client, handlers)
	}
}

func pollAndHandle(ctx context.Context, repo *Repository, client *kgo.Client, handlers map[string]eventHandler) {
	fetches := client.PollFetches(ctx)
	if errs := fetches.Errors(); len(errs) > 0 {
		for _, fetchErr := range errs {
			log.Printf("error consuming: %v", fetchErr.Err)
		}
	}

	fetches.EachRecord(func(record *kgo.Record) {
		handleRecord(ctx, repo, record, handlers)
	})
}

func handleRecord(ctx context.Context, repo *Repository, record *kgo.Record, handlers map[string]eventHandler) {
	log.Printf("event received from topic [%s]", record.Topic)

	payload, err := parsePayload(record.Value)
	if err != nil {
		log.Printf("warning: failed to parse event payload: %v", err)
		return
	}
	if payload == nil {
		log.Printf("warning: missing payload in event")
		return
	}

	eventType := extractEventTypeFromTopic(record.Topic)
	if eventType == "" {
		log.Printf("warning: unable to infer event type from topic")
		return
	}

	handler, ok := handlers[eventType]
	if !ok {
		log.Printf("warning: no handler for event type: %s", eventType)
		return
	}

	handler(ctx, repo, payload)
}

func handleOrderCreated(ctx context.Context, repo *Repository, payload map[string]any) {
	orderIDValue, ok := payload["order_id"]
	if !ok {
		log.Printf("warning: payload missing order_id")
		return
	}

	orderID, ok := orderIDValue.(string)
	if !ok || orderID == "" {
		log.Printf("warning: payload order_id is not a string")
		return
	}

	log.Printf("extracted payload: {ID: %s}", orderID)

	status, err := repo.GetOrderStatus(ctx, orderID)
	if errors.Is(err, ErrOrderNotFound) {
		log.Fatalf("fatal error: order not found in database. ID=%s", orderID)
	}
	if err != nil {
		log.Printf("warning: failed to query order: %v", err)
		return
	}

	log.Printf("order found in database. Status: %s. Flow completed.", status)

	if err := repo.CreatePaymentSuccess(ctx, orderID); err != nil {
		log.Printf("warning: failed to create payment: %v", err)
		return
	}

	log.Printf("payment processed successfully. Status: SUCCESS.")
}

func parsePayload(value []byte) (map[string]any, error) {
	var payload map[string]any
	if err := json.Unmarshal(value, &payload); err == nil {
		return payload, nil
	}

	var payloadText string
	if err := json.Unmarshal(value, &payloadText); err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(payloadText), &payload); err != nil {
		return nil, err
	}
	return payload, nil
}

func extractEventTypeFromTopic(topic string) string {
	const prefix = "outbox."
	if strings.HasPrefix(topic, prefix) {
		return strings.TrimPrefix(topic, prefix)
	}
	return ""
}

func mustKafkaClient(brokers []string, topic string) *kgo.Client {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup("poc-outbox"),
	)
	if err != nil {
		log.Fatalf("fatal error: failed to create Kafka client: %v", err)
	}
	return client
}
