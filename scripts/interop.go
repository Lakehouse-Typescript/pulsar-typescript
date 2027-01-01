package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
)

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	client := must(pulsar.NewClient(pulsar.ClientOptions{URL: os.Args[1], OperationTimeout: 4 * time.Second}))
	defer client.Close()
	p := must(client.CreateProducer(pulsar.ProducerOptions{Topic: "orders", Name: "go-orders", CompressionType: pulsar.LZ4, SendTimeout: 4 * time.Second}))
	defer p.Close()
	for i := 0; i < 3; i++ {
		must(p.Send(ctx, &pulsar.ProducerMessage{Key: "order-1", Payload: []byte(fmt.Sprint(i)), Properties: map[string]string{"source": "go"}}))
	}
	options := pulsar.ConsumerOptions{Topic: "orders", SubscriptionName: "warehouse", SubscriptionInitialPosition: pulsar.SubscriptionPositionEarliest, AckWithResponse: true}
	c := must(client.Subscribe(options))
	for i := 0; i < 3; i++ {
		msg := must(c.Receive(ctx))
		if string(msg.Payload()) != fmt.Sprint(i) || msg.Key() != "order-1" || msg.Properties()["source"] != "go" {
			panic("invalid delivery")
		}
		if i != 1 {
			if err := c.Ack(msg); err != nil {
				panic(err)
			}
		}
	}
	c.Close()
	c = must(client.Subscribe(options))
	defer c.Close()
	retry := must(c.Receive(ctx))
	if string(retry.Payload()) != "1" || retry.RedeliveryCount() != 1 {
		panic("expected only the middle record")
	}
	if err := c.Ack(retry); err != nil {
		panic(err)
	}
	fmt.Println("Go client received three records, confirmed acknowledgments and recovered the middle record")
}
