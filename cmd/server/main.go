package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

const CONNECTION_URL = "amqp://guest:guest@localhost:5672/"

func main() {
	anyErrors := make(chan error, 1)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, anyErrors); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, anyErrors chan error) error {
	fmt.Println("Starting Peril server...")
	connection, err := amqp.Dial(CONNECTION_URL)
	if err != nil {
		return err
	}
	fmt.Println("Successfully connected!")
	onConnection(ctx, connection, anyErrors)

	select {
	case <-ctx.Done():
		return shutdown(connection)
	case err := <-anyErrors:
		return err
	}
}

func onConnection(ctx context.Context, connection *amqp.Connection, anyErrors chan<- error) {
	go func() {
		channel, err := connection.Channel()
		if err != nil {
			anyErrors <- err
			return
		}

		if err := pubsub.PublishJSON(
			ctx,
			channel,
			routing.ExchangePerilDirect,
			routing.PauseKey,
			routing.PlayingState{
				IsPaused: true,
			},
		); err != nil {
			anyErrors <- err
			return
		}
	}()
}

func shutdown(connection *amqp.Connection) error {
	defer connection.Close()
	fmt.Println()
	fmt.Println("Connection closed.")
	fmt.Println("Stopped Peril server...")
	return nil
}
