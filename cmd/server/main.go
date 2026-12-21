package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	amqp "github.com/rabbitmq/amqp091-go"
)

const CONNECTION_URL = "amqp://guest:guest@localhost:5672/"

func main() {
	interrupt := make(chan os.Signal, 1)
	signal.Notify(interrupt, os.Interrupt, syscall.SIGTERM)
	if err := run(interrupt); err != nil {
		log.Fatal(err)
	}
}

func run(interrupt <-chan os.Signal) error {
	fmt.Println("Starting Peril server...")
	connection, err := amqp.Dial(CONNECTION_URL)
	if err != nil {
		return err
	}
	fmt.Println("Successfully connected!")

	<-interrupt
	shutdown(connection)
	return nil
}

func shutdown(connection *amqp.Connection) {
	defer connection.Close()
	fmt.Println()
	fmt.Println("Connection closed.")
	fmt.Println("Stopped Peril server...")
}
