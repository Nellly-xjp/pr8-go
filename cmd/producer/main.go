package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"media-pipeline/model"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
	if err != nil {
		log.Fatalf("Помилка підключення до RabbitMQ: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("Помилка відкриття каналу: %v", err)
	}
	defer ch.Close()

	q, err := ch.QueueDeclare(
		"video_tasks", // ім'я черги
		true,          // durable
		false,         // delete when unused
		false,         // exclusive
		false,         // no-wait
		nil,           // arguments
	)
	if err != nil {
		log.Fatalf("Помилка оголошення черги: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for i := 1; i <= 5; i++ {
		task := model.VideoTask{
			ID:         uuid.New(),
			Filename:   fmt.Sprintf("video_%d.mp4", i),
			Resolution: "1080p",
			CreatedAt:  time.Now().UTC(),
		}

		body, err := json.Marshal(task)
		if err != nil {
			log.Fatalf("Помилка серіалізації JSON: %v", err)
		}

		err = ch.PublishWithContext(
			ctx,
			"",     // exchange
			q.Name, // routing key
			false,  // mandatory
			false,  // immediate
			amqp.Publishing{
				DeliveryMode: amqp.Persistent,
				ContentType:  "application/json",
				Body:         body,
			},
		)
		if err != nil {
			log.Fatalf("Помилка публікації: %v", err)
		}
		log.Printf("Надіслано завдання: %s (%s)", task.ID, task.Filename)
	}
}