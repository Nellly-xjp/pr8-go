package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"media-pipeline/model"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	workerCount   = 3
	prefetchCount = 3
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
	if err != nil {
		log.Fatalf("Помилка підключення: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("Помилка каналу: %v", err)
	}
	defer ch.Close()

	if err := ch.Qos(prefetchCount, 0, false); err != nil {
		log.Fatalf("Помилка встановлення QoS: %v", err)
	}

	q, err := ch.QueueDeclare("video_tasks", true, false, false, false, nil)
	if err != nil {
		log.Fatalf("Помилка черги: %v", err)
	}

	msgs, err := ch.Consume(q.Name, "video-worker", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("Помилка Consume: %v", err)
	}

	var wg sync.WaitGroup
	for i := 1; i <= workerCount; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for msg := range msgs {
				var task model.VideoTask
				if err := json.Unmarshal(msg.Body, &task); err != nil {
					log.Printf("[Worker %d] Некоректний JSON: %v", workerID, err)
					_ = msg.Nack(false, false)
					continue
				}

				log.Printf("[Worker %d] Початок обробки %s (%s)", workerID, task.ID, task.Filename)
				time.Sleep(1 * time.Second)
				log.Printf("[Worker %d] Завершено %s", workerID, task.ID)
				_ = msg.Ack(false)
			}
		}(i)
	}

	log.Printf("Запущено %d горутин-воркерів (prefetch=%d). Натисніть Ctrl+C для зупинки.", workerCount, prefetchCount)
	<-ctx.Done()

	log.Println("Отримано сигнал завершення, закриваємо споживача...")
	_ = ch.Cancel("video-worker", false)
	wg.Wait()
	log.Println("Усі активні завдання завершено. Вихід.")
}