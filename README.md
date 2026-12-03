# Звіт з практичної роботи: Асинхронний конвеєр відеообробки та HLS-стрімінг на Go

**Виконав(ла):** [ПІБ]  
**Група:** [Група]  
**Дата:** 03.12.2026  

## 1. Мета роботи

Спроєктувати та реалізувати асинхронний конвеєр обробки відеозавдань на мові Go з використанням брокера повідомлень RabbitMQ (протокол AMQP 0-9-1) і налаштувати HTTP-сервер для роздачі адаптивного медіаконтенту за протоколом HLS (HTTP Live Streaming).

## 2. Архітектура та структура проєкту

Проєкт реалізовано в модулі `media-pipeline` із такою структурою каталогів:

```text
media-pipeline/
├── go.mod
├── go.sum
├── model/
│   └── task.go
├── cmd/
│   ├── producer/
│   │   └── main.go
│   ├── worker/
│   │   └── main.go
│   └── server/
│       └── main.go
└── hls/
    ├── playlist.m3u8
    └── segment_*.ts
```

Основні залежності:
- `github.com/rabbitmq/amqp091-go` — клієнт AMQP 0-9-1 для підключення до RabbitMQ.
- `github.com/google/uuid` — генерація унікальних ідентифікаторів завдань `UUID`.

Брокер повідомлень RabbitMQ розгорнуто локально на Windows (із увімкненим плагіном керування `rabbitmq_management`, AMQP-порт `5672`, вебпанель `http://localhost:15672`).

## 3. Виконання Рівня 1 (Базовий)

### 3.1. Модель завдання (`model/task.go`)

Описано структуру `VideoTask` із JSON-тегами для серіалізації повідомлень:

```go
package model

import (
	"time"

	"github.com/google/uuid"
)

type VideoTask struct {
	ID         uuid.UUID `json:"id"`
	Filename   string    `json:"filename"`
	Resolution string    `json:"resolution"`
	CreatedAt  time.Time `json:"created_at"`
}
```

### 3.2. Сервіс Producer (`cmd/producer/main.go`)

Producer підключається до RabbitMQ (`amqp://guest:guest@localhost:5672/`), оголошує стійку чергу `video_tasks` (`durable = true`), формує 5 тестових завдань `VideoTask`, серіалізує їх у JSON та публікує з режимом доставки `amqp.Persistent`:

```go
err = ch.PublishWithContext(
	ctx,
	"",
	q.Name,
	false,
	false,
	amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		ContentType:  "application/json",
		Body:         body,
	},
)
```

### 3.3. Базовий Worker та перевірка черги

Базовий Worker підписується на чергу `video_tasks` через `ch.Consume()` із вимкненим автоматичним підтвердженням (`autoAck = false`), десеріалізує JSON, логує початок та завершення обробки й підтверджує доставку вручну через `msg.Ack(false)` (а при помилці формату відхиляє повідомлення через `msg.Nack(false, false)`).

Під час тестування Producer успішно надіслав 5 завдань (`video_1.mp4` – `video_5.mp4`), а Worker отримав та обробив кожне з них.

## 4. Виконання Рівня 2 (Середній)

### 4.1. Конкурентний пул обробників у Worker (`cmd/worker/main.go`)

Для масштабування та захисту від перевантаження в `cmd/worker/main.go` реалізовано:
- обмеження навантаження через `ch.Qos(3, 0, false)` (`prefetchCount = 3`);
- пул із `3` горутин-воркерів, які конкурентно читають повідомлення з каналу `<-msgs`;
- імітацію тривалої обробки відео через `time.Sleep(1 * time.Second)` перед `msg.Ack(false)`;
- коректне завершення роботи (**Graceful Shutdown**) при отриманні сигналів `os.Interrupt` або `syscall.SIGTERM` із скасуванням споживача (`ch.Cancel`) та очікуванням завершення активних горутин через `sync.WaitGroup`.

### 4.2. Підготовка HLS-медіаконтенту

За допомогою утиліти FFmpeg (`Gyan.FFmpeg`) згенеровано тестовий відеоролик `test.mp4` тривалістю 12 секунд і розбито його на HLS-маніфест та MPEG-TS сегменти в каталозі `hls/`:

```powershell
ffmpeg -f lavfi -i testsrc=duration=12:size=1280x720:rate=30 -f lavfi -i sine=frequency=1000:duration=12 -c:v libx264 -c:a aac test.mp4
ffmpeg -i test.mp4 -c:v copy -c:a copy -hls_time 3 -hls_list_size 0 -hls_segment_filename "hls/segment_%03d.ts" hls/playlist.m3u8
```

### 4.3. HTTP-сервер роздачі HLS (`cmd/server/main.go`)

Реалізовано HTTP-сервер на порту `:8080`, який обслуговує маршрут `/hls/` із каталогу `hls/` та через middleware встановлює обов'язкові заголовки:

| Розширення | `Content-Type` | `Cache-Control` | CORS |
| :--- | :--- | :--- | :--- |
| `.m3u8` | `application/vnd.apple.mpegurl` | `no-cache` | `Access-Control-Allow-Origin: *` |
| `.ts` | `video/MP2T` | `max-age=3600` | `Access-Control-Allow-Origin: *` |

Перевірка доступності маніфесту командою `curl.exe -I http://localhost:8080/hls/playlist.m3u8` повернула `HTTP/1.1 200 OK` з усіма очікуваними заголовками (`Content-Type: application/vnd.apple.mpegurl`, `Cache-Control: no-cache`, `Access-Control-Allow-Origin: *`).

## 5. Висновки

У ході роботи реалізовано асинхронну чергу завдань на базі RabbitMQ та Go із гарантією доставки (`Ack`/`Nack`), обмеженням навантаження (`QoS`), пулом горутин і Graceful Shutdown, а також налаштовано HTTP-сервер для роздачі HLS-потоку з коректними MIME-типами та CORS-заголовками.

## 6. Скріншоти виконання

> Замініть шляхи нижче на ваші скріншоти або перетягніть зображення сюди у Markdown-редакторі.

![1](/image/1.png)


![2](/image/image.png)
