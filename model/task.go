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