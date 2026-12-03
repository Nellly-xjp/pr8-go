package main

import (
	"log"
	"net/http"
	"path/filepath"
)

func hlsHeadersMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")

		switch filepath.Ext(r.URL.Path) {
		case ".m3u8":
			w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
			w.Header().Set("Cache-Control", "no-cache")
		case ".ts":
			w.Header().Set("Content-Type", "video/MP2T")
			w.Header().Set("Cache-Control", "max-age=3600")
		}

		next.ServeHTTP(w, r)
	})
}

func main() {
	mux := http.NewServeMux()
	fileServer := http.StripPrefix("/hls/", http.FileServer(http.Dir("hls")))
	mux.Handle("/hls/", hlsHeadersMiddleware(fileServer))

	log.Println("HLS-сервер запущено на :8080")
	if err := http.ListenAndServe(":8080", mux); err != nil {
		log.Fatalf("Помилка сервера: %v", err)
	}
}