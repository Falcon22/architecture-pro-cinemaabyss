package main

import (
	"fmt"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"

	"github.com/cinemaabyss/pkg/envconfig"
)

const (
	targetEventsService = "events-service"
	targetMoviesService = "movies-service"
	targetMonolith      = "monolith"

	migrationModulo = 100
)

type Config struct {
	Port                   string `env:"PORT"                      default:"8000"`
	MonolithURL            string `env:"MONOLITH_URL"              default:"http://localhost:8080"`
	MoviesServiceURL       string `env:"MOVIES_SERVICE_URL"        default:"http://localhost:8081"`
	EventsServiceURL       string `env:"EVENTS_SERVICE_URL"        default:"http://localhost:8082"`
	GradualMigration       bool   `env:"GRADUAL_MIGRATION"         default:"false"`
	MoviesMigrationPercent int    `env:"MOVIES_MIGRATION_PERCENT"  default:"0"`
}

func main() {
	var cfg Config
	envconfig.Load(&cfg)

	monolithProxy := newProxy(cfg.MonolithURL)
	moviesProxy := newProxy(cfg.MoviesServiceURL)
	eventsProxy := newProxy(cfg.EventsServiceURL)

	var counter atomic.Uint64

	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"status": true}`)
	})

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path

		if strings.HasPrefix(path, "/api/events") {
			log.Printf("[proxy] %s %s -> %s", r.Method, path, targetEventsService)
			eventsProxy.ServeHTTP(w, r)
			return
		}

		if strings.HasPrefix(path, "/api/movies") {
			n := counter.Add(1)
			if cfg.GradualMigration && int(n%migrationModulo) < cfg.MoviesMigrationPercent {
				log.Printf("[proxy] %s %s -> %s (req #%d)", r.Method, path, targetMoviesService, n)
				moviesProxy.ServeHTTP(w, r)
			} else {
				log.Printf("[proxy] %s %s -> %s (req #%d)", r.Method, path, targetMonolith, n)
				monolithProxy.ServeHTTP(w, r)
			}
			return
		}

		log.Printf("[proxy] %s %s -> %s", r.Method, path, targetMonolith)
		monolithProxy.ServeHTTP(w, r)
	})

	log.Printf("Strangler Fig Proxy starting on :%s", cfg.Port)
	log.Printf("Gradual migration: %v, movies migration: %d%%", cfg.GradualMigration, cfg.MoviesMigrationPercent)
	log.Fatal(http.ListenAndServe(":"+cfg.Port, mux))
}

func newProxy(target string) *httputil.ReverseProxy {
	u, err := url.Parse(target)
	if err != nil {
		log.Fatalf("invalid proxy target %s: %v", target, err)
	}
	return httputil.NewSingleHostReverseProxy(u)
}
