package server

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"time"

	"kafka-ingestion-server/config"
	"kafka-ingestion-server/models"
	"kafka-ingestion-server/worker"

	"github.com/gorilla/mux"
)

type Server struct {
	cfg      *config.Config
	ingestor *worker.Ingestor
	httpSrv  *http.Server
}

func NewServer(cfg *config.Config, ing *worker.Ingestor) *Server {
	return &Server{cfg: cfg, ingestor: ing}
}

func (s *Server) Start() error {
	r := mux.NewRouter()
	r.HandleFunc("/v1/ingest", s.handleIngest).Methods("POST")
	r.HandleFunc("/health", s.handleHealth).Methods("GET")
	httpSrv := &http.Server{
		Addr:        s.cfg.HttpAddr,
		Handler:     r,
		ReadTimeout: 10 * time.Second,
		// tuned for high QPS; increase if needed
		ReadHeaderTimeout: 5 * time.Second,
	}
	s.httpSrv = httpSrv

	go func() {
		log.Printf("http server listening on %s", s.cfg.HttpAddr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("http server error: %v", err)
		}
	}()
	return nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	if s.httpSrv == nil {
		return nil
	}
	return s.httpSrv.Shutdown(ctx)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("ok"))
}

func (s *Server) handleIngest(w http.ResponseWriter, r *http.Request) {
	// Accept array or single object. Read body once.
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	// quick heuristic: check if it starts with '['
	if len(body) == 0 {
		http.Error(w, "empty body", http.StatusBadRequest)
		return
	}

	now := time.Now()
	if body[0] == '[' {
		// array of objects
		var arr []map[string]interface{}
		if err := json.Unmarshal(body, &arr); err != nil {
			http.Error(w, "invalid json array", http.StatusBadRequest)
			return
		}
		for _, item := range arr {
			msg := &models.Message{
				Payload:  item,
				Raw:      nil,
				Received: now,
			}
			// keep raw bytes optionally
			if jb, err := json.Marshal(item); err == nil {
				msg.Raw = jb
			}
			s.ingestor.Submit(msg)
		}
	} else {
		var obj map[string]interface{}
		if err := json.Unmarshal(body, &obj); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		msg := &models.Message{
			Payload:  obj,
			Raw:      body,
			Received: now,
		}
		s.ingestor.Submit(msg)
	}

	// respond fast for high QPS
	w.WriteHeader(http.StatusAccepted)
	w.Write([]byte(`{"status":"accepted"}`))
}
