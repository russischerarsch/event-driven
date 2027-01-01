package transport

import (
	"context"
	"encoding/json"
	"errors"
	"event-driven/internal/domain"
	"log"
	"net/http"
)

type Service interface {
	CreateUser(ctx context.Context, email string) (int, error)
	CreateTask(ctx context.Context, email string) (int, error)
}
type Handlers struct {
	Service Service
}

func NewHandlers(service Service) *Handlers {
	return &Handlers{Service: service}
}

func (h *Handlers) CreateTask(w http.ResponseWriter, r *http.Request) {
	req := CreateTaskRequest{}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeResponse(w, http.StatusBadRequest, ErrorResponse{Message: "failed to decode data"})
		log.Printf("decode: %v", err)
	}
	id, err := h.Service.CreateTask(r.Context(), req.Email)
	if err != nil {
		if errors.Is(err, domain.ErrInvalidEmail) {
			writeResponse(w, http.StatusBadRequest, ErrorResponse{Message: err.Error()})
			log.Printf(err.Error())
			return
		}
		if errors.Is(err, domain.ErrAlreadyExists) {
			writeResponse(w, http.StatusConflict, ErrorResponse{Message: "task already exists"})
			log.Printf("create task: %v", err)
			return
		}
		writeResponse(w, http.StatusInternalServerError, ErrorResponse{Message: "internal error"})
		log.Printf("create user: %v", err)
		return
	}
	writeResponse(w, http.StatusCreated, CreateTaskResponse{ID: id})
}

func (h *Handlers) CreateUser(w http.ResponseWriter, r *http.Request) {
	req := CreateUserRequest{}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeResponse(w, http.StatusBadRequest, ErrorResponse{Message: "failed to decode data"})
		log.Printf("decode: %v", err)
	}
	id, err := h.Service.CreateUser(r.Context(), req.Email)
	if err != nil {
		if errors.Is(err, domain.ErrInvalidEmail) {
			writeResponse(w, http.StatusBadRequest, ErrorResponse{Message: err.Error()})
			log.Printf(err.Error())
			return
		}
		if errors.Is(err, domain.ErrAlreadyExists) {
			writeResponse(w, http.StatusConflict, ErrorResponse{Message: "user already exists"})
			log.Printf("create task: %v", err)
			return
		}
		writeResponse(w, http.StatusInternalServerError, ErrorResponse{Message: "internal error"})
		log.Printf("create user: %v", err)
		return
	}
	writeResponse(w, http.StatusCreated, CreateUserResponse{ID: id})
}

func writeResponse(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(data); err != nil {
		log.Printf("encode: %v", err)
	}
}
