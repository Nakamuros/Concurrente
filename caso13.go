// HTTP 2: CRUD en memoria con sync.RWMutex

// Idea: GET usa RLock, así varias lecturas pueden ir
// en paralelo. POST, PUT y DELETE usan Lock, que es
// exclusivo. Las rutas "GET /api/users/{id}"
// con r.PathValue requieren Go 1.22 o superior.

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync"
)

type User struct {
	ID    int    `json:"id"`
	Name  string `json:"name"`
	Email string `json:"email"`
}

type Store struct {
	mu     sync.RWMutex
	users  map[int]User
	nextID int
}

var store = &Store{users: make(map[int]User), nextID: 1}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func getID(r *http.Request) (int, error) {
	return strconv.Atoi(r.PathValue("id"))
}

// GET /api/users  -> lista (solo lectura: RLock)
func listUsers(w http.ResponseWriter, r *http.Request) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	lista := make([]User, 0, len(store.users))
	for _, u := range store.users {
		lista = append(lista, u)
	}
	writeJSON(w, http.StatusOK, lista)
}

// GET /api/users/{id}
func getUser(w http.ResponseWriter, r *http.Request) {
	id, err := getID(r)
	if err != nil {
		http.Error(w, "id invalido", http.StatusBadRequest)
		return
	}
	store.mu.RLock()
	u, ok := store.users[id]
	store.mu.RUnlock()
	if !ok {
		http.Error(w, "no encontrado", http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, u)
}

// POST /api/users  (escritura: Lock)
func createUser(w http.ResponseWriter, r *http.Request) {
	var u User
	if err := json.NewDecoder(r.Body).Decode(&u); err != nil {
		http.Error(w, "JSON invalido", http.StatusBadRequest)
		return
	}
	store.mu.Lock()
	u.ID = store.nextID
	store.nextID++
	store.users[u.ID] = u
	store.mu.Unlock()
	writeJSON(w, http.StatusCreated, u)
}

// PUT /api/users/{id}
func updateUser(w http.ResponseWriter, r *http.Request) {
	id, err := getID(r)
	if err != nil {
		http.Error(w, "id invalido", http.StatusBadRequest)
		return
	}
	var u User
	if err := json.NewDecoder(r.Body).Decode(&u); err != nil {
		http.Error(w, "JSON invalido", http.StatusBadRequest)
		return
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if _, ok := store.users[id]; !ok {
		http.Error(w, "no encontrado", http.StatusNotFound)
		return
	}
	u.ID = id
	store.users[id] = u
	writeJSON(w, http.StatusOK, u)
}

// DELETE /api/users/{id}
func deleteUser(w http.ResponseWriter, r *http.Request) {
	id, err := getID(r)
	if err != nil {
		http.Error(w, "id invalido", http.StatusBadRequest)
		return
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if _, ok := store.users[id]; !ok {
		http.Error(w, "no encontrado", http.StatusNotFound)
		return
	}
	delete(store.users, id)
	w.WriteHeader(http.StatusNoContent)
}

func main() {
	mux := http.NewServeMux()
	// Patrones con metodo y {id}: requieren Go 1.22 o superior
	mux.HandleFunc("GET /api/users", listUsers)
	mux.HandleFunc("POST /api/users", createUser)
	mux.HandleFunc("GET /api/users/{id}", getUser)
	mux.HandleFunc("PUT /api/users/{id}", updateUser)
	mux.HandleFunc("DELETE /api/users/{id}", deleteUser)
	fmt.Println("API CRUD en http://localhost:8080/api/users")
	if err := http.ListenAndServe(":8080", mux); err != nil {
		panic(err)
	}
}

/*
# Terminal 1
go run -race caso13.go
# Terminal 2 (cliente con Invoke-RestMethod)
$u = "http://localhost:8080/api/users"
Invoke-RestMethod -Method Post -Uri $u -ContentType "application/json" -Body '{"name":"Ana","email":"ana@x.com"}'
Invoke-RestMethod -Uri $u
Invoke-RestMethod -Uri "$u/1"
Invoke-RestMethod -Method Put -Uri "$u/1" -ContentType "application/json" -Body '{"name":"Ana M","email":"a@x.com"}'
Invoke-RestMethod -Method Delete -Uri "$u/1"
*/
