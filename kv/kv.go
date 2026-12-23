package kv

import (
	"encoding/json"
	"fmt"

	"raft/raft"
)

// Операции команды.
const (
	OpSet = "set"
	OpGet = "get"
)

// Command — команда, которую клиентский API кладет в журнал Raft.
type Command struct {
	Op    string          `json:"op"`
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

// Read — результат get: значение и признак, что ключ есть. Сохраненный null — это Found.
type Read struct {
	Value json.RawMessage
	Found bool
}

// Store — хранилище. Значения лежат как JSON без разбора и возвращаются клиенту в том же виде.
type Store struct {
	data map[string]json.RawMessage
}

// NewStore создает пустое хранилище.
func NewStore() *Store {
	return &Store{data: map[string]json.RawMessage{}}
}

// Apply применяет закоммиченную команду и возвращает результат клиенту.
func (s *Store) Apply(e raft.Entry) any {
	var cmd Command

	if err := json.Unmarshal(e.Command, &cmd); err != nil {
		return fmt.Errorf("разбор команды: %w", err)
	}

	switch cmd.Op {
	case OpSet:
		s.data[cmd.Key] = cmd.Value
	case OpGet:
		value, found := s.data[cmd.Key]

		return Read{Value: value, Found: found}
	}

	return nil
}
