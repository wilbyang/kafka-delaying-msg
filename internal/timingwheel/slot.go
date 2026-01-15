package timingwheel

import "sync"

// Slot represents a single slot in the timing wheel.
// Each slot contains a set of task IDs scheduled for that time slot.
type Slot struct {
	mu    sync.RWMutex
	tasks map[string]*Task // taskID -> Task
}

// NewSlot creates a new empty slot.
func NewSlot() *Slot {
	return &Slot{
		tasks: make(map[string]*Task),
	}
}

// Add adds a task to the slot.
func (s *Slot) Add(task *Task) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[task.ID] = task
}

// Remove removes a task from the slot by ID.
func (s *Slot) Remove(taskID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tasks, taskID)
}

// GetAll returns all tasks in the slot and clears the slot.
func (s *Slot) GetAll() []*Task {
	s.mu.Lock()
	defer s.mu.Unlock()

	tasks := make([]*Task, 0, len(s.tasks))
	for _, task := range s.tasks {
		tasks = append(tasks, task)
	}
	s.tasks = make(map[string]*Task)
	return tasks
}

// GetAllWithoutClear returns all tasks in the slot without clearing.
func (s *Slot) GetAllWithoutClear() []*Task {
	s.mu.RLock()
	defer s.mu.RUnlock()

	tasks := make([]*Task, 0, len(s.tasks))
	for _, task := range s.tasks {
		tasks = append(tasks, task)
	}
	return tasks
}

// Count returns the number of tasks in the slot.
func (s *Slot) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.tasks)
}
