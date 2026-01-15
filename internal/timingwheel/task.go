package timingwheel

// Task represents a scheduled task in the timing wheel.
type Task struct {
	ID         string // Unique task identifier
	FireAtTick int64  // Tick number when task should be executed
}

// NewTask creates a new task with the given ID and fire tick.
func NewTask(id string, fireAtTick int64) *Task {
	return &Task{
		ID:         id,
		FireAtTick: fireAtTick,
	}
}
