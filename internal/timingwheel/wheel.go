package timingwheel

import (
	"errors"
	"sync"
	"time"
)

const (
	// Wheel configuration
	SecondSlots = 60 // Level 0: 60 slots, 1 second each
	MinuteSlots = 60 // Level 1: 60 slots, 1 minute each
	HourSlots   = 24 // Level 2: 24 slots, 1 hour each
	DaySlots    = 7  // Level 3: 7 slots, 1 day each

	// Time intervals in seconds
	SecondInterval = 1
	MinuteInterval = 60
	HourInterval   = 3600
	DayInterval    = 86400

	// Maximum delay supported (7 days - 1 second)
	MaxDelaySeconds = 7*DayInterval - 1 // 604799 seconds
)

var (
	ErrDelayTooLong  = errors.New("delay exceeds maximum supported duration (7 days)")
	ErrDelayNegative = errors.New("delay must be positive")
	ErrWheelStopped  = errors.New("timing wheel has been stopped")
)

// Level represents a single level in the hierarchical timing wheel.
type Level struct {
	slots      []*Slot // Array of slots
	slotCount  int     // Number of slots in this level
	interval   int64   // Time interval per slot (in seconds)
	currentPos int     // Current position (0 to slotCount-1)
}

// TimingWheel implements a hierarchical timing wheel with 4 levels.
type TimingWheel struct {
	mu          sync.RWMutex
	levels      [4]*Level                // 4 levels: second, minute, hour, day
	taskIndex   map[string]*taskLocation // taskID -> location for O(1) removal
	currentTick int64                    // Current tick count since start (in seconds)
	stopped     bool
}

// taskLocation stores where a task is located in the wheel.
type taskLocation struct {
	level int
	slot  int
}

// New creates a new hierarchical timing wheel.
func New() *TimingWheel {
	tw := &TimingWheel{
		taskIndex:   make(map[string]*taskLocation),
		currentTick: 0,
	}

	// Initialize levels
	tw.levels[0] = &Level{
		slots:     make([]*Slot, SecondSlots),
		slotCount: SecondSlots,
		interval:  SecondInterval,
	}
	tw.levels[1] = &Level{
		slots:     make([]*Slot, MinuteSlots),
		slotCount: MinuteSlots,
		interval:  MinuteInterval,
	}
	tw.levels[2] = &Level{
		slots:     make([]*Slot, HourSlots),
		slotCount: HourSlots,
		interval:  HourInterval,
	}
	tw.levels[3] = &Level{
		slots:     make([]*Slot, DaySlots),
		slotCount: DaySlots,
		interval:  DayInterval,
	}

	// Initialize all slots
	for _, level := range tw.levels {
		for i := range level.slots {
			level.slots[i] = NewSlot()
		}
	}

	return tw
}

// AddTask adds a task to the timing wheel with the given delay in seconds.
func (tw *TimingWheel) AddTask(taskID string, delaySeconds int64) error {
	if delaySeconds < 0 {
		return ErrDelayNegative
	}
	if delaySeconds > MaxDelaySeconds {
		return ErrDelayTooLong
	}

	tw.mu.Lock()
	defer tw.mu.Unlock()

	if tw.stopped {
		return ErrWheelStopped
	}

	fireAtTick := tw.currentTick + delaySeconds
	task := NewTask(taskID, fireAtTick)

	level, slot := tw.calculatePosition(delaySeconds)
	tw.levels[level].slots[slot].Add(task)
	tw.taskIndex[taskID] = &taskLocation{level: level, slot: slot}

	return nil
}

// AddTaskAt adds a task to be delivered at a specific Unix timestamp.
func (tw *TimingWheel) AddTaskAt(taskID string, deliverTime int64) error {
	now := time.Now().Unix()
	delay := deliverTime - now
	if delay < 0 {
		delay = 0 // Execute immediately
	}
	return tw.AddTask(taskID, delay)
}

// RemoveTask removes a task from the timing wheel.
func (tw *TimingWheel) RemoveTask(taskID string) error {
	tw.mu.Lock()
	defer tw.mu.Unlock()

	loc, exists := tw.taskIndex[taskID]
	if !exists {
		return nil // Task not found, consider it removed
	}

	tw.levels[loc.level].slots[loc.slot].Remove(taskID)
	delete(tw.taskIndex, taskID)
	return nil
}

// Tick advances the timing wheel by one second.
// Returns the IDs of tasks that should be executed.
func (tw *TimingWheel) Tick() []string {
	tw.mu.Lock()
	defer tw.mu.Unlock()

	if tw.stopped {
		return nil
	}

	tw.currentTick++
	var firedTaskIDs []string

	// Advance second wheel
	level0 := tw.levels[0]
	level0.currentPos = (level0.currentPos + 1) % level0.slotCount

	// Get tasks from current second slot
	tasks := level0.slots[level0.currentPos].GetAll()
	for _, task := range tasks {
		firedTaskIDs = append(firedTaskIDs, task.ID)
		delete(tw.taskIndex, task.ID)
	}

	// Check if we need to cascade from higher levels
	if level0.currentPos == 0 {
		tw.cascade(1) // Cascade from minute wheel

		level1 := tw.levels[1]
		if level1.currentPos == 0 {
			tw.cascade(2) // Cascade from hour wheel

			level2 := tw.levels[2]
			if level2.currentPos == 0 {
				tw.cascade(3) // Cascade from day wheel
			}
		}
	}

	return firedTaskIDs
}

// cascade moves tasks from a higher level to lower levels.
func (tw *TimingWheel) cascade(fromLevel int) {
	if fromLevel < 1 || fromLevel > 3 {
		return
	}

	level := tw.levels[fromLevel]
	level.currentPos = (level.currentPos + 1) % level.slotCount

	// Get all tasks from the current slot of this level
	tasks := level.slots[level.currentPos].GetAll()

	for _, task := range tasks {
		// Recalculate remaining delay based on tick count
		remaining := task.FireAtTick - tw.currentTick
		if remaining <= 0 {
			// Task should fire immediately - put in current second slot
			tw.levels[0].slots[tw.levels[0].currentPos].Add(task)
			tw.taskIndex[task.ID] = &taskLocation{level: 0, slot: tw.levels[0].currentPos}
		} else {
			// Re-add to appropriate level
			newLevel, newSlot := tw.calculatePosition(remaining)
			tw.levels[newLevel].slots[newSlot].Add(task)
			tw.taskIndex[task.ID] = &taskLocation{level: newLevel, slot: newSlot}
		}
	}
}

// calculatePosition determines which level and slot a task should be placed in.
func (tw *TimingWheel) calculatePosition(delaySeconds int64) (level int, slot int) {
	if delaySeconds <= 0 {
		// Fire immediately on next tick
		return 0, (tw.levels[0].currentPos + 1) % SecondSlots
	}

	// Level 0: Seconds (0-59 seconds)
	if delaySeconds < MinuteInterval {
		offset := int(delaySeconds / SecondInterval)
		slot = (tw.levels[0].currentPos + offset) % SecondSlots
		return 0, slot
	}

	// Level 1: Minutes (1-59 minutes)
	if delaySeconds < HourInterval {
		offset := int(delaySeconds / MinuteInterval)
		slot = (tw.levels[1].currentPos + offset) % MinuteSlots
		return 1, slot
	}

	// Level 2: Hours (1-23 hours)
	if delaySeconds < DayInterval {
		offset := int(delaySeconds / HourInterval)
		slot = (tw.levels[2].currentPos + offset) % HourSlots
		return 2, slot
	}

	// Level 3: Days (1-6 days)
	offset := int(delaySeconds / DayInterval)
	if offset >= DaySlots {
		offset = DaySlots - 1
	}
	slot = (tw.levels[3].currentPos + offset) % DaySlots
	return 3, slot
}

// Stop stops the timing wheel.
func (tw *TimingWheel) Stop() {
	tw.mu.Lock()
	defer tw.mu.Unlock()
	tw.stopped = true
}

// IsStopped returns whether the wheel is stopped.
func (tw *TimingWheel) IsStopped() bool {
	tw.mu.RLock()
	defer tw.mu.RUnlock()
	return tw.stopped
}

// TaskCount returns the total number of tasks in the wheel.
func (tw *TimingWheel) TaskCount() int {
	tw.mu.RLock()
	defer tw.mu.RUnlock()
	return len(tw.taskIndex)
}

// GetPendingTasks returns all pending task IDs (for debugging/monitoring).
func (tw *TimingWheel) GetPendingTasks() []string {
	tw.mu.RLock()
	defer tw.mu.RUnlock()

	tasks := make([]string, 0, len(tw.taskIndex))
	for taskID := range tw.taskIndex {
		tasks = append(tasks, taskID)
	}
	return tasks
}
