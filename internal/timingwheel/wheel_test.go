package timingwheel

import (
	"testing"
	"time"
)

func TestTimingWheelBasic(t *testing.T) {
	tw := New()
	defer tw.Stop()

	// Add a task with 2 second delay
	err := tw.AddTask("task1", 2)
	if err != nil {
		t.Fatalf("Failed to add task: %v", err)
	}

	// Verify task is in the wheel
	if tw.TaskCount() != 1 {
		t.Errorf("Expected 1 task, got %d", tw.TaskCount())
	}

	// Tick once - task should not fire yet
	fired := tw.Tick()
	if len(fired) != 0 {
		t.Errorf("Expected no fired tasks on first tick, got %d", len(fired))
	}

	// Tick again - task should fire now (2 seconds passed)
	fired = tw.Tick()
	if len(fired) != 1 || fired[0] != "task1" {
		t.Errorf("Expected task1 to fire, got %v", fired)
	}

	// Task should be removed
	if tw.TaskCount() != 0 {
		t.Errorf("Expected 0 tasks after firing, got %d", tw.TaskCount())
	}
}

func TestTimingWheelRemoveTask(t *testing.T) {
	tw := New()
	defer tw.Stop()

	// Add and remove a task
	err := tw.AddTask("task1", 5)
	if err != nil {
		t.Fatalf("Failed to add task: %v", err)
	}

	err = tw.RemoveTask("task1")
	if err != nil {
		t.Fatalf("Failed to remove task: %v", err)
	}

	if tw.TaskCount() != 0 {
		t.Errorf("Expected 0 tasks after removal, got %d", tw.TaskCount())
	}
}

func TestTimingWheelMaxDelay(t *testing.T) {
	tw := New()
	defer tw.Stop()

	// Test max delay
	err := tw.AddTask("task1", MaxDelaySeconds)
	if err != nil {
		t.Fatalf("Failed to add task with max delay: %v", err)
	}

	// Test exceeding max delay
	err = tw.AddTask("task2", MaxDelaySeconds+1)
	if err != ErrDelayTooLong {
		t.Errorf("Expected ErrDelayTooLong, got %v", err)
	}
}

func TestTimingWheelNegativeDelay(t *testing.T) {
	tw := New()
	defer tw.Stop()

	err := tw.AddTask("task1", -1)
	if err != ErrDelayNegative {
		t.Errorf("Expected ErrDelayNegative, got %v", err)
	}
}

func TestTimingWheelCascading(t *testing.T) {
	tw := New()
	defer tw.Stop()

	// Add a task with 61 second delay (goes to minute wheel)
	err := tw.AddTask("task1", 61)
	if err != nil {
		t.Fatalf("Failed to add task: %v", err)
	}

	// Tick 60 times - cascade should happen
	for i := 0; i < 60; i++ {
		tw.Tick()
	}

	// Task should cascade down but not fire yet
	if tw.TaskCount() != 1 {
		t.Errorf("Expected 1 task after cascade, got %d", tw.TaskCount())
	}

	// One more tick should fire the task
	fired := tw.Tick()
	if len(fired) != 1 || fired[0] != "task1" {
		t.Errorf("Expected task1 to fire after cascade, got %v", fired)
	}
}

func TestTimingWheelImmediateExecution(t *testing.T) {
	tw := New()
	defer tw.Stop()

	// Add a task with 0 delay
	err := tw.AddTask("task1", 0)
	if err != nil {
		t.Fatalf("Failed to add task: %v", err)
	}

	// Should fire on next tick
	fired := tw.Tick()
	if len(fired) != 1 || fired[0] != "task1" {
		t.Errorf("Expected task1 to fire immediately, got %v", fired)
	}
}

func TestTimingWheelMultipleTasks(t *testing.T) {
	tw := New()
	defer tw.Stop()

	// Add multiple tasks with same delay
	for i := 0; i < 5; i++ {
		err := tw.AddTask(string(rune('a'+i)), 1)
		if err != nil {
			t.Fatalf("Failed to add task: %v", err)
		}
	}

	if tw.TaskCount() != 5 {
		t.Errorf("Expected 5 tasks, got %d", tw.TaskCount())
	}

	// All should fire on next tick
	fired := tw.Tick()
	if len(fired) != 5 {
		t.Errorf("Expected 5 fired tasks, got %d", len(fired))
	}
}

func TestTimingWheelStop(t *testing.T) {
	tw := New()

	err := tw.AddTask("task1", 1)
	if err != nil {
		t.Fatalf("Failed to add task: %v", err)
	}

	tw.Stop()

	// Should not be able to add tasks after stop
	err = tw.AddTask("task2", 1)
	if err != ErrWheelStopped {
		t.Errorf("Expected ErrWheelStopped, got %v", err)
	}

	// Tick should return nil after stop
	fired := tw.Tick()
	if fired != nil {
		t.Errorf("Expected nil from Tick after stop, got %v", fired)
	}
}

func TestCalculatePosition(t *testing.T) {
	tw := New()
	defer tw.Stop()

	tests := []struct {
		delay         int64
		expectedLevel int
	}{
		{0, 0},               // immediate
		{30, 0},              // seconds
		{59, 0},              // seconds boundary
		{60, 1},              // minutes
		{120, 1},             // 2 minutes
		{3599, 1},            // minutes boundary
		{3600, 2},            // hours
		{7200, 2},            // 2 hours
		{86399, 2},           // hours boundary
		{86400, 3},           // days
		{172800, 3},          // 2 days
		{MaxDelaySeconds, 3}, // max delay
	}

	for _, tt := range tests {
		level, _ := tw.calculatePosition(tt.delay)
		if level != tt.expectedLevel {
			t.Errorf("delay=%d: expected level %d, got %d", tt.delay, tt.expectedLevel, level)
		}
	}
}

func BenchmarkAddTask(b *testing.B) {
	tw := New()
	defer tw.Stop()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tw.AddTask(string(rune(i)), int64(i%MaxDelaySeconds))
	}
}

func BenchmarkTick(b *testing.B) {
	tw := New()
	defer tw.Stop()

	// Pre-populate with tasks
	for i := 0; i < 1000; i++ {
		tw.AddTask(string(rune(i)), int64(i%60))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tw.Tick()
	}
}

// Helper to simulate time passing
func simulateTime(tw *TimingWheel, seconds int) []string {
	var allFired []string
	for i := 0; i < seconds; i++ {
		fired := tw.Tick()
		allFired = append(allFired, fired...)
		time.Sleep(time.Millisecond) // Small delay to prevent tight loop
	}
	return allFired
}
