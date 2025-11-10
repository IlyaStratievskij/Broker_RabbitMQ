package broker_service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

func TestErrorsJoin(t *testing.T) {
	e1 := errors.New("first")
	e2 := errors.New("second")

	tests := []struct {
		name string
		e1   error
		e2   error
		want string
	}{
		{"both nil", nil, nil, "<nil>"},
		{"first only", e1, nil, "first"},
		{"second only", nil, e2, "second"},
		{"both non-nil", e1, e2, "first; second"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := errorsJoin(tt.e1, tt.e2)
			if (err == nil && tt.want != "<nil>") || (err != nil && err.Error() != tt.want) {
				t.Fatalf("expected %v, got %v", tt.want, err)
			}
		})
	}
}

func TestAddandDoneTask(t *testing.T) {
	client := &RabbitMQClient{}

	t.Run("nil client safe", func(t *testing.T) {
		var nil_client *RabbitMQClient
		nil_client.AddTask()
		nil_client.DoneTask()
		if !nil_client.IsShuttingDown() {
			t.Fatal("expected true for nil client is IsShuttingDown")
		}
	})

	t.Run("AddTask increment wg when not shutting down", func(t *testing.T) {
		before := getWaitCount(&client.wg)
		client.AddTask()
		after := getWaitCount(&client.wg)
		if after <= before {
			t.Fatal("expected wg counter to increase")
		}
		client.DoneTask()
	})

	t.Run("AddTask does nothing when shuttingDown=true", func(t *testing.T) {
		client.shuttingDown.Store(true)
		before := getWaitCount(&client.wg)
		client.AddTask()
		after := getWaitCount(&client.wg)
		if after != before {
			t.Fatal("expected no change when shuttingDown is true")
		}
		client.shuttingDown.Store(false)
	})
}

func TestShutdown(t *testing.T) {
	t.Run("nil client", func(t *testing.T) {
		var nil_client *RabbitMQClient
		err := nil_client.Shutdown(context.Background())
		if err == nil || err.Error() != "client is nil" {
			t.Fatalf("expected client is nil, got: %v", err)
		}
	})

	t.Run("successful graceful shutdown", func(t *testing.T) {
		client := NewMockRabbitClient()
		client.AddTask()
		go func() {
			time.Sleep(50 * time.Millisecond)
			client.DoneTask()
		}()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		err := client.Shutdown(ctx)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if !client.shuttingDown.Load() {
			t.Fatalf("expected shuttingDown flag set")
		}
	})

	t.Run("timeout during shutdown", func(t *testing.T) {
		client := NewMockRabbitClient()
		client.AddTask() // не завершаем задачу

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		err := client.Shutdown(ctx)
		if err == nil || !contains(err.Error(), "graceful shutdown timed out") {
			t.Fatalf("expected timeout error, got %v", err)
		}
	})
}

func TestShutdown_ErrorJoinBranches(t *testing.T) {
	t.Run("else_branch — only Close() returns error", func(t *testing.T) {
		client := &RabbitMQClient{
			CloseFunc: func() error { return fmt.Errorf("close fail") },
		}

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		err := client.Shutdown(ctx)
		if err == nil || err.Error() != "close fail" {
			t.Fatalf("expected close fail, got %v", err)
		}
	})

	t.Run("if_branch — context times out, then Close() returns error", func(t *testing.T) {
		client := &RabbitMQClient{
			CloseFunc: func() error { return fmt.Errorf("close fail") },
		}

		// Контекст истекает мгновенно, чтобы сработала ветка timeout
		ctx, cancel := context.WithTimeout(context.Background(), 0)
		defer cancel()

		err := client.Shutdown(ctx)
		if err == nil {
			t.Fatal("expected combined close fail error, got nil")
		}

		expected1 := "graceful shutdown timed out or cancelled"
		expected2 := "close fail"
		if !strings.Contains(err.Error(), expected1) || !strings.Contains(err.Error(), expected2) {
			t.Fatalf("expected combined close fail error, got: %v", err)
		}
	})
}

// mock client с минимальными зависимостями
type mockRabbitClient struct {
	RabbitMQClient
	CloseErr error
}

func (m *mockRabbitClient) Close() error { return m.CloseErr }

func NewMockRabbitClient() *mockRabbitClient {
	c := &mockRabbitClient{}
	c.shutdownCancel = func() {}
	c.shuttingDown = atomic.Bool{}
	c.wg = sync.WaitGroup{}
	return c
}

func getWaitCount(wg *sync.WaitGroup) int {
	ptr := (*int64)(unsafe.Pointer(wg))
	return int(atomic.LoadInt64(ptr))
}

func contains(s, sub string) bool {
	return strings.Contains(s, sub)
}
