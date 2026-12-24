package support

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestOpenAICompatibleProviderToolCalling(t *testing.T) {
	var calls atomic.Int32
	mockLLM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-key" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		n := calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			// Model requests tool with a hallucinated order_id; ExecTool must still enforce the real order_id.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"model": "gpt-4o-mini-test",
				"choices": []map[string]any{{
					"message": map[string]any{
						"role": "assistant",
						"tool_calls": []map[string]any{{
							"id":   "call_1",
							"type": "function",
							"function": map[string]any{
								"name":      ToolGetDispatchTimeline,
								"arguments": `{"order_id":"hallucinated-id"}`,
							},
						}},
					},
				}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model": "gpt-4o-mini-test",
			"choices": []map[string]any{{
				"message": map[string]any{
					"role":    "assistant",
					"content": "Your order is delayed due to KITCHEN_DELAY.",
				},
			}},
		})
	}))
	defer mockLLM.Close()

	provider := NewOpenAICompatibleProvider("test-key", mockLLM.URL, "gpt-4o-mini-test")
	var executedTool string
	resp, err := provider.Answer(context.Background(), LLMRequest{
		OrderID:  "real-order-id",
		Question: "Why is my order late?",
		Tools:    ToolDefinitions(),
		ExecTool: func(ctx context.Context, toolName string) (string, error) {
			executedTool = toolName
			return `{"primary_reason":"KITCHEN_DELAY"}`, nil
		},
	})
	if err != nil {
		t.Fatalf("Answer failed: %v", err)
	}
	if executedTool != ToolGetDispatchTimeline {
		t.Fatalf("executedTool = %q, want %q", executedTool, ToolGetDispatchTimeline)
	}
	if len(resp.ToolCallsUsed) != 1 || resp.ToolCallsUsed[0] != ToolGetDispatchTimeline {
		t.Fatalf("unexpected ToolCallsUsed: %+v", resp.ToolCallsUsed)
	}
	if !strings.Contains(resp.Answer, "KITCHEN_DELAY") || resp.ModelUsed != "gpt-4o-mini-test" {
		t.Fatalf("unexpected LLMResponse: %+v", resp)
	}
}

func TestOpenAICompatibleProviderMaxTurnsCap(t *testing.T) {
	var calls atomic.Int32
	mockLLM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model": "loop-model",
			"choices": []map[string]any{{
				"message": map[string]any{
					"role": "assistant",
					"tool_calls": []map[string]any{{
						"id":       "call_loop",
						"type":     "function",
						"function": map[string]any{"name": ToolGetOrderStatus, "arguments": "{}"},
					}},
				},
			}},
		})
	}))
	defer mockLLM.Close()

	provider := NewOpenAICompatibleProvider("test-key", mockLLM.URL, "loop-model")
	_, err := provider.Answer(context.Background(), LLMRequest{
		OrderID:  "ord-1",
		Question: "loop",
		Tools:    ToolDefinitions(),
		ExecTool: func(ctx context.Context, toolName string) (string, error) { return `{}`, nil },
	})
	if err == nil || !strings.Contains(err.Error(), "maximum tool-calling turns") {
		t.Fatalf("expected max-turns error, got %v", err)
	}
	if calls.Load() != maxToolTurns {
		t.Fatalf("calls = %d, want %d", calls.Load(), maxToolTurns)
	}
}
