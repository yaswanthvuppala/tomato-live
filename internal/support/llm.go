package support

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	DefaultLLMBaseURL = "https://api.openai.com/v1/chat/completions"
	DefaultLLMModel   = "gpt-4o-mini"
	maxToolTurns      = 3
	llmHTTPTimeout    = 10 * time.Second
	fallbackModelName = "fallback-rule-based"
)

// ToolExecutor runs a named read-only tool scoped strictly to the authorized order_id.
type ToolExecutor func(ctx context.Context, toolName string) (string, error)

// LLMRequest carries the customer question, authorized order ID, and tool schemas.
type LLMRequest struct {
	OrderID  string
	Question string
	Tools    []ToolDefinition
	ExecTool ToolExecutor
}

// LLMResponse captures the final answer, exact tools invoked, and model identifier used.
type LLMResponse struct {
	Answer        string
	ToolCallsUsed []string
	ModelUsed     string
}

// LLMProvider abstracts external tool-calling LLMs so tests and offline runs use deterministic fakes/fallbacks.
type LLMProvider interface {
	Answer(ctx context.Context, req LLMRequest) (LLMResponse, error)
}

// OpenAICompatibleProvider calls any OpenAI-compatible /chat/completions endpoint with tool-calling
// capped at maxToolTurns (3) and a strict 10-second HTTP timeout.
type OpenAICompatibleProvider struct {
	apiKey     string
	baseURL    string
	model      string
	httpClient *http.Client
}

// NewOpenAICompatibleProvider constructs a tool-calling LLM client using only stdlib net/http.
func NewOpenAICompatibleProvider(apiKey, baseURL, model string) *OpenAICompatibleProvider {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = DefaultLLMBaseURL
	}
	if strings.TrimSpace(model) == "" {
		model = DefaultLLMModel
	}
	return &OpenAICompatibleProvider{
		apiKey:  apiKey,
		baseURL: baseURL,
		model:   model,
		httpClient: &http.Client{
			Timeout: llmHTTPTimeout,
		},
	}
}

type chatMessage struct {
	Role       string     `json:"role"`
	Content    string     `json:"content,omitempty"`
	ToolCalls  []toolCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
}

type toolCall struct {
	ID       string           `json:"id"`
	Type     string           `json:"type"`
	Function toolCallFunction `json:"function"`
}

type toolCallFunction struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type openAITool struct {
	Type     string         `json:"type"`
	Function ToolDefinition `json:"function"`
}

type chatCompletionReq struct {
	Model    string        `json:"model"`
	Messages []chatMessage `json:"messages"`
	Tools    []openAITool  `json:"tools,omitempty"`
}

type chatCompletionResp struct {
	Choices []struct {
		Message chatMessage `json:"message"`
	} `json:"choices"`
	Model string `json:"model"`
}

// Answer runs up to 3 tool-calling turns against the configured LLM endpoint.
// Tool execution ignores any order_id hallucinated by the model and enforces req.OrderID strictly via req.ExecTool.
func (p *OpenAICompatibleProvider) Answer(ctx context.Context, req LLMRequest) (LLMResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, llmHTTPTimeout)
	defer cancel()

	tools := make([]openAITool, 0, len(req.Tools))
	for _, t := range req.Tools {
		tools = append(tools, openAITool{Type: "function", Function: t})
	}

	messages := []chatMessage{
		{
			Role: "system",
			Content: fmt.Sprintf(
				"You are Tomato Live's read-only food delivery support assistant for order %s. "+
					"Always base your answer strictly on facts returned by the provided tools. "+
					"Never invent statuses, ETAs, amounts, or IDs, and never claim you modified an order.",
				req.OrderID,
			),
		},
		{
			Role:    "user",
			Content: req.Question,
		},
	}

	var toolsUsed []string
	modelUsed := p.model

	for turn := 0; turn < maxToolTurns; turn++ {
		resp, err := p.doCompletion(ctx, chatCompletionReq{
			Model:    p.model,
			Messages: messages,
			Tools:    tools,
		})
		if err != nil {
			return LLMResponse{}, err
		}
		if len(resp.Choices) == 0 {
			return LLMResponse{}, errors.New("llm returned zero choices")
		}
		if resp.Model != "" {
			modelUsed = resp.Model
		}

		msg := resp.Choices[0].Message
		if len(msg.ToolCalls) == 0 {
			answer := strings.TrimSpace(msg.Content)
			if answer == "" {
				return LLMResponse{}, errors.New("llm returned empty answer")
			}
			return LLMResponse{
				Answer:        answer,
				ToolCallsUsed: toolsUsed,
				ModelUsed:     modelUsed,
			}, nil
		}

		messages = append(messages, msg)
		for _, tc := range msg.ToolCalls {
			toolOut, err := req.ExecTool(ctx, tc.Function.Name)
			if err != nil {
				toolOut = fmt.Sprintf(`{"error":%q}`, err.Error())
			} else {
				toolsUsed = append(toolsUsed, tc.Function.Name)
			}
			messages = append(messages, chatMessage{
				Role:       "tool",
				ToolCallID: tc.ID,
				Content:    toolOut,
			})
		}
	}

	return LLMResponse{}, fmt.Errorf("llm exceeded maximum tool-calling turns (%d)", maxToolTurns)
}

func (p *OpenAICompatibleProvider) doCompletion(ctx context.Context, payload chatCompletionReq) (chatCompletionResp, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return chatCompletionResp{}, fmt.Errorf("marshal llm request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, p.baseURL, bytes.NewReader(body))
	if err != nil {
		return chatCompletionResp{}, fmt.Errorf("create llm request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+p.apiKey)

	httpResp, err := p.httpClient.Do(httpReq)
	if err != nil {
		return chatCompletionResp{}, fmt.Errorf("llm request failed: %w", err)
	}
	defer httpResp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(httpResp.Body, 1<<20))
	if err != nil {
		return chatCompletionResp{}, fmt.Errorf("read llm response: %w", err)
	}
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		return chatCompletionResp{}, fmt.Errorf("llm returned HTTP %d", httpResp.StatusCode)
	}

	var parsed chatCompletionResp
	if err := json.Unmarshal(respBytes, &parsed); err != nil {
		return chatCompletionResp{}, fmt.Errorf("decode llm response: %w", err)
	}
	return parsed, nil
}

// buildFallbackAnswer renders a deterministic, strictly grounded response directly from tool outputs
// when LLM_API_KEY is empty (or if the external LLM fails), guaranteeing zero hallucination.
func buildFallbackAnswer(facts GroundedFacts, delay DelayClassification) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Order %s is currently %s (payment: %s, total: %.2f INR).",
		facts.Order.OrderID, facts.Order.Status, facts.Order.PaymentStatus, float64(facts.Order.TotalPaise)/100.0)

	switch delay.PrimaryReason {
	case ReasonOnTime:
		fmt.Fprintf(&b, " Progress is currently on time (offer attempts: %d, expired: %d).", delay.OfferAttempts, delay.ExpiredOffers)
	case ReasonPaymentDelay:
		fmt.Fprintf(&b, " Primary delay reason: PAYMENT_DELAY (payment stage: %ds).", delay.StageDurationsSec["payment"])
	case ReasonRestaurantAcceptDelay:
		fmt.Fprintf(&b, " Primary delay reason: RESTAURANT_ACCEPT_DELAY (waiting %ds for restaurant acceptance).", delay.StageDurationsSec["restaurant_accept"])
	case ReasonKitchenDelay:
		fmt.Fprintf(&b, " Primary delay reason: KITCHEN_DELAY (kitchen prep: %ds).", delay.StageDurationsSec["kitchen"])
	case ReasonNoRiderAvailable:
		fmt.Fprintf(&b, " Primary delay reason: NO_RIDER_AVAILABLE (dispatch wait: %ds, offer attempts: %d, expired offers: %d).",
			delay.StageDurationsSec["dispatch_wait"], delay.OfferAttempts, delay.ExpiredOffers)
	case ReasonPickupDelay:
		fmt.Fprintf(&b, " Primary delay reason: PICKUP_DELAY (rider pickup stage: %ds).", delay.StageDurationsSec["pickup"])
	case ReasonTrafficSlowdown:
		fmt.Fprintf(&b, " Primary delay reason: TRAFFIC_SLOWDOWN (transit stage: %ds).", delay.StageDurationsSec["transit"])
	}

	if facts.RiderLocation.Assigned {
		if facts.RiderLocation.DistanceKm != nil && facts.RiderLocation.ETASeconds != nil {
			fmt.Fprintf(&b, " Rider is %.3f km from the next waypoint with an estimated ETA of %d seconds.",
				*facts.RiderLocation.DistanceKm, *facts.RiderLocation.ETASeconds)
		} else if facts.RiderLocation.Note != "" {
			fmt.Fprintf(&b, " Rider tracking note: %s.", facts.RiderLocation.Note)
		}
	}

	return b.String()
}
