package support

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"tomato-live/internal/httputil"
	"tomato-live/internal/tracking"
)

var (
	ErrValidation = errors.New("validation error")
	ErrNotFound   = errors.New("order not found")
	ErrForbidden  = errors.New("forbidden")
)

// AskRequest is the JSON payload for POST /api/support/ask.
type AskRequest struct {
	OrderID  string `json:"order_id"`
	Question string `json:"question"`
}

// GroundedFacts bundles the exact outputs returned by all 3 read-only tools.
type GroundedFacts struct {
	Order         OrderStatusToolOutput      `json:"order"`
	Timeline      DispatchTimelineToolOutput `json:"timeline"`
	RiderLocation RiderLocationToolOutput    `json:"rider_location"`
}

// AskResponse is returned by POST /api/support/ask.
type AskResponse struct {
	Answer              string              `json:"answer"`
	GroundedFacts       GroundedFacts       `json:"grounded_facts"`
	DelayClassification DelayClassification `json:"delay_classification"`
	ToolCallsUsed       []string            `json:"tool_calls_used"`
	ModelUsed           string              `json:"model_used"`
}

// Service implements M7 read-only, tool-grounded AI support with deterministic fallback.
type Service struct {
	pool        *pgxpool.Pool
	rdb         *redis.Client
	llm         LLMProvider
	avgSpeedKmh float64
	thresholds  DelayThresholds
	now         func() time.Time
}

// NewService constructs a support Service. When llm is nil, FallbackResponder is used.
func NewService(pool *pgxpool.Pool, rdb *redis.Client, llm LLMProvider, avgSpeedKmh float64) *Service {
	if avgSpeedKmh <= 0 {
		avgSpeedKmh = tracking.DefaultAvgSpeedKmh
	}
	return &Service{
		pool:        pool,
		rdb:         rdb,
		llm:         llm,
		avgSpeedKmh: avgSpeedKmh,
		thresholds:  DefaultDelayThresholds(),
		now:         time.Now,
	}
}

// Ask validates input, authorizes order access before any LLM call, collects grounded facts via
// read-only tools, and answers via LLMProvider or the deterministic FallbackResponder.
func (s *Service) Ask(ctx context.Context, requester Requester, req AskRequest) (AskResponse, error) {
	orderID, err := httputil.ValidateUUID(req.OrderID)
	if err != nil {
		return AskResponse{}, fmt.Errorf("%w: invalid order_id", ErrValidation)
	}
	question := strings.TrimSpace(req.Question)
	if question == "" {
		return AskResponse{}, fmt.Errorf("%w: question is required", ErrValidation)
	}

	// Authorize BEFORE calling any LLM so unauthorized users never leak data or burn tokens.
	if err := s.authorizeOrder(ctx, orderID, requester); err != nil {
		return AskResponse{}, err
	}

	orderFact, err := s.GetOrderStatus(ctx, orderID, requester)
	if err != nil {
		return AskResponse{}, err
	}
	timelineFact, err := s.GetDispatchTimeline(ctx, orderID, requester)
	if err != nil {
		return AskResponse{}, err
	}
	riderFact, err := s.GetRiderLiveLocation(ctx, orderID, requester)
	if err != nil {
		return AskResponse{}, err
	}

	facts := GroundedFacts{
		Order:         orderFact,
		Timeline:      timelineFact,
		RiderLocation: riderFact,
	}
	delay := timelineFact.DelayAnalysis

	if s.llm != nil {
		llmResp, err := s.llm.Answer(ctx, LLMRequest{
			OrderID:  orderID,
			Question: question,
			Tools:    ToolDefinitions(),
			ExecTool: func(execCtx context.Context, toolName string) (string, error) {
				// Always force the authorized orderID regardless of model arguments.
				return s.executeTool(execCtx, toolName, orderID, requester)
			},
		})
		if err == nil {
			tools := llmResp.ToolCallsUsed
			if tools == nil {
				tools = []string{}
			}
			return AskResponse{
				Answer:              llmResp.Answer,
				GroundedFacts:       facts,
				DelayClassification: delay,
				ToolCallsUsed:       tools,
				ModelUsed:           llmResp.ModelUsed,
			}, nil
		}
		slog.Warn("llm provider failed, falling back to deterministic grounded responder",
			"order_id", orderID, "error", err)
	}

	return AskResponse{
		Answer:              buildFallbackAnswer(facts, delay),
		GroundedFacts:       facts,
		DelayClassification: delay,
		ToolCallsUsed:       []string{ToolGetOrderStatus, ToolGetDispatchTimeline, ToolGetRiderLiveLocation},
		ModelUsed:           fallbackModelName,
	}, nil
}
