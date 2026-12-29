package agent

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"planarian/internal/pb/initpb"
	"planarian/internal/pb/planarianpb"
	"planarian/internal/slots"
)

// Guest serves the agent as a guest service of a Virtax machine: what init
// tells it, and what the operator's planarian asks through the control API.
type Guest struct {
	initpb.UnimplementedGuestServer
	planarianpb.UnimplementedAgentServer
	Agent *Agent
}

// Serve listens on the socket init names, until the context ends.
func (g *Guest) Serve(ctx context.Context, socket string) error {
	if err := os.Remove(socket); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	listener, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	server := grpc.NewServer()
	initpb.RegisterGuestServer(server, g)
	planarianpb.RegisterAgentServer(server, g)
	context.AfterFunc(ctx, server.Stop)
	return server.Serve(listener)
}

// Configure is init's: the config, and which machine this is.
func (g *Guest) Configure(_ context.Context, r *initpb.ConfigureRequest) (*initpb.ConfigureAnswer, error) {
	if err := g.Agent.Configure([]byte(r.Config), r.Machine); err != nil {
		g.Agent.log.Error("not configured", "error", err)
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	return &initpb.ConfigureAnswer{Configured: true}, nil
}

// Hook is init's: something is about to happen to the machine, or has.
func (g *Guest) Hook(_ context.Context, r *initpb.HookRequest) (*initpb.HookAnswer, error) {
	var err error
	switch r.Moment {
	case initpb.Hook_HOOK_BEFORE_CAPTURE:
		err = g.Agent.BeforeCapture()
	case initpb.Hook_HOOK_AFTER_WAKE:
		err = g.Agent.AfterWake()
	}
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &initpb.HookAnswer{Done: true}, nil
}

// CutQuestion asks a shard to hand over what it prepared.
type CutQuestion struct {
	Split string     `json:"split"`
	Child slots.Node `json:"child"`
}

// ForgetQuestion asks a shard to drop a split, and the machine made for it.
type ForgetQuestion struct {
	Split   string `json:"split"`
	Machine string `json:"machine,omitempty"`
}

// Plan is a plan as the operator asks for it and gets it back.
type Plan = plan

// Ask is the operator's.
func (g *Guest) Ask(ctx context.Context, q *planarianpb.Question) (*planarianpb.Answer, error) {
	answer, err := g.answer(ctx, q.Op, q.Body)
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	body, err := json.Marshal(answer)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &planarianpb.Answer{Body: body}, nil
}

func (g *Guest) answer(ctx context.Context, op string, body []byte) (any, error) {
	a := g.Agent
	switch op {
	case "status":
		return a.Status(false), nil
	case "status and reset":
		return a.Status(true), nil
	case "prepare":
		var p plan
		if err := json.Unmarshal(body, &p); err != nil {
			return nil, err
		}
		return a.Prepare(p)
	case "forget":
		var q ForgetQuestion
		if err := json.Unmarshal(body, &q); err != nil {
			return nil, err
		}
		return struct{}{}, a.Forget(q.Split, q.Machine)
	case "cut":
		var q CutQuestion
		if err := json.Unmarshal(body, &q); err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		return a.Cut(ctx, q.Split, q.Child)
	case "reclaim":
		var id string
		if err := json.Unmarshal(body, &id); err != nil {
			return nil, err
		}
		return struct{}{}, a.Reclaim(id)
	case "end":
		if a.mu.Lock(); !a.config.Tests {
			a.mu.Unlock()
			return nil, errors.New("this cluster was not made for tests")
		}
		// It ends as it stands, with the lock held and nothing closed. The few
		// milliseconds are for this answer to get away.
		time.AfterFunc(5*time.Millisecond, func() { os.Exit(9) })
		return os.Getpid(), nil
	case "record":
		var bytes int
		if err := json.Unmarshal(body, &bytes); err != nil {
			return nil, err
		}
		a.recorder.limit(bytes)
		return struct{}{}, nil
	case "perform":
		return struct{}{}, a.Perform()
	case "rehearse":
		var trial Trial
		if err := json.Unmarshal(body, &trial); err != nil {
			return nil, err
		}
		return a.Rehearse(trial)
	}
	return nil, errors.New("no such question: " + op)
}
