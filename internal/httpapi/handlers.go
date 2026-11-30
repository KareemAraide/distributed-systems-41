// Package httpapi serves the 41 REST API through GameService RPCs.
// Handlers translate requests and collect complete responses without holding game state.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	pb "github.com/KareemAraide/distributed-systems-41/gen/game/v1"
	"github.com/KareemAraide/distributed-systems-41/gen/rest"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Handlers struct{ Game pb.GameServiceClient }

var _ rest.StrictServerInterface = (*Handlers)(nil)

func NewHTTPHandler(game pb.GameServiceClient, mux *http.ServeMux) http.Handler {
	strict := rest.NewStrictHandlerWithOptions(&Handlers{Game: game}, []rest.StrictMiddlewareFunc{rpcDeadline}, rest.StrictHTTPServerOptions{
		RequestErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) { writeProblem(w, 400, err.Error()) },
		ResponseErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
			writeProblem(w, httpStatusFromGRPC(err), errorMessage(err))
		},
	})
	next := rest.HandlerWithOptions(strict, rest.StdHTTPServerOptions{BaseURL: "/v1", BaseRouter: mux,
		ErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) { writeProblem(w, 400, err.Error()) },
	})
	return validateAPI(next)
}

func rpcDeadline(next rest.StrictHandlerFunc, operationID string) rest.StrictHandlerFunc {
	return func(ctx context.Context, w http.ResponseWriter, r *http.Request, request any) (any, error) {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return next(ctx, w, r, request)
	}
}

func (h *Handlers) CreateGame(ctx context.Context, r rest.CreateGameRequestObject) (rest.CreateGameResponseObject, error) {
	out, err := h.Game.CreateGame(ctx, &pb.CreateGameRequest{Name: r.Body.Name})
	if err != nil {
		return nil, err
	}
	body, err := gameResponseFromProto(out.GetGame(), out.GetNodeId())
	return rest.CreateGame201JSONResponse(body), err
}

func (h *Handlers) GetGame(ctx context.Context, r rest.GetGameRequestObject) (rest.GetGameResponseObject, error) {
	out, err := h.readGames(ctx, []string{r.GameId}, r.Params.Fields)
	if err != nil {
		return nil, err
	}
	return rest.GetGame200JSONResponse(rest.GameReadResponse{Game: out.Games[0], NodeId: out.NodeId}), nil
}

func (h *Handlers) GetGames(ctx context.Context, r rest.GetGamesRequestObject) (rest.GetGamesResponseObject, error) {
	out, err := h.readGames(ctx, r.Params.Ids, r.Params.Fields)
	return rest.GetGames200JSONResponse(out), err
}

func (h *Handlers) readGames(ctx context.Context, ids []string, fields *rest.Fields) (rest.GamesResponse, error) {
	out := rest.GamesResponse{Games: []rest.GameView{}}
	mask, err := maskFromFields(fields)
	if err != nil {
		return out, err
	}
	stream, err := h.Game.GetGames(ctx, &pb.GetGamesRequest{GameIds: ids, ReadMask: mask})
	if err != nil {
		return out, err
	}
	fin := false
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			if !fin {
				return out, status.Error(codes.Unavailable, "game stream ended without fin")
			}
			break
		}
		if err != nil {
			return out, err
		}
		if fin {
			return out, status.Error(codes.Internal, "message after fin")
		}
		if msg.GetNodeId() == "" {
			return out, status.Error(codes.Internal, "game stream has no node ID")
		}
		if out.NodeId == "" {
			out.NodeId = msg.NodeId
		} else if out.NodeId != msg.NodeId {
			return out, status.Error(codes.Internal, "mixed node IDs")
		}
		if msg.GetFin() {
			if msg.GetGame() != nil {
				return out, status.Error(codes.Internal, "expected a fin-only game message")
			}
			fin = true
			continue
		}
		i := len(out.Games)
		if msg.GetGame() == nil || i >= len(ids) || msg.Game.Id != ids[i] {
			return out, status.Error(codes.Internal, "game stream does not match requested IDs")
		}
		view, err := viewFromProto(msg.Game, mask)
		if err != nil {
			return out, err
		}
		out.Games = append(out.Games, view)
	}
	if len(out.Games) != len(ids) || len(ids) == 0 {
		return out, status.Error(codes.Internal, "game stream is incomplete")
	}
	return out, nil
}

func (h *Handlers) apply(ctx context.Context, actions []*pb.GameAction) (rest.BatchResponse, error) {
	out, err := h.Game.ApplyActions(ctx, &pb.ApplyActionsRequest{Actions: actions})
	if err != nil {
		return rest.BatchResponse{}, err
	}
	if out.GetNodeId() == "" || len(out.GetGames()) != len(actions) {
		return rest.BatchResponse{}, status.Error(codes.Internal, "action reply is incomplete")
	}
	body := rest.BatchResponse{Games: []rest.Game{}, NodeId: out.NodeId}
	for i, g := range out.Games {
		if g.GetId() != actions[i].GameId {
			return body, status.Error(codes.Internal, "action reply has the wrong game")
		}
		converted, err := gameResponseFromProto(g, out.NodeId)
		if err != nil {
			return body, err
		}
		body.Games = append(body.Games, converted.Game)
	}
	return body, nil
}

func single(body rest.BatchResponse) rest.GameResponse {
	return rest.GameResponse{Game: body.Games[0], NodeId: body.NodeId}
}

func (h *Handlers) JoinGame(ctx context.Context, r rest.JoinGameRequestObject) (rest.JoinGameResponseObject, error) {
	out, err := h.apply(ctx, []*pb.GameAction{{GameId: r.GameId, Action: &pb.GameAction_Join{Join: &pb.JoinAction{Name: r.Body.Name, Seat: int32(r.Body.Seat)}}}})
	if err != nil {
		return nil, err
	}
	return rest.JoinGame201JSONResponse(single(out)), nil
}

func (h *Handlers) StartDeal(ctx context.Context, r rest.StartDealRequestObject) (rest.StartDealResponseObject, error) {
	out, err := h.apply(ctx, []*pb.GameAction{{GameId: r.GameId, Action: &pb.GameAction_StartDeal{StartDeal: &pb.StartDealAction{PlayerId: r.Body.PlayerId}}}})
	if err != nil {
		return nil, err
	}
	return rest.StartDeal201JSONResponse(single(out)), nil
}

func (h *Handlers) PlaceBid(ctx context.Context, r rest.PlaceBidRequestObject) (rest.PlaceBidResponseObject, error) {
	out, err := h.apply(ctx, []*pb.GameAction{{GameId: r.GameId, Action: &pb.GameAction_Bid{Bid: &pb.BidAction{PlayerId: r.Body.PlayerId, DealNumber: r.DealNumber, Amount: int32(r.Body.Amount)}}}})
	if err != nil {
		return nil, err
	}
	return rest.PlaceBid201JSONResponse(single(out)), nil
}

func (h *Handlers) PlayCard(ctx context.Context, r rest.PlayCardRequestObject) (rest.PlayCardResponseObject, error) {
	out, err := h.apply(ctx, []*pb.GameAction{{GameId: r.GameId, Action: &pb.GameAction_Play{Play: &pb.PlayAction{PlayerId: r.Body.PlayerId, DealNumber: r.DealNumber, Card: r.Body.Card}}}})
	if err != nil {
		return nil, err
	}
	return rest.PlayCard201JSONResponse(single(out)), nil
}

func (h *Handlers) ApplyBatch(ctx context.Context, r rest.ApplyBatchRequestObject) (rest.ApplyBatchResponseObject, error) {
	actions := make([]*pb.GameAction, 0, len(r.Body.Actions))
	for _, a := range r.Body.Actions {
		action, err := actionFromREST(a)
		if err != nil {
			return nil, err
		}
		actions = append(actions, action)
	}
	out, err := h.apply(ctx, actions)
	return rest.ApplyBatch200JSONResponse(out), err
}

func (h *Handlers) GetHand(ctx context.Context, r rest.GetHandRequestObject) (rest.GetHandResponseObject, error) {
	stream, err := h.Game.GetHand(ctx, &pb.GetHandRequest{GameId: r.GameId, PlayerId: r.PlayerId})
	if err != nil {
		return nil, err
	}
	out := rest.HandResponse{Cards: []rest.Card{}}
	info, fin := false, false
	seen := map[string]bool{}
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			if !fin {
				return nil, status.Error(codes.Unavailable, "hand stream ended without fin")
			}
			break
		}
		if err != nil {
			return nil, err
		}
		if fin {
			return nil, status.Error(codes.Internal, "message after fin")
		}
		if msg.GetFin() {
			if msg.GetItem() != nil || !info {
				return nil, status.Error(codes.Internal, "invalid hand fin")
			}
			fin = true
			continue
		}
		switch item := msg.GetItem().(type) {
		case *pb.GetHandResponse_Info:
			if info || item.Info.GetGameId() != r.GameId || item.Info.GetPlayerId() != r.PlayerId || item.Info.GetDealNumber() < 1 || item.Info.GetNodeId() == "" {
				return nil, status.Error(codes.Internal, "invalid hand metadata")
			}
			out.GameId, out.PlayerId, out.DealNumber, out.NodeId = item.Info.GameId, item.Info.PlayerId, item.Info.DealNumber, item.Info.NodeId
			info = true
		case *pb.GetHandResponse_Card:
			if !info || !validWireCard(item.Card) || seen[item.Card] || len(out.Cards) >= 13 {
				return nil, status.Error(codes.Internal, "invalid hand card")
			}
			seen[item.Card] = true
			out.Cards = append(out.Cards, item.Card)
		default:
			return nil, status.Error(codes.Internal, "empty hand message")
		}
	}
	return rest.GetHand200JSONResponse(out), nil
}

func httpStatusFromGRPC(err error) int {
	switch status.Code(err) {
	case codes.InvalidArgument:
		return 400
	case codes.NotFound:
		return 404
	case codes.AlreadyExists:
		return 409
	case codes.FailedPrecondition:
		return 412
	case codes.Unavailable, codes.ResourceExhausted:
		return 503
	case codes.DeadlineExceeded:
		return 504
	default:
		if errors.Is(err, context.DeadlineExceeded) {
			return 504
		}
		return 500
	}
}

func errorMessage(err error) string {
	if st, ok := status.FromError(err); ok {
		return st.Message()
	}
	return err.Error()
}

func writeProblem(w http.ResponseWriter, code int, message string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(rest.Problem{Title: http.StatusText(code), Status: int32(code), Detail: &message})
}
