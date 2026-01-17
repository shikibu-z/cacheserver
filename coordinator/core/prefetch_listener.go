package core

import (
	"encoding/json"

	"github.com/apache/arrow/go/v17/arrow/flight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type prefetchServer struct {
	coordinator *OLAPCoordinator
	flight.BaseFlightServer
}

func StartPrefetch(c *OLAPCoordinator) {
	srv := flight.NewServerWithMiddleware(nil)
	srv.Init(gConf.getPrefetchListenerAddr())
	srv.RegisterFlightService(newPrefetchServer(c))
	srv.Serve()
}

func newPrefetchServer(c *OLAPCoordinator) *prefetchServer {
	return &prefetchServer{
		coordinator:      c,
		BaseFlightServer: flight.BaseFlightServer{},
	}
}

// Gets the first PrefetchDistance queries that have not been dispatched yet.
func (server *prefetchServer) getPrefetchQueries() []*SubQuery {
	var queries []*SubQuery
	server.coordinator.mu.Lock()
	defer server.coordinator.mu.Unlock()
	// if len(server.coordinator.queryList) < gConf.PrefetchDistance {
	// 	return queries
	// }
	for i := range server.coordinator.queryList {
		for j := range server.coordinator.queryList[i].Content {
			if !server.coordinator.queryList[i].Content[j].dispatched {
				queries = append(queries, &server.coordinator.queryList[i].Content[j])
				// fmt.Println(server.coordinator.queryList[i].Id)
				if len(queries) >= gConf.PrefetchDistance {
					// fmt.Println(queries)
					return queries
				}
			}
		}
	}
	// fmt.Println(queries)
	return queries
}

// Get the prefetch queries
func (server *prefetchServer) DoAction(action *flight.Action, service flight.FlightService_DoActionServer) error {
	switch action.Type {
	case "prefetch":
		if len(server.coordinator.queryList) == 0 {
			return service.Send(&flight.Result{})
		}

		queries := server.getPrefetchQueries()
		if len(queries) == 0 {
			return service.Send(&flight.Result{})
		}

		query_list_json, err := json.Marshal(queries)
		if err != nil {
			return err
		}

		result := &flight.Result{Body: query_list_json}
		return service.Send(result)

	default:
		return status.Errorf(codes.Unimplemented, "Action type not supported: %s", action.Type)
	}
}
