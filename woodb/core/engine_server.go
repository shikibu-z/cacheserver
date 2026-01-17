package core

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/storage"
	"github.com/JiaYuan-bot/woodb/idl"
	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/flight"
	lru "github.com/hashicorp/golang-lru/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type EngineServer struct {
	rl   idl.RouterServiceClient
	conn *grpc.ClientConn

	gClient *storage.Client
	clients []flight.Client
	pockets []idl.CacheServiceClient
	cache   *lru.Cache[string, []arrow.Record]

	queryPool chan *idl.SubQuery
	load      int32

	mutex sync.Mutex
}

func NewEngineServer() (s *EngineServer, err error) {
	s = &EngineServer{}
	s.cache, _ = lru.New[string, []arrow.Record](gConf.LRULength)
	hbServerAddress := fmt.Sprintf("%v:%v", gConf.CoordinatorIp, gConf.CoordinatorPort)
	// gRPC client
	if s.conn, err = grpc.NewClient(hbServerAddress, grpc.WithTransportCredentials(insecure.NewCredentials())); err != nil {
		slog.Error("Failed to setup conn, addr=%v", err)
		return
	}
	s.rl = idl.NewRouterServiceClient(s.conn)

	// GCP client
	s.gClient, err = storage.NewClient(context.Background())
	if err != nil {
		slog.Error("Failed to create GCP client, err=%v", err)
		return
	}

	// Arrow Flight client
	for _, cservIP := range gConf.CacheServerIp {
		if gConf.CServExp {
			cservAddr := fmt.Sprintf("%v:%v", cservIP, gConf.CacheServerPort)
			cClient, cErr := flight.NewClientWithMiddleware(
				cservAddr,
				nil,
				nil,
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			)
			if cErr != nil {
				slog.Error("Failed to create arrow flight client, address=%v, err=%v", cservAddr, cErr)
				return
			}
			s.clients = append(s.clients, cClient)
		}

		if gConf.PocketExp {
			clientOpt := []grpc.DialOption{
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(8 * 1024 * 1024)),
			}
			pocketAddr := fmt.Sprintf("%v:%v", cservIP, gConf.CacheServerPort)
			conn, pErr := grpc.Dial(pocketAddr, clientOpt...)
			if pErr != nil {
				slog.Error("Failed to create pocket client, address=%v, err=%v", pocketAddr, pErr)
				return
			}
			pClient := idl.NewCacheServiceClient(conn)
			s.pockets = append(s.pockets, pClient)
		}
	}

	s.queryPool = make(chan *idl.SubQuery, gConf.Threads)
	return
}

func (s *EngineServer) StartFetchSubQuery() {
	req := &idl.Node{
		NodeIp:   gConf.NodeIp,
		NodePort: gConf.NodePort,
		Load:     atomic.LoadInt32(&s.load),
	}
	var err error = nil
	var rsp *idl.SubQuery = nil
	for {
		if rsp, err = s.rl.FetchSubQuery(context.Background(), req); err != nil {
			// slog.Error("Rpc fetch subquery failed, err=%v", err)
		}
		if rsp == nil {
			// time.Sleep(time.Duration(gConf.IdleTime) * time.Millisecond) // sleep only when coorinator has no query
			// slog.Error("Got rsp as nil, should continue...")
			continue
		}
		// slog.Info("Something happened after continue...", rsp)
		s.queryPool <- rsp // is query pool is full, block here
	}
}

func (s *EngineServer) StartExectionProcess() {
	for {
		// restrict the number of query process
		s.mutex.Lock()
		if atomic.LoadInt32(&s.load) < int32(gConf.Threads) {
			select {
			case subQuery := <-s.queryPool:
				atomic.AddInt32(&s.load, 1)
				go s.ExecQuery(subQuery)
			}
		}
		s.mutex.Unlock()
	}
}

func (s *EngineServer) ExecQuery(subQuery *idl.SubQuery) {
	start := time.Now()

	var data []arrow.Record = nil
	if gConf.CServExp {
		data = s.FetchData(DataItemId(subQuery.DataId))
	} else if gConf.PocketExp {
		data = s.FetchPocket(DataItemId(subQuery.DataId))
	} else {
		data = s.FetchGCP(DataItemId(subQuery.DataId))
	}

	var result []int64 = nil
	if data != nil {
		result = compute(GetOp(subQuery.Op), data)
	}

	reply := &idl.SubQueryExecDetails{
		QueryId:    subQuery.QueryId,
		SubQueryId: subQuery.SubQueryId,
		Op:         subQuery.Op,
		DataId:     subQuery.DataId,

		ExecuteTime: int64(time.Since(start)),
		Output:      result,

		Errno: 0,
		Error: gConf.NodeIp,
	}

	rsp, err := s.rl.SubmitSubQuery(context.Background(), reply)
	if err != nil || rsp.Errno != 0 {
		slog.Error("Rpc submit subquery failed, err=%v", err)
	}
	atomic.AddInt32(&s.load, -1)
}

// You can add a Close method to cleanly shut down the connection later
func (s *EngineServer) Close() {
	if s.conn != nil {
		s.conn.Close()
	}
}
