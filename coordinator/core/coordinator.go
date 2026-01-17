package core

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"math/big"
	"net/http"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JiaYuan-bot/coordinator/idl"
	"github.com/labstack/echo/v4"
	"golang.org/x/exp/rand"
)

type coordinator interface {
}

type OLAPCoordinator struct {
	*echo.Echo
	idl.UnimplementedRouterServiceServer

	queryList     []*Query
	hashQueryList map[string][]*Query

	numQueries          atomic.Int64
	numSubQueries       atomic.Int64
	avgSubQueryExecTime time.Duration
	avgQueryExecTime    time.Duration
	NumExecFailed       atomic.Int64

	result []*queryResult
	stats  map[string]int64
	// hotness   map[int64]int64
	fairness  map[string]int64
	capacity  map[string][]int64
	hashRings map[string][][2]*big.Int
	numNodes  int

	mu sync.Mutex
}

type queryResult struct {
	QueryId   int64     `json:"queryId"`
	UserID    string    `json:"user_id"`
	StartTime time.Time `json:"startTime"`
	ExecTime  float64   `json:"execTime"`
	NodeId    int64     `json:"nodeId"`
	// SubQuery  []*idl.SubQueryExecDetails `json:"subQuery"`
}

func NewOLAPCoordinator() (c *OLAPCoordinator) {
	c = &OLAPCoordinator{}
	c.hashQueryList = make(map[string][]*Query, c.numNodes)
	c.result = make([]*queryResult, 32000)

	c.fairness = make(map[string]int64, 3)
	c.fairness["U01"] = 0
	c.fairness["U02"] = 0
	c.fairness["U03"] = 0

	c.capacity = make(map[string][]int64, 3)
	if len(gConf.WorkerIp) == 20 {
		c.capacity["U01"] = []int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}
		c.capacity["U02"] = []int64{7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18}
		c.capacity["U03"] = []int64{8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}
	} else {
		c.capacity["U01"] = []int64{0, 1, 2, 3, 4, 5}
		c.capacity["U02"] = []int64{2, 3, 4, 5, 6, 7}
		c.capacity["U03"] = []int64{4, 5, 6, 7, 8, 9}
	}

	c.numNodes = len(gConf.WorkerIp)
	c.stats = make(map[string]int64, c.numNodes)
	// c.hotness = make(map[int64]int64, 25000)
	c.hashRings = make(map[string][][2]*big.Int)

	c.Echo = echo.New()
	fmt.Println("[LOG] Coordinator started with policy:", gConf.Policy)

	return c
}

type Info struct {
	Version       string `json:"version" xml:"version"`
	NumQueries    int64  `json:"numQueries" xml:"numQueries"`
	RoutingPolicy string `json:"routingPolicy" xml:"routingPolicy"`
}

func (c *OLAPCoordinator) Init() {
	c.GET("/info", c.info)
	c.GET("/stop", c.stop)
	c.POST("/query", c.query)
}

func (c *OLAPCoordinator) Launch() error {
	c.Init()
	go c.Run()
	err := c.Start(gConf.getHttpAddr())
	return err
}

func (c *OLAPCoordinator) shutdown() error {
	return c.Close()
}

func (c *OLAPCoordinator) query(ctx echo.Context) (err error) {
	q := &Query{}
	err = json.Unmarshal([]byte(ctx.FormValue("query")), q)
	if err != nil {
		return ctx.String(http.StatusBadRequest, "Failed to parse query!")
	}
	q.start = time.Now()
	q.fLevel = 0
	q.fWaitStart = time.Now()
	q.fWaitTime = 0
	q.fSkipped = false
	c.mu.Lock()
	c.queryList = append(c.queryList, q)

	// use multiple queue for consistent hashing-based policy
	n := c.GetHashNode(strconv.FormatInt(q.Content[0].DataId, 10), nil)
	if gConf.Policy == "CONS" {
		c.hashQueryList[gConf.WorkerIp[n]] = append(c.hashQueryList[gConf.WorkerIp[n]], q)
	} else if gConf.Policy == "SPORE" {
		if q.Hot {
			n2 := (n + 1) % int64(c.numNodes)
			candidates := []string{gConf.WorkerIp[n], gConf.WorkerIp[n2]}
			node := candidates[rand.Intn(len(candidates))]
			c.hashQueryList[node] = append(c.hashQueryList[node], q)
		} else {
			c.hashQueryList[gConf.WorkerIp[n]] = append(c.hashQueryList[gConf.WorkerIp[n]], q)
		}
	}

	c.result[q.Id] = &queryResult{
		QueryId:   q.Id,
		UserID:    q.UserID,
		StartTime: q.start,
		// SubQuery:  make([]*idl.SubQueryExecDetails, 0),
	}
	c.mu.Unlock()
	return
}

func (c *OLAPCoordinator) info(ctx echo.Context) error {
	for len(c.queryList) != 0 {
		continue
	}

	// save result as a json file
	file, err := os.Create("query_result.json")
	if err != nil {
		slog.Error("Failed to create json file, err=%v", err)
		return ctx.String(http.StatusInternalServerError, "Failed to create json file")
	}
	defer file.Close()

	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "   ")
	if err := encoder.Encode(c.result); err != nil {
		slog.Error("Failed to write json to file, err=%v", err)
		return ctx.String(http.StatusInternalServerError, "Failed to write json to file")
	}

	fmt.Println("[LOG] Number of queries: ", c.numQueries.Load())
	fmt.Println("[LOG] Avg query exec time: ", c.avgQueryExecTime)
	fmt.Println("[LOG] Number of subqueries: ", c.numSubQueries.Load())
	fmt.Println("[LOG] Avg subquery exec time: ", c.avgSubQueryExecTime)
	// fmt.Println(c.stats)

	for user_id, _ := range c.fairness {
		count := 0
		tot_exec_time := 0.0
		var exec_times []float64
		for _, q_result := range c.result {
			if q_result != nil && q_result.UserID == user_id {
				count += 1
				tot_exec_time += q_result.ExecTime
				exec_times = append(exec_times, q_result.ExecTime)
			}
		}
		fmt.Println("[LOG] Avg query exec time of", user_id, tot_exec_time/float64(count))
		sort.Float64s(exec_times)
		p99idx := int(float64(len(exec_times)) * 0.99)
		fmt.Println("[LOG] P99 query exec time of", user_id, exec_times[p99idx])
	}

	c.hashQueryList = make(map[string][]*Query, c.numNodes)
	c.numQueries.Store(0)
	c.avgQueryExecTime = 0
	c.numSubQueries.Store(0)
	c.avgSubQueryExecTime = 0

	c.result = make([]*queryResult, 32000)
	c.stats = make(map[string]int64, c.numNodes)
	// c.hotness = make(map[int64]int64, 25000)
	c.fairness = make(map[string]int64, 3)
	c.fairness["U01"] = 0
	c.fairness["U02"] = 0
	c.fairness["U03"] = 0

	res := &Info{
		NumQueries: c.numQueries.Load(),
	}
	return ctx.JSONPretty(http.StatusOK, res, "   ")
}

// Call cache server to clear cache
func (c *OLAPCoordinator) stop(ctx echo.Context) error {
	for len(c.queryList) != 0 {
		continue
	}

	fmt.Println("[LOG] Number of queries: ", c.numQueries)
	fmt.Println("[LOG] Avg query exec time: ", c.avgQueryExecTime)
	fmt.Println("[LOG] Number of subqueries: ", c.numSubQueries)
	fmt.Println("[LOG] Avg subquery exec time: ", c.avgSubQueryExecTime)

	if err := c.shutdown(); err != nil {
		slog.Error("Failed to stop coordinator, err=%v", err)
		return ctx.String(http.StatusBadRequest, "Stop Coordinator Failed!")
	} else {
		return ctx.String(http.StatusBadRequest, "Stop Coordinator Success!")
	}
}

// Call coordinator to clear maintained status
func (c *OLAPCoordinator) clearStatus(ctx echo.Context) error {
	return nil
}
