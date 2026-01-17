package core

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"sort"
	"strconv"
	"time"

	"github.com/JiaYuan-bot/coordinator/idl"
	"google.golang.org/grpc"
)

type kv struct {
	Key   string
	Value int64
}

type SubQuery struct {
	Id     int64  `json:"id"`
	DataId int64  `json:"data_id"`
	Op     string `json:"op"`

	dispatched bool
	executed   bool
}

type Query struct {
	Hot     bool       `json:"hot"`
	Id      int64      `json:"id"`
	UserID  string     `json:"user_id"`
	Content []SubQuery `json:"content"`

	start time.Time

	fLevel     int
	fWaitStart time.Time
	fWaitTime  time.Duration
	fSkipped   bool
}

func (q *Query) String() string {
	return strconv.FormatInt(q.Id, 10)
}

func (sq *SubQuery) String() string {
	return strconv.FormatInt(sq.DataId, 10)
}

func Hash(key string, salt *string) *big.Int {
	var input string
	if salt == nil {
		input = key
	} else {
		input = key + "|" + *salt
	}
	hash := md5.Sum([]byte(input))
	hexStr := hex.EncodeToString(hash[:])
	result := new(big.Int)
	result.SetString(hexStr, 16)
	return result
}

func (c *OLAPCoordinator) GetHashRing(salt *string) [][2]*big.Int {
	// Check if hash ring for this salt exists
	key := ""
	if salt != nil {
		key = *salt
	}
	if ring, ok := c.hashRings[key]; ok {
		return ring
	}

	// Build hash ring
	ring := make([][2]*big.Int, c.numNodes)
	for i := 0; i < c.numNodes; i++ {
		hashVal := Hash(fmt.Sprintf("%d", i), salt)
		ring[i] = [2]*big.Int{hashVal, big.NewInt(int64(i))}
	}

	// Sort by hash value
	sort.Slice(ring, func(a, b int) bool {
		return ring[a][0].Cmp(ring[b][0]) < 0
	})

	// Store and return
	c.hashRings[key] = ring
	return ring
}

func (c *OLAPCoordinator) GetHashNode(key string, salt *string) int64 {
	hashRing := c.GetHashRing(salt)
	hashKey := Hash(key, salt)
	// Binary search for insertion point
	idx := sort.Search(len(hashRing), func(i int) bool {
		return hashRing[i][0].Cmp(hashKey) >= 0
	})
	// Wrap around if needed
	if idx == len(hashRing) {
		idx = 0
	}
	return hashRing[idx][1].Int64()
}

// Helper generator function for node list (use channel for generator-like behavior)
func (c *OLAPCoordinator) GetBoundedHashNodeList(ctx context.Context, key string) <-chan int64 {
	ch := make(chan int64)
	go func() {
		defer close(ch)
		n := c.GetHashNode(key, nil)
		for {
			select {
			case <-ctx.Done():
				return
			case ch <- n:
				n = (n + 1) % int64(c.numNodes)
			}
		}
	}()
	return ch
}

// // Using HotHash logic for later baselines
// func (c *OLAPCoordinator) QueryBoundedHash(key string) int64 {
// 	for n := range c.GetBoundedHashNodeList(key) {
// 		return n
// 	}
// 	return -1 // or another appropriate default value
// }

func (c *OLAPCoordinator) FetchSubQuery(ctx context.Context, req *idl.Node) (*idl.SubQuery, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// coordinator has no query, just return nil
	if len(c.queryList) == 0 {
		// should have error message here, otherwise workers get empty subquery
		return nil, fmt.Errorf("no query in coordinator")
	}

	// return the subquery that has dispatched == fasle
	// fix: should use *INDEX* for iteration, otherwise the original slice will not be updated as expected
	subQ := &idl.SubQuery{}
	switch gConf.Policy {
	// random: worker simply gets the first undispatched subquery
	case "RAND":
		for i := range c.queryList {
			for j := range c.queryList[i].Content {
				if !c.queryList[i].Content[j].dispatched {
					c.queryList[i].Content[j].dispatched = true
					subQ.QueryId = c.queryList[i].Id
					subQ.SubQueryId = c.queryList[i].Content[j].Id
					subQ.Op = c.queryList[i].Content[j].Op
					subQ.DataId = c.queryList[i].Content[j].DataId
					c.fairness[c.queryList[i].UserID]++
					return subQ, nil
				}
			}
		}

	// consistent hashing: worker gets the subquery from its own queue
	case "CONS":
		if c.hashQueryList[req.NodeIp] != nil && len(c.hashQueryList[req.NodeIp]) > 0 {
			for i := range c.hashQueryList[req.NodeIp] {
				for j := range c.hashQueryList[req.NodeIp][i].Content {
					if !c.hashQueryList[req.NodeIp][i].Content[j].dispatched {
						c.hashQueryList[req.NodeIp][i].Content[j].dispatched = true
						subQ.QueryId = c.hashQueryList[req.NodeIp][i].Id
						subQ.SubQueryId = c.hashQueryList[req.NodeIp][i].Content[j].Id
						subQ.Op = c.hashQueryList[req.NodeIp][i].Content[j].Op
						subQ.DataId = c.hashQueryList[req.NodeIp][i].Content[j].DataId
						return subQ, nil
					}
				}
			}
		}

		// // if no subquery in own queue, try to steal from other queues
		// for _, queryList := range c.hashQueryList {
		// 	if len(queryList) > 0 {
		// 		for i := range queryList {
		// 			for j := range queryList[i].Content {
		// 				if !queryList[i].Content[j].dispatched {
		// 					queryList[i].Content[j].dispatched = true
		// 					subQ.QueryId = queryList[i].Id
		// 					subQ.SubQueryId = queryList[i].Content[j].Id
		// 					subQ.Op = queryList[i].Content[j].Op
		// 					subQ.DataId = queryList[i].Content[j].DataId
		// 					return subQ, nil
		// 				}
		// 			}
		// 		}
		// 	}
		// }

		return nil, fmt.Errorf("no subquery for this worker")

		// for i := range c.queryList {
		// 	for j := range c.queryList[i].Content {
		// 		if !c.queryList[i].Content[j].dispatched {
		// 			n := c.GetHashNode(strconv.FormatInt(c.queryList[i].Content[j].DataId, 10), nil)
		// 			if gConf.WorkerIp[n] == req.NodeIp {
		// 				c.queryList[i].Content[j].dispatched = true
		// 				subQ.QueryId = c.queryList[i].Id
		// 				subQ.SubQueryId = c.queryList[i].Content[j].Id
		// 				subQ.Op = c.queryList[i].Content[j].Op
		// 				subQ.DataId = c.queryList[i].Content[j].DataId

		// 				c.stats[req.NodeIp]++
		// 				c.fairness[c.queryList[i].UserID]++
		// 				c.result[c.queryList[i].Id].NodeId = n
		// 				// fmt.Println(gConf.WorkerIp, req.NodeIp)
		// 				return subQ, nil
		// 			} else {
		// 				return nil, fmt.Errorf("no subquery for this worker")
		// 			}
		// 		}
		// 	}
		// }

	case "BOND":
		capacity := int64(float64(160000/c.numNodes) * 1.3)
		for i := range c.queryList {
			for j := range c.queryList[i].Content {
				if !c.queryList[i].Content[j].dispatched {
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					for n := range c.GetBoundedHashNodeList(ctx, strconv.FormatInt(c.queryList[i].Content[j].DataId, 10)) {
						if c.stats[gConf.WorkerIp[n]] <= capacity {
							if gConf.WorkerIp[n] == req.NodeIp {
								c.queryList[i].Content[j].dispatched = true
								subQ.QueryId = c.queryList[i].Id
								subQ.SubQueryId = c.queryList[i].Content[j].Id
								subQ.Op = c.queryList[i].Content[j].Op
								subQ.DataId = c.queryList[i].Content[j].DataId

								c.stats[req.NodeIp]++
								c.fairness[c.queryList[i].UserID]++
								c.result[c.queryList[i].Id].NodeId = n
								// fmt.Println(n, req.NodeIp)
								return subQ, nil
							} else {
								return nil, fmt.Errorf("no subquery for this worker")
							}
						} else {
							continue
						}
					}
				}
			}
		}

	case "MDRF":
		// DRF: dominate resource fairness (max-min fairness for compute node)
		var minUser string
		var minVal int64 = 1<<63 - 1 // max int64
		for user, val := range c.fairness {
			if val < minVal {
				minVal = val
				minUser = user
			}
		}
		// var fairList []kv
		// for user, val := range c.fairness {
		// 	fairList = append(fairList, kv{user, val})
		// }
		// sort.Slice(fairList, func(i, j int) bool {
		// 	return fairList[i].Value < fairList[j].Value
		// })

		// find the first undispatched subquery for minUser, no user preference
		// for _, entry := range fairList {
		for i := range c.queryList {
			if c.queryList[i].UserID == minUser {
				for j := range c.queryList[i].Content {
					if !c.queryList[i].Content[j].dispatched {
						c.queryList[i].Content[j].dispatched = true
						subQ.QueryId = c.queryList[i].Id
						subQ.SubQueryId = c.queryList[i].Content[j].Id
						subQ.Op = c.queryList[i].Content[j].Op
						subQ.DataId = c.queryList[i].Content[j].DataId

						c.stats[req.NodeIp]++
						c.fairness[c.queryList[i].UserID]++
						// c.result[c.queryList[i].Id].NodeId = n
						// fmt.Println(gConf.WorkerIp, req.NodeIp)
						return subQ, nil
					}
				}
			}
		}

		// if there is no subquery for minUser, just return the first undispatched subquery
		for i := range c.queryList {
			for j := range c.queryList[i].Content {
				if !c.queryList[i].Content[j].dispatched {
					c.queryList[i].Content[j].dispatched = true
					subQ.QueryId = c.queryList[i].Id
					subQ.SubQueryId = c.queryList[i].Content[j].Id
					subQ.Op = c.queryList[i].Content[j].Op
					subQ.DataId = c.queryList[i].Content[j].DataId

					c.stats[req.NodeIp]++
					c.fairness[c.queryList[i].UserID]++
					// c.result[c.queryList[i].Id].NodeId = n
					// fmt.Println(gConf.WorkerIp, req.NodeIp)
					return subQ, nil
				}
			}
		}
		// }

		// // find the first undispatched subquery for minUser, with user preference
		// // for _, entry := range fairList {
		// for i := range c.queryList {
		// 	if c.queryList[i].UserID == minUser {
		// 		for j := range c.queryList[i].Content {
		// 			n := c.GetHashNode(strconv.FormatInt(c.queryList[i].Content[j].DataId, 10), nil)
		// 			if !c.queryList[i].Content[j].dispatched && gConf.WorkerIp[n] == req.NodeIp {
		// 				c.queryList[i].Content[j].dispatched = true
		// 				subQ.QueryId = c.queryList[i].Id
		// 				subQ.SubQueryId = c.queryList[i].Content[j].Id
		// 				subQ.Op = c.queryList[i].Content[j].Op
		// 				subQ.DataId = c.queryList[i].Content[j].DataId
		// 				c.fairness[minUser]++
		// 				// fmt.Println(minUser, c.fairness[minUser])
		// 				return subQ, nil
		// 			}
		// 		}
		// 	}
		// }
		// // }
		// return nil, nil

	case "CAPA":
		for i := range c.queryList {
			for j := range c.queryList[i].Content {
				if !c.queryList[i].Content[j].dispatched {
					for _, n := range c.capacity[c.queryList[i].UserID] {
						if gConf.WorkerIp[n] == req.NodeIp {
							c.queryList[i].Content[j].dispatched = true
							subQ.QueryId = c.queryList[i].Id
							subQ.SubQueryId = c.queryList[i].Content[j].Id
							subQ.Op = c.queryList[i].Content[j].Op
							subQ.DataId = c.queryList[i].Content[j].DataId
							c.fairness[c.queryList[i].UserID]++
							// fmt.Println(minUser, c.fairness[minUser])
							return subQ, nil
						}
					}
					return nil, fmt.Errorf("no subquery for this worker")
				}
			}
		}

	case "SPORE":
		// spore: same to ch as worker gets the subquery from its own queue
		if c.hashQueryList[req.NodeIp] != nil && len(c.hashQueryList[req.NodeIp]) > 0 {
			for i := range c.hashQueryList[req.NodeIp] {
				for j := range c.hashQueryList[req.NodeIp][i].Content {
					if !c.hashQueryList[req.NodeIp][i].Content[j].dispatched {
						c.hashQueryList[req.NodeIp][i].Content[j].dispatched = true
						subQ.QueryId = c.hashQueryList[req.NodeIp][i].Id
						subQ.SubQueryId = c.hashQueryList[req.NodeIp][i].Content[j].Id
						subQ.Op = c.hashQueryList[req.NodeIp][i].Content[j].Op
						subQ.DataId = c.hashQueryList[req.NodeIp][i].Content[j].DataId
						return subQ, nil
					}
				}
			}
		}

		// // if no subquery in own queue, try to steal from other queues
		// for _, queryList := range c.hashQueryList {
		// 	if len(queryList) > 0 {
		// 		for i := range queryList {
		// 			for j := range queryList[i].Content {
		// 				if !queryList[i].Content[j].dispatched {
		// 					queryList[i].Content[j].dispatched = true
		// 					subQ.QueryId = queryList[i].Id
		// 					subQ.SubQueryId = queryList[i].Content[j].Id
		// 					subQ.Op = queryList[i].Content[j].Op
		// 					subQ.DataId = queryList[i].Content[j].DataId
		// 					return subQ, nil
		// 				}
		// 			}
		// 		}
		// 	}
		// }

		return nil, fmt.Errorf("no subquery for this worker")

		// for i := range c.queryList {
		// 	for j := range c.queryList[i].Content {
		// 		if !c.queryList[i].Content[j].dispatched {
		// 			n := c.GetHashNode(strconv.FormatInt(c.queryList[i].Content[j].DataId, 10), nil)
		// 			if c.queryList[i].Hot {
		// 				n2 := (n + 1) % int64(c.numNodes)
		// 				n3 := (n + 2) % int64(c.numNodes)
		// 				if (gConf.WorkerIp[n] == req.NodeIp) || (gConf.WorkerIp[n2] == req.NodeIp) || (gConf.WorkerIp[n3] == req.NodeIp) {
		// 					c.queryList[i].Content[j].dispatched = true
		// 					subQ.QueryId = c.queryList[i].Id
		// 					subQ.SubQueryId = c.queryList[i].Content[j].Id
		// 					subQ.Op = c.queryList[i].Content[j].Op
		// 					subQ.DataId = c.queryList[i].Content[j].DataId

		// 					c.stats[req.NodeIp]++
		// 					c.fairness[c.queryList[i].UserID]++
		// 					c.result[c.queryList[i].Id].NodeId = n
		// 					// fmt.Println(n, req.NodeIp)
		// 					return subQ, nil
		// 				} else {
		// 					return nil, fmt.Errorf("no subquery for this worker")
		// 				}
		// 			} else {
		// 				if gConf.WorkerIp[n] == req.NodeIp {
		// 					c.queryList[i].Content[j].dispatched = true
		// 					subQ.QueryId = c.queryList[i].Id
		// 					subQ.SubQueryId = c.queryList[i].Content[j].Id
		// 					subQ.Op = c.queryList[i].Content[j].Op
		// 					subQ.DataId = c.queryList[i].Content[j].DataId

		// 					c.stats[req.NodeIp]++
		// 					c.fairness[c.queryList[i].UserID]++
		// 					c.result[c.queryList[i].Id].NodeId = n
		// 					// fmt.Println(gConf.WorkerIp, req.NodeIp)
		// 					return subQ, nil
		// 				} else {
		// 					return nil, fmt.Errorf("no subquery for this worker")
		// 				}
		// 			}
		// 		}
		// 	}
		// }

	default:
		return nil, fmt.Errorf("invalid scheduling policy")
	}

	return nil, fmt.Errorf("all queries are assigned")
}

func (c *OLAPCoordinator) SubmitSubQuery(ctx context.Context, req *idl.SubQueryExecDetails) (*idl.Reply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if gConf.Policy == "CONS" || gConf.Policy == "SPORE" {
		finished := true
		// using req.Error as worker ip string to avoid modifying proto file
		for i := range c.hashQueryList[req.Error] {
			if c.hashQueryList[req.Error][i].Id == req.QueryId {
				for j := range c.hashQueryList[req.Error][i].Content {
					if c.hashQueryList[req.Error][i].Content[j].Id == req.SubQueryId {
						c.hashQueryList[req.Error][i].Content[j].executed = true
					}
				}

				for j := range c.hashQueryList[req.Error][i].Content {
					if !c.hashQueryList[req.Error][i].Content[j].executed {
						finished = false
						break
					}
				}

				if finished {
					// remove query from list
					c.hashQueryList[req.Error] = append(c.hashQueryList[req.Error][:i], c.hashQueryList[req.Error][i+1:]...)
				}
				break
			}
		}
	}

	// fix: should use *INDEX* for iteration, otherwise the original slice will not  be updated as expected
	for i := range c.queryList {
		if c.queryList[i].Id == req.QueryId {
			// change finished subquery to executed as true
			for j := range c.queryList[i].Content {
				if c.queryList[i].Content[j].Id == req.SubQueryId {
					c.queryList[i].Content[j].executed = true
				}
			}
			// if other subqueries not finished, just report the current one
			for j := range c.queryList[i].Content {
				if !c.queryList[i].Content[j].executed {
					c.numSubQueries.Add(1)
					c.fairness[c.queryList[i].UserID]--
					c.avgSubQueryExecTime += (time.Duration(req.ExecuteTime) - c.avgSubQueryExecTime) / time.Duration(c.numSubQueries.Load())
					// c.result[req.QueryId].SubQuery = append(c.result[req.QueryId].SubQuery, req)
					return &idl.Reply{Errno: 0, Error: ""}, nil
				}
			}

			// reach here if all subqueries are finished, report current subquery
			c.numSubQueries.Add(1)
			c.fairness[c.queryList[i].UserID]--
			c.avgSubQueryExecTime += (time.Duration(req.ExecuteTime) - c.avgSubQueryExecTime) / time.Duration(c.numSubQueries.Load())
			// c.result[req.QueryId].SubQuery = append(c.result[req.QueryId].SubQuery, req)
			// report whole qery
			c.numQueries.Add(1)
			c.avgQueryExecTime += (time.Since(c.queryList[i].start) - c.avgQueryExecTime) / time.Duration(c.numQueries.Load())
			c.result[req.QueryId].QueryId = req.QueryId
			c.result[req.QueryId].StartTime = c.queryList[i].start
			c.result[req.QueryId].ExecTime = time.Since(c.queryList[i].start).Seconds()
			// remove query from list
			c.queryList = append(c.queryList[:i], c.queryList[i+1:]...) // NOTE: we can remove since we immediately return
			return &idl.Reply{Errno: 0, Error: ""}, nil
		}
	}
	slog.Error("Query not found", req.QueryId, req.SubQueryId, c.queryList)
	return &idl.Reply{Errno: 1, Error: "Query not found"}, nil
}

func (c *OLAPCoordinator) Run() {
	addr := gConf.getQueryDispatcherAddr()
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		slog.Error("failed to listen %s", addr)
		panic(addr)
	}
	slog.Info("query dispatcher to %s", addr)
	var opts []grpc.ServerOption
	server := grpc.NewServer(opts...)
	idl.RegisterRouterServiceServer(server, c)
	err = server.Serve(lis)
	panic(err)
}
