package core

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
)

const Version = "0.1.0"

var (
	gConf *configuration
)

type configuration struct {
	Policy               string   `json:"policy"`
	ServerIp             string   `json:"ip"`
	HttpPort             int      `json:"http_port"`
	WorkerIp             []string `json:"worker_ip"`
	QueryDispatcherPort  int      `json:"query_dispatcher_port"`
	PrefetchListenerPort int      `json:"prefetch_listener_port"`
	PrefetchDistance     int      `json:"prefetch_distance"`
}

func LoadConf(path string) (err error) {
	var file *os.File
	var byteValue []byte
	// Open the config file
	if file, err = os.Open(path); err != nil {
		return
	}
	defer file.Close()

	// Read the file contents
	if byteValue, err = io.ReadAll(file); err != nil {
		return
	}

	// Unmarshal JSON into the Config struct
	json.Unmarshal(byteValue, &gConf)

	return
}

func (conf *configuration) getHttpAddr() string {
	return fmt.Sprintf("%v:%v", conf.ServerIp, conf.HttpPort)
}

func (conf *configuration) getQueryDispatcherAddr() string {
	return fmt.Sprintf("%v:%v", conf.ServerIp, conf.QueryDispatcherPort)
}

func (conf *configuration) getPrefetchListenerAddr() string {
	return fmt.Sprintf("%v:%v", conf.ServerIp, conf.PrefetchListenerPort)
}

func (c *OLAPCoordinator) OnStartApp() (err error) {
	return c.Launch()
}
