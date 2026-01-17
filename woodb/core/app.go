package core

import (
	"encoding/json"
	"io"
	"net"
	"os"
)

var (
	gConf *configuration
)

type configuration struct {
	NodeIp   string `json:"ip"`
	NodePort int32  `json:"port"`

	CoordinatorIp   string `json:"coordinator_ip"`
	CoordinatorPort int    `json:"coordinator_port"`

	CacheServerIp   []string `json:"cache_server_ip"`
	CacheServerPort int      `json:"cache_server_port"`
	CServExp        bool     `json:"cserv_exp"`
	PocketExp       bool     `json:"pocket_exp"`

	LRULength int `json:"lru_length"`

	Threads  int `json:"threads"`
	IdleTime int `json:"idle_time"`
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

	// NodeIP should be the current host's IP
	var ipv4 string
	ifs, _ := net.Interfaces()
	for _, i := range ifs {
		if i.Flags&net.FlagUp == 0 || i.Flags&net.FlagLoopback != 0 {
			continue
		}

		addrs, _ := i.Addrs()
		for _, addr := range addrs {
			if ipnet, ok := addr.(*net.IPNet); ok && ipnet.IP.To4() != nil {
				ipv4 = ipnet.IP.String()
			}
		}
	}
	gConf.NodeIp = ipv4

	return
}

func (s *EngineServer) OnStartApp() {
	go s.StartFetchSubQuery()
	s.StartExectionProcess()
	return
}
