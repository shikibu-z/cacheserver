package main

import (
	"log/slog"

	"github.com/JiaYuan-bot/coordinator/common"
	"github.com/JiaYuan-bot/coordinator/core"
)

func main() {
	var err error
	if err = common.InitLogger("../etc/logger.json"); err != nil {
		panic(err)
	}

	if err = core.LoadConf("../etc/coordinator.json"); err != nil {
		panic(err)
	}

	coordinator := core.NewOLAPCoordinator()
	go core.StartPrefetch(coordinator)

	if err := coordinator.OnStartApp(); err != nil {
		slog.Error("start coodinator failed, err=%v", err)
	}
}
