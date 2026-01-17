package main

import (
	"github.com/JiaYuan-bot/woodb/common"
	"github.com/JiaYuan-bot/woodb/core"
)

func main() {
	var err error
	if err = common.InitLogger("../etc/logger.json"); err != nil {
		panic(err)
	}

	if err = core.LoadConf("../etc/woodb.json"); err != nil {
		panic(err)
	}

	engineServer, err := core.NewEngineServer()
	if err != nil {
		panic(err)
	}

	engineServer.OnStartApp()
}
