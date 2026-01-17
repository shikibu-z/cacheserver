package main

import (
	"log"
	"net"

	"github.com/shikibu-z/cserv-go/server"
	"google.golang.org/grpc"
)

func main() {
	var err error

	// first load config and setup logging
	if err = server.LoadConfig(); err != nil {
		log.Fatalf("Failed to load cache server config: %v", err)
		panic(err)
	}
	if err = server.SetupLog(); err != nil {
		log.Fatalf("Failed to setup logging: %v", err)
		panic(err)
	}

	// initialize underlying google cloud storage client
	if err = server.SetupGCSClient(); err != nil {
		log.Fatalf("Failed to setup GCS client: %v", err)
		panic(err)
	}

	// initialize cache server
	var doGetListener net.Listener
	if doGetListener, err = net.Listen("tcp", "0.0.0.0:9992"); err != nil {
		log.Fatalf("Failed to listen on port 9992: %v", err)
		panic(err)
	}
	grpcServer := grpc.NewServer()
	cacheServer := server.NewCacheServer()
	server.RegisterCacheService(grpcServer, cacheServer)

	// start cache service
	if err = grpcServer.Serve(doGetListener); err != nil {
		log.Fatalf("Failed to start cache service: %v", err)
		panic(err)
	}
}
